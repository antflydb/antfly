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

//! Source input versions are captured at the physical transaction boundary,
//! including coordinated transaction resolution, rather than at one API path.
const std = @import("std");
const dag_effects = @import("db/dag_graph_effects.zig");
const DagSourceFence = @import("../graph/dag_authority.zig").SourceFence;
const keys = @import("internal_keys.zig");
const publication = @import("db/artifact_publication.zig");
const authority = @import("source_authority.zig");

// Repeated outputs from one stream share a marker; avoid staging the same
// write for every member of a producer batch.
fn stageReplayFrontier(txn: anytype, key: []const u8, sequence: ?u64) !void {
    const previous = txn.get(key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    if (sequence) |value| {
        var encoded: [8]u8 = undefined;
        std.mem.writeInt(u64, &encoded, value, .big);
        if (previous) |raw| if (std.mem.eql(u8, raw, &encoded)) return;
        try txn.put(key, &encoded);
    } else if (previous != null) try txn.delete(key);
}

pub const DagMergeCopy = union(enum) {
    page: struct {
        source: @import("db/merge_page_contract.zig").Source,
        receiver: @import("db/doc_identity_namespace.zig").Namespace,
        transition_id: u64,
    },
    timeline: @import("db/merge_contract.zig").TimelineCopy.RemoteDag,
};

pub const Capture = struct {
    /// Borrowed only for this physical writer attempt. Set by trusted ingress,
    /// never inferred from stored artifact flags or imported metadata.
    participant: ?@import("commit_participant.zig").Participant = null,
    allocator: ?std.mem.Allocator = null,
    checked: bool = false,
    selected: ?publication.Authority = null,
    documents: std.StringHashMapUnmanaged(bool) = .empty,
    artifacts: std.StringHashMapUnmanaged(void) = .empty,
    artifact_owners: std.StringHashMapUnmanaged(void) = .empty,
    raft_marker: ?[16]u8 = null,
    window_set_fenced: ?bool = null,
    invalidate_empty_windows: std.AutoHashMapUnmanaged(@import("db/artifact_chunk_vector_publication.zig").EmptyWindowKey, void) = .empty,
    native_position: ?u64 = null,
    replay_sequence: ?u64 = null,
    replay_next: ?u64 = null,
    replay_ambiguous: bool = false,
    dag_bindings: ?bool = null,
    dag_field_bindings: ?bool = null,
    dag_publication_fenced: ?bool = null,
    dag_publication: ?publication.Digest = null,
    dag_expected_source: ?dag_effects.PreparedSource.Image = null,
    dag_merge_copy: ?DagMergeCopy = null,
    dag_graph_preimages: std.StringHashMapUnmanaged(?u64) = .empty,
    dag_graph_key_bytes: usize = 0,
    dag_rows: dag_effects.FieldPreimages = .empty,
    dag_source_mutation: bool = false,
    /// Borrowed for one reclamation page after checking the tombstone and
    /// installed catalogs in this same writer.
    retired_graph_index: ?[]const u8 = null,
    dag_fence_changed: bool = false,
    staging: bool = false,
    staged: bool = false,
    poisoned: bool = false,
    /// Set by `writeReplayEntries` immediately before its one `txn.put` of
    /// `replay_meta_next_sequence_key` per commit, to the pre-write value it
    /// already read for its own monotonicity check. Outer `null` means "no
    /// hint, read it yourself" (every caller other than that one `put` call
    /// leaves this unset); `Some(inner)` means the hint was taken, with
    /// inner `null` for "key not found" and `Some(bytes)` for the 8-byte
    /// value found. `touch`'s identical check below for that same key
    /// reuses an outer-`Some` hint instead of issuing a second `txn.get`
    /// for the same key's same pre-write value -- safe because nothing
    /// writes `replay_meta_next_sequence_key` between the two reads (one
    /// transaction, no interleaving writers under the single-writer
    /// model). `touch` clears this unconditionally on every call (not just
    /// the branch that consumes it), so a hint can never survive to be
    /// (mis)read by a later, unrelated `touch` call.
    replay_meta_previous_hint: ??[8]u8 = null,

    pub fn attach(self: *Capture, participant: @import("commit_participant.zig").Participant) !void {
        if (self.participant != null or self.allocator != null or self.checked or self.staged or self.poisoned) return error.InvalidBatch;
        participant.reset(participant.ptr);
        self.participant = participant;
    }

    pub fn deinit(self: *Capture, alloc: std.mem.Allocator) void {
        var iter = self.documents.keyIterator();
        while (iter.next()) |key| alloc.free(key.*);
        self.documents.deinit(alloc);
        var artifact_iter = self.artifacts.keyIterator();
        while (artifact_iter.next()) |key| alloc.free(key.*);
        self.artifacts.deinit(alloc);
        var owners = self.artifact_owners.keyIterator();
        while (owners.next()) |key| alloc.free(key.*);
        self.artifact_owners.deinit(alloc);
        var graph_keys = self.dag_graph_preimages.keyIterator();
        while (graph_keys.next()) |key| alloc.free(key.*);
        self.dag_graph_preimages.deinit(alloc);
        var rows = self.dag_rows.iterator();
        while (rows.next()) |row| {
            alloc.free(row.key_ptr.*);
            if (row.value_ptr.*) |before| alloc.free(before);
        }
        self.dag_rows.deinit(alloc);
        self.invalidate_empty_windows.deinit(alloc);
    }

    fn rememberArtifact(self: *Capture, alloc: std.mem.Allocator, key: []const u8) !void {
        if (self.artifacts.contains(key)) return;
        const owned = try alloc.dupe(u8, key);
        errdefer alloc.free(owned);
        try self.artifacts.put(alloc, owned, {});
    }

    fn invalidateEmptyWindows(self: *Capture, alloc: std.mem.Allocator, txn: anytype, namespace: publication.Namespace, scalar: []const u8) !void {
        const witness = @import("db/artifact_chunk_vector_publication.zig").emptyWindowKey(namespace, scalar);
        if (self.window_set_fenced != true) {
            // Markerless restored writers still invalidate any previously
            // certified set. Legacy tables with no witness write nothing.
            _ = txn.get(&witness) catch |err| switch (err) {
                error.NotFound => return,
                else => return err,
            };
        }
        try self.invalidate_empty_windows.put(alloc, witness, {});
    }

    pub fn touch(self: *Capture, alloc: std.mem.Allocator, txn: anytype, key: []const u8, value: ?[]const u8) !void {
        // Consumed (and cleared) exactly once per call, regardless of which
        // branch below returns early, so a hint meant for this call can
        // never leak into a later, unrelated one. See the field doc.
        const replay_meta_previous_hint = self.replay_meta_previous_hint;
        self.replay_meta_previous_hint = null;
        errdefer self.poisoned = true;
        if (self.participant) |participant| if (participant.charge) |charge| try charge(participant.ptr, key, value);
        try @import("db/dag_publication_fence.zig").checkMutation(txn, key, &self.dag_publication_fenced);
        if (self.staging) return;
        if (std.mem.eql(u8, key, DagSourceFence.key)) self.dag_fence_changed = true;
        if (self.participant) |participant| participant.observe(participant.ptr, key, value);
        self.allocator = alloc;
        errdefer self.poisoned = true;
        const replay_entry = key.len == keys.replay_key_len and key[0] == keys.replay_namespace and key[1] == keys.replay_all_kind;
        const replay_meta = std.mem.eql(u8, key, &keys.replay_meta_next_sequence_key);
        if (replay_entry or replay_meta) {
            if (!self.checked) {
                self.selected = try publication.authority(txn);
                self.checked = true;
            }
            if (self.selected == null) return;
            if (self.staged) return error.RetainedEffectsMixedControl;
            if (value != null) {
                if (replay_entry) {
                    const sequence = std.mem.readInt(u64, key[2..][0..8], .big);
                    if (sequence == 0 or (self.replay_sequence != null and self.replay_sequence.? != sequence)) self.replay_ambiguous = true;
                    self.replay_sequence = sequence;
                } else if (value.?.len == 8) {
                    const next = std.mem.readInt(u64, value.?[0..8], .little);
                    var previous_ambiguous = false;
                    var previous_value: ?u64 = null;
                    if (replay_meta_previous_hint) |hint| {
                        // The hint is only ever set from the exact 8-byte
                        // value `writeReplayEntries` already validated
                        // before this `put`, so it is never the
                        // wrong-length case a direct `txn.get` must still
                        // check for below.
                        if (hint) |bytes| previous_value = std.mem.readInt(u64, &bytes, .little);
                    } else {
                        const previous = txn.get(key) catch |err| if (err == error.NotFound) null else return err;
                        if (previous) |raw| {
                            if (raw.len != 8) previous_ambiguous = true else previous_value = std.mem.readInt(u64, raw[0..8], .little);
                        }
                    }
                    if (next <= 1 or (self.replay_next != null and self.replay_next.? != next) or
                        previous_ambiguous or (if (previous_value) |value_u64| next <= value_u64 else false)) self.replay_ambiguous = true;
                    self.replay_next = next;
                } else self.replay_ambiguous = true;
            } else {
                // Journal retirement never gives a simultaneous data mutation
                // credit for effects that a projector may have already passed.
                self.replay_ambiguous = true;
            }
            return;
        }
        if (std.mem.eql(u8, key, &keys.ordered_document_applied_entry_key)) {
            self.raft_marker = if (value) |raw| if (raw.len == 16) raw[0..16].* else null else null;
            return;
        }
        if (std.mem.eql(u8, key, authority.key)) {
            if (value) |raw| {
                const next = try authority.State.decode(raw);
                if (next.kind == .native and next.sequence != 0) {
                    if (try authority.load(txn)) |old| {
                        if (old.kind == .native and std.mem.eql(u8, &old.namespace, &next.namespace) and next.sequence == old.sequence +| 1)
                            self.native_position = next.sequence;
                    }
                }
            }
            return;
        }
        if (self.dag_merge_copy == null and keys.isStoredDocumentRowKey(key)) {
            const bound = self.dag_field_bindings orelse try publication.LocalDagBinding.hasFieldBindings(txn);
            self.dag_field_bindings = bound;
            if (bound and !self.dag_rows.contains(key)) {
                const limits: @import("../graph/dag_validation.zig").Limits = .{};
                if (self.dag_rows.count() + self.dag_graph_preimages.count() >= limits.requests or key.len > limits.bytes -| self.dag_graph_key_bytes)
                    return error.GraphConstraintCapacity;
                const owned = try alloc.dupe(u8, key);
                errdefer alloc.free(owned);
                const raw = txn.get(key) catch |err| if (err == error.NotFound) null else return err;
                const size = if (raw) |bytes| bytes.len else 0;
                if (size > limits.bytes -| (self.dag_graph_key_bytes + key.len)) return error.GraphConstraintCapacity;
                const previous = if (raw) |bytes| try alloc.dupe(u8, bytes) else null;
                errdefer if (previous) |bytes| alloc.free(bytes);
                try self.dag_rows.put(alloc, owned, previous);
                self.dag_graph_key_bytes += key.len + size;
            }
        }
        const retired_graph_artifact = if (self.retired_graph_index) |name|
            value == null and keys.matchesGraphArtifactIndexName(key, name)
        else
            false;
        if (self.dag_merge_copy == null and !retired_graph_artifact and keys.isGraphEdgeArtifactKey(key)) {
            const bound = self.dag_bindings orelse try publication.LocalDagBinding.hasBindings(txn);
            self.dag_bindings = bound;
            if (bound and !self.dag_graph_preimages.contains(key)) {
                const limits: @import("../graph/dag_validation.zig").Limits = .{};
                if (self.dag_rows.count() + self.dag_graph_preimages.count() >= limits.requests or key.len > limits.bytes -| self.dag_graph_key_bytes)
                    return error.GraphConstraintCapacity;

                const raw: ?[]const u8 = txn.get(key) catch |err| blk: {
                    if (err != error.NotFound) return err;
                    break :blk null;
                };
                const generation = try dag_effects.artifactGeneration(raw);
                const owned_key = try alloc.dupe(u8, key);
                errdefer alloc.free(owned_key);
                try self.dag_graph_preimages.put(alloc, owned_key, generation);
                self.dag_graph_key_bytes += key.len;
            }
        }
        const artifact = publication.guardedOutputKey(key);
        const source = keys.isStoredSourceRowKey(key) or keys.isTtlKey(key) or @import("db/artifact_seed_chunks.zig").isProducerInputKey(key);
        self.dag_source_mutation = self.dag_source_mutation or artifact or source or keys.isInternalUserKey(key);
        if (!artifact and !source) return;
        if (self.staged) return error.RetainedEffectsMixedControl;
        if (!self.checked) {
            self.selected = try publication.authority(txn);
            self.checked = true;
        }
        if (artifact) {
            if (self.selected) |active| if (try keys.mediaWindowVectorParentAlloc(alloc, key)) |parent| {
                defer alloc.free(parent);
                if (self.window_set_fenced == null) self.window_set_fenced = try @import("db/artifact_catalog_activation.zig").windowSetFenced(txn, active);
                if (self.window_set_fenced.?) try self.rememberArtifact(alloc, parent);
                if (value != null) try self.invalidateEmptyWindows(alloc, txn, active.namespace, parent);
            };
            if (value == null) if (self.selected) |active| if (keys.derivedEmbeddingBaseKey(key)) |base| {
                if (keys.isChunkArtifactRecordKey(base) and keys.mediaWindowIndex(base) == null) {
                    if (self.window_set_fenced == null) self.window_set_fenced = try @import("db/artifact_catalog_activation.zig").windowSetFenced(txn, active);
                    try self.invalidateEmptyWindows(alloc, txn, active.namespace, key);
                }
            };
            if (self.artifacts.contains(key)) return;
            const document = try @import("db/artifact_publication_owner.zig").documentAlloc(alloc, key);
            var owned = true;
            defer if (owned) alloc.free(document);
            const owner = try self.artifact_owners.getOrPut(alloc, document);
            if (!owner.found_existing) owned = false;
            // A withdrawn graph name has no live publication revision to
            // advance. Keep the intent and DAG source fences for reclamation.
            if (self.selected == null or retired_graph_artifact) return;
            // Chunk reconstruction pages fence an entire root/unit stream,
            // including insertions and deletions beyond their current cursor.
            // The manifest need not exist: its revision is a prefix witness,
            // not proof that an inventory or producer output was completed.
            if (try @import("db/artifact_chunk_manifest.zig").keyForMemberAlloc(alloc, key)) |stream| {
                defer alloc.free(stream);
                try self.rememberArtifact(alloc, stream);
            }
            if (@import("db/artifact_generation_scope.zig").isHead(key)) {
                // Head publication changes logical stream membership even if
                // every legacy physical key is unchanged. Invalidate both the
                // exact head proof and the whole-stream reconstruction witness.
                const stream = try alloc.dupe(u8, key);
                defer alloc.free(stream);
                stream[keys.findComponentTerminator(stream, 1).? + 2] = try @import("db/artifact_generation_scope.zig").manifestKindForHead(key);
                try self.rememberArtifact(alloc, stream);
            }
            if (@import("db/online_graph_artifacts.zig").isKey(key)) {
                const sentinels = try @import("db/graph_mutation_scopes.zig").countSentinelsAlloc(alloc, key);
                defer {
                    for (sentinels) |sentinel| alloc.free(sentinel);
                    alloc.free(sentinels);
                }
                for (sentinels) |sentinel| try self.rememberArtifact(alloc, sentinel);
            }
            try self.rememberArtifact(alloc, key);
            return;
        }
        if (self.selected == null) return;
        const document = (try keys.decodeDocumentComponentAlloc(alloc, key)) orelse return error.InvalidBatchRequest;
        errdefer alloc.free(document);
        const result = try self.documents.getOrPut(alloc, document);
        if (result.found_existing) alloc.free(document);
        if (!result.found_existing) result.value_ptr.* = false;
        if (value == null and keys.isStoredDocumentRowKey(key)) result.value_ptr.* = true;
    }

    /// Collect the final topology-relevant preimages and afterimages from
    /// the staged writer. Returned keys borrow the capture's storage.
    fn collectDagArtifactChanges(self: *const Capture, alloc: std.mem.Allocator, txn: anytype, budget: *@import("../graph/dag_validation.zig").Budget) ![]dag_effects.ArtifactChange {
        if (self.poisoned) return error.RetainedEffectsTransactionFailed;
        try budget.consume(.requests, self.dag_graph_preimages.count());
        try budget.consume(.bytes, self.dag_graph_key_bytes);
        const changes = try alloc.alloc(dag_effects.ArtifactChange, self.dag_graph_preimages.count());
        errdefer alloc.free(changes);
        var graph = self.dag_graph_preimages.iterator();
        for (changes) |*change| {
            const item = graph.next().?;
            const raw: ?[]const u8 = txn.get(item.key_ptr.*) catch |err| blk: {
                if (err != error.NotFound) return err;
                break :blk null;
            };
            change.* = .{ .key = item.key_ptr.*, .before = item.value_ptr.*, .after = try dag_effects.artifactGeneration(raw) };
        }
        return changes;
    }

    /// Materialize canonical replacements before consulting the authority
    /// ledger. The caller retains the writer snapshot until voting.
    fn collectDagSourceEffects(self: *const Capture, scratch: std.mem.Allocator, txn: anytype, namespace: [24]u8, mode: dag_effects.FieldEffects, budget: *@import("../graph/dag_validation.zig").Budget) ![]dag_effects.BoundReplacement {
        const changes = try self.collectDagArtifactChanges(scratch, txn, budget);
        defer scratch.free(changes);
        const physical = try dag_effects.collectBoundArtifactChanges(scratch, txn, namespace, changes, budget);
        return dag_effects.withFieldChanges(scratch, txn, namespace, &self.dag_rows, physical, mode, budget);
    }

    /// Materialize a source vote from the same staged writer used to plan
    /// the physical effects. The caller owns the arena and its snapshot.
    pub fn prepareDagSource(self: *const Capture, scratch: std.mem.Allocator, txn: anytype, transaction: [16]u8, budget: *@import("../graph/dag_validation.zig").Budget) !dag_effects.PreparedSource {
        return self.prepareDagSourceForImage(scratch, txn, transaction, .canonical, budget);
    }

    fn prepareDagSourceForImage(self: *const Capture, scratch: std.mem.Allocator, txn: anytype, transaction: [16]u8, mode: dag_effects.FieldEffects, budget: *@import("../graph/dag_validation.zig").Budget) !dag_effects.PreparedSource {
        if (self.dag_fence_changed) return error.GraphConstraintBusy;
        try DagSourceFence.requireWritable(txn);
        const raw_namespace = try txn.get(&keys.identity_namespace_key);
        if (raw_namespace.len != 24) return error.InvalidDagAuthority;
        const namespace = raw_namespace[0..24].*;
        const effects = try self.collectDagSourceEffects(scratch, txn, namespace, mode, budget);
        var source = try dag_effects.PreparedSource.init(transaction, namespace, effects);
        source.field_effects = mode;
        return source;
    }

    /// The committing writer must produce the entire frozen image, including
    /// retirements and effects from other producers in the same transaction.
    pub fn requirePreparedDagSource(self: *const Capture, scratch: std.mem.Allocator, txn: anytype, prepared: dag_effects.PreparedSource.Image, budget: *@import("../graph/dag_validation.zig").Budget) !void {
        const actual = try self.prepareDagSourceForImage(scratch, txn, prepared.transaction, prepared.field_effects, budget);
        if (!std.mem.eql(u8, &actual.namespace, &prepared.namespace) or
            !std.mem.eql(u8, &actual.digest, &prepared.digest))
            return error.GraphConstraintAttemptConflict;
        if (prepared.authority_binding_digest) |expected| {
            const current = try actual.authorityBindingDigest();
            if (!std.mem.eql(u8, &expected, &current)) return error.GraphConstraintOwnerChanged;
        }
    }

    const OrderedClock = struct {
        fn now(_: *anyopaque) u64 {
            return 0;
        }
    };

    const NativeClock = struct {
        fn now(_: *anyopaque) u64 {
            return @import("antfly_platform").time.monotonicNs();
        }
    };

    /// Called after retained capture; its native clock advance, if any, is
    /// reused. The caller temporarily suppresses retained metadata observation
    /// while this helper stages only the revision sidecars and native clock.
    pub fn stage(self: *Capture, txn: anytype, retained_advanced: bool) !void {
        if (self.poisoned) return error.RetainedEffectsTransactionFailed;
        if (self.staged) return;
        if (self.dag_source_mutation) {
            if (self.dag_fence_changed) return error.GraphConstraintBusy;
            try DagSourceFence.requireWritable(txn);
        }
        if (self.dag_merge_copy) |copy| {
            // Only the ordered merge page planner can supply a copy
            // witness. Its rows already contributed to the surviving
            // authority. Recheck the binding within this physical commit.
            if (self.dag_expected_source != null) return error.InvalidMergePage;
            const alloc = self.allocator orelse std.heap.page_allocator;
            switch (copy) {
                .page => |page| {
                    if (page.source.dag_enrollment == null) return error.InvalidMergePage;
                    try page.source.requireDagReceiver(alloc, txn, page.transition_id, page.receiver, .ordered);
                },
                .timeline => |proof| {
                    const owner = (try authority.load(txn)) orelse return error.GraphConstraintNotReady;
                    try proof.requireCurrent(alloc, txn, owner.namespace);
                },
            }
        } else if (self.dag_expected_source) |expected| {
            var arena = std.heap.ArenaAllocator.init(self.allocator orelse return error.InvalidDagAuthority);
            defer arena.deinit();
            var budget: @import("../graph/dag_validation.zig").Budget = .{ .clock = .{ .context = self, .now = OrderedClock.now } };
            try self.requirePreparedDagSource(arena.allocator(), txn, expected, &budget);
        } else if (self.dag_graph_preimages.count() != 0 or self.dag_rows.count() != 0) {
            var arena = std.heap.ArenaAllocator.init(self.allocator orelse return error.InvalidDagAuthority);
            defer arena.deinit();
            const scratch = arena.allocator();
            const owner = (try authority.load(txn)) orelse return error.GraphConstraintNotReady;
            const validation = @import("../graph/dag_validation.zig");
            var budget: validation.Budget = .{ .clock = .{ .context = self, .now = OrderedClock.now } };
            // Replicas must reach the same ordered result. A local primary
            // can additionally bound the time its writer spends proving it.
            if (owner.kind == .native) {
                budget.clock.now = NativeClock.now;
                budget.limits.deadline_ns = NativeClock.now(self) +| 5 * std.time.ns_per_s;
            }
            self.staging = true;
            defer self.staging = false;
            const Handle = switch (@typeInfo(@TypeOf(txn))) {
                .pointer => |pointer| pointer.child,
                else => @TypeOf(txn),
            };
            if (comptime @hasDecl(Handle, "openCursor")) {
                const effects = try self.collectDagSourceEffects(scratch, txn, owner.namespace, .canonical, &budget);
                try dag_effects.stageLocalArtifactChanges(scratch, txn, owner.namespace, effects, self.dag_publication, &budget);
            } else return error.GraphConstraintNotReady;
        }
        // Prepared primary writers freeze the retirement footprint too.
        // Background producers may not expand the old postimage after a yes
        // vote. Resolution removes its own intent locks in this same writer,
        // so its source and artifact effects remain one atomic transition.
        if (self.artifact_owners.count() != 0) {
            var guard = @import("transactions.zig").IntentReadGuard.init(self.allocator orelse return error.ArtifactCatalogCorrupt, null);
            defer guard.deinit();
            var affected = self.artifact_owners.keyIterator();
            while (affected.next()) |document| try guard.check(txn, document.*);
        }
        if (self.documents.count() == 0 and self.artifacts.count() == 0) {
            if (self.participant) |participant| {
                if (participant.stage_control_on_empty) {
                    // Terminal metadata is a real owner effect. Reuse a source cut
                    // already advanced by this accepting transaction, otherwise issue
                    // exactly one native control cut here before durable commit.
                    errdefer self.poisoned = true;
                    const owner = (try authority.load(txn)) orelse return error.OnlineSourceScopeChanged;
                    self.staging = true;
                    defer self.staging = false;
                    const position: publication.Position = switch (owner.kind) {
                        .raft => ordered: {
                            const marker = self.raft_marker orelse return error.RetainedEffectsFenceMismatch;
                            const actual: publication.Position = .{ .raft = .{ .term = std.mem.readInt(u64, marker[0..8], .little), .index = std.mem.readInt(u64, marker[8..16], .little) } };
                            try actual.validate();
                            break :ordered actual;
                        },
                        .native => native: {
                            if (self.raft_marker != null) return error.OnlineSourceScopeChanged;
                            const sequence = if (retained_advanced or self.native_position != null) owner.sequence else try authority.advance(txn, owner.namespace, null);
                            if (self.native_position) |observed| if (observed != sequence) return error.OnlineSourceScopeChanged;
                            break :native .{ .native = .{ .namespace = publication.namespaceFromBytes(owner.namespace), .sequence = sequence } };
                        },
                    };
                    const encoded = try position.encode();
                    var view_txn = txn;
                    try participant.stage(participant.ptr, @import("commit_participant.zig").View.from(&view_txn), &encoded);
                    self.staged = true;
                    return;
                }
            }
            // Nothing for this capture's OWN bookkeeping to do: no document
            // or artifact revision was touched in this transaction, which
            // is the ordinary case for every write with no active
            // online-source replication authority (standalone Lite's
            // default). That bookkeeping -- below -- genuinely needs a
            // live `self.selected`/authority to stamp revision keys, so it
            // must stay skipped here.
            //
            // An attached `commit_participant`, however, is not that
            // bookkeeping: WS4 phase 2's inline text/dense/sparse/graph
            // publication (`InlineTextPublication.stage` and siblings)
            // reuses this same attachment slot purely to get "run once,
            // inside this transaction, before commit" -- it ignores the
            // position bytes entirely and has nothing to do with
            // replication. Skipping it here (as this function used to,
            // unconditionally, whenever no document/artifact was touched)
            // silently dropped every inline index-catalog/progress mutation
            // a participant staged: the write still acknowledged
            // successfully (its in-memory projection was installed
            // regardless), but nothing durable ever reached the native
            // transaction, so the effect vanished on the next reopen. A
            // participant that DOES need authority (e.g.
            // `artifact_authored_acceptance`'s `Prepared.participant`) is
            // only ever attached by its own caller when authority is
            // already known to be active, so it is safe to always invoke
            // whatever is attached here.
            self.staged = true;
            if (self.participant) |participant| {
                var view_txn = txn;
                try participant.stage(participant.ptr, @import("commit_participant.zig").View.from(&view_txn), &.{});
            }
            return;
        }
        errdefer self.poisoned = true;
        const expected = self.selected orelse return error.ArtifactCatalogCorrupt;
        const current = (try publication.authority(txn)) orelse return error.RetainedEffectsFenceMismatch;
        if (!std.meta.eql(expected, current)) return error.RetainedEffectsFenceMismatch;
        const owner = (try authority.load(txn)) orelse return error.OnlineSourceScopeChanged;
        if (!std.mem.eql(u8, &owner.namespace, &expected.namespace)) return error.IdentityNamespaceMismatch;
        self.staging = true;
        defer self.staging = false;
        const position: publication.Position = switch (owner.kind) {
            .raft => blk: {
                // Presence of an older stored marker is not proof: only a
                // marker observed in this exact transaction grants authority.
                const marker = self.raft_marker orelse return error.RetainedEffectsFenceMismatch;
                const result: publication.Position = .{ .raft = .{ .term = std.mem.readInt(u64, marker[0..8], .little), .index = std.mem.readInt(u64, marker[8..16], .little) } };
                try result.validate();
                break :blk result;
            },
            .native => blk: {
                if (self.raft_marker != null) return error.OnlineSourceScopeChanged;
                const sequence = if (retained_advanced or self.native_position != null) owner.sequence else try authority.advance(txn, expected.namespace, null);
                if (self.native_position) |observed| if (observed != sequence) return error.OnlineSourceScopeChanged;
                break :blk .{ .native = .{ .namespace = publication.namespaceFromBytes(expected.namespace), .sequence = sequence } };
            },
        };
        const encoded = try position.encode();
        const replay_sequence = if (!self.replay_ambiguous and self.replay_sequence != null and self.replay_next != null and
            self.replay_sequence.? != std.math.maxInt(u64) and self.replay_next.? == self.replay_sequence.? + 1) self.replay_sequence else null;
        if (replay_sequence == null) try @import("db/artifact_source_gap.zig").record(txn);
        const materialization = try (publication.Materialization{ .position = position, .replay_sequence = replay_sequence }).encode();
        // Capture sees every physical source mutation, including ordered
        // publications and TTL/transaction writes that bypass DB append
        // helpers. Keep projection frontiers in this same writer transaction.
        // An unsequenced mutation invalidates the shortcut conservatively.
        if (self.documents.count() != 0) try stageReplayFrontier(txn, &keys.primary_source_revision_key, replay_sequence);
        const Layout = @import("db/artifact_coverage_layout.zig").Layout;
        var layout: ?Layout = null;
        defer if (layout) |*value| value.deinit();
        var iter = self.documents.iterator();
        while (iter.next()) |entry| {
            const document = entry.key_ptr;
            try txn.put(&publication.inputRevisionKey(expected.namespace, document.*), &encoded);
            try txn.put(&publication.materializationRevisionKey(expected.namespace, document.*), &materialization);
            _ = try @import("db/artifact_producer_obligations.zig").mark(self.allocator orelse return error.ArtifactCatalogCorrupt, txn, expected, document.*, position);
            if (entry.value_ptr.*) {
                // A delete can be followed by a replacement in this same
                // transaction. Validate absence of both row representations.
                const alloc = self.allocator orelse return error.ArtifactCatalogCorrupt;
                const tombstone = publication.capturePrimaryTombstoneSource(alloc, txn, expected.namespace, document.*) catch |err| switch (err) {
                    error.EnrichmentSourceChanged => continue,
                    else => return err,
                };
                defer alloc.free(tombstone.document_key);
                if (layout == null) layout = try Layout.prepare(alloc, try @import("db/artifact_inventory.zig").catalogs(txn), expected);
                try layout.?.retirePrimary(alloc, txn, tombstone.document_key);
            }
        }
        var invalidated = self.invalidate_empty_windows.keyIterator();
        while (invalidated.next()) |key| txn.delete(key) catch |err| switch (err) {
            error.NotFound => {},
            else => return err,
        };
        var artifacts = self.artifacts.keyIterator();
        while (artifacts.next()) |artifact| try txn.put(&publication.artifactRevisionKey(expected.namespace, artifact.*), &encoded);
        // A producer's closed result is invalidated by changes to that stream,
        // not by unrelated siblings publishing against the same primary row.
        var scope_keys: std.AutoHashMapUnmanaged(publication.ProducerScopeRevisionKey, void) = .empty;
        const scope_alloc = self.allocator orelse return error.ArtifactCatalogCorrupt;
        defer scope_keys.deinit(scope_alloc);
        var scope_artifacts = self.artifacts.keyIterator();
        while (scope_artifacts.next()) |artifact| {
            const stream = (try keys.artifactNameAlloc(scope_alloc, artifact.*)) orelse continue;
            defer scope_alloc.free(stream);
            const frontier_key = try keys.artifactSourceRevisionKeyAlloc(scope_alloc, stream);
            defer scope_alloc.free(frontier_key);
            try stageReplayFrontier(txn, frontier_key, replay_sequence);
            const document = try @import("db/artifact_publication_owner.zig").documentAlloc(scope_alloc, artifact.*);
            defer scope_alloc.free(document);
            const key = publication.producerScopeRevisionKey(expected.namespace, document, stream);
            if (!(try scope_keys.getOrPut(scope_alloc, key)).found_existing) try txn.put(&key, &encoded);
        }
        if (self.participant) |participant| {
            var view_txn = txn;
            try participant.stage(participant.ptr, @import("commit_participant.zig").View.from(&view_txn), &encoded);
        }
        var owners = self.artifact_owners.keyIterator();
        while (owners.next()) |document| {
            if (!self.documents.contains(document.*)) {
                try txn.put(&publication.materializationRevisionKey(expected.namespace, document.*), &materialization);
                // A changed scope set can introduce required outputs that
                // have no old provenance reference for the validation sweep
                // to discover. Reopen completion once per affected owner,
                // preserving its PRIMARY position rather than substituting
                // this artifact publication's materialization position.
                const input_position = try publication.inputRevision(txn, expected.namespace, document.*);
                _ = try @import("db/artifact_producer_obligations.zig").mark(self.allocator orelse return error.ArtifactCatalogCorrupt, txn, expected, document.*, input_position);
            }
        }
        if (try @import("db/artifact_producer_obligations.zig").loadMetadata(txn) != null)
            try @import("db/artifact_producer_validation.zig").invalidate(self.allocator orelse return error.ArtifactCatalogCorrupt, txn, expected);
        self.staged = true;
    }
};

test "ordered artifact inventory input capture requires same transaction authority and distinguishes native clocks" {
    const Fake = struct {
        const Cursor = struct {
            const Row = struct { key: []const u8, value: []const u8 };
            store: *const Store,
            key: ?[]const u8 = null,

            pub fn seekAtOrAfter(self: *@This(), lower: []const u8) !?Row {
                return self.seek(lower, true);
            }

            pub fn next(self: *@This()) !?Row {
                return self.seek(self.key orelse return null, false);
            }

            fn seek(self: *@This(), lower: []const u8, inclusive: bool) ?Row {
                var best: ?Row = null;
                var entries = self.store.values.iterator();
                while (entries.next()) |entry| {
                    const key = entry.key_ptr.*;
                    const order = std.mem.order(u8, key, lower);
                    if (order == .lt or (order == .eq and !inclusive)) continue;
                    if (best) |row| if (std.mem.order(u8, key, row.key) != .lt) continue;
                    best = .{ .key = key, .value = entry.value_ptr.* };
                }
                self.key = if (best) |row| row.key else null;
                return best;
            }

            pub fn close(_: *@This()) void {}
        };

        const Store = @This();
        values: std.StringHashMap([]u8),

        pub fn openPhysicalCursorAdapter(self: *const Store) !Cursor {
            return .{ .store = self };
        }

        pub fn delete(self: *@This(), key: []const u8) !void {
            if (self.values.fetchRemove(key)) |entry| {
                std.testing.allocator.free(entry.key);
                std.testing.allocator.free(entry.value);
            }
        }
        pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
            return self.values.get(key) orelse error.NotFound;
        }
        pub fn put(self: *@This(), key: []const u8, value: []const u8) !void {
            const owned = try std.testing.allocator.dupe(u8, value);
            errdefer std.testing.allocator.free(owned);
            if (self.values.getPtr(key)) |old| {
                std.testing.allocator.free(old.*);
                old.* = owned;
            } else {
                const owned_key = try std.testing.allocator.dupe(u8, key);
                errdefer std.testing.allocator.free(owned_key);
                try self.values.put(owned_key, owned);
            }
        }
        pub fn deinit(self: *@This()) void {
            var iter = self.values.iterator();
            while (iter.next()) |entry| {
                std.testing.allocator.free(entry.key_ptr.*);
                std.testing.allocator.free(entry.value_ptr.*);
            }
            self.values.deinit();
        }
    };
    const alloc = std.testing.allocator;
    const namespace: [24]u8 = @splat(1);
    const activation: publication.Command = .{ .mode = .activate, .namespace = namespace, .authority_epoch = 1, .catalog_digest = @splat(2), .producer_name = "", .producer_generation = 0, .sources = &.{}, .mutations = &.{}, .publication_digest = @splat(0) };
    const document = try keys.documentKeyAlloc(alloc, "doc");
    defer alloc.free(document);
    for ([_]authority.Kind{ .raft, .native }) |kind| {
        var txn: Fake = .{ .values = std.StringHashMap([]u8).init(alloc) };
        defer txn.deinit();
        try authority.bind(&txn, kind, namespace);
        try publication.stageAuthority(&txn, activation);
        const obligations = @import("db/artifact_producer_obligations.zig");
        const active = (try publication.authority(&txn)).?;
        try obligations.begin(alloc, &txn, active);
        try @import("db/artifact_producer_validation.zig").begin(alloc, &txn, active);
        var capture: Capture = .{};
        defer capture.deinit(alloc);
        try capture.touch(alloc, &txn, document, "row");
        try txn.put(document, "row");
        if (kind == .raft) {
            var marker: [16]u8 = undefined;
            std.mem.writeInt(u64, marker[0..8], 2, .little);
            std.mem.writeInt(u64, marker[8..16], 9, .little);
            // An old persisted watermark alone must not grant authority.
            try txn.put(&keys.ordered_document_applied_entry_key, &marker);
            try std.testing.expectError(error.RetainedEffectsFenceMismatch, capture.stage(&txn, false));
            capture.poisoned = false;
            try capture.touch(alloc, &txn, &keys.ordered_document_applied_entry_key, &marker);
        }
        try capture.stage(&txn, false);
        const position = (try publication.inputRevision(&txn, namespace, "doc")).?;
        try std.testing.expectEqualDeep(position, (try publication.materializationRevision(&txn, namespace, "doc")).?);
        try std.testing.expectEqual(null, (try publication.materializationState(&txn, namespace, "doc")).?.replay_sequence);
        if (kind == .raft) {
            try std.testing.expectEqualDeep(@as(publication.Position, .{ .raft = .{ .term = 2, .index = 9 } }), position);
        } else {
            try std.testing.expect(position == .native);
            try std.testing.expectEqual(@as(u64, 1), position.native.sequence);
            try std.testing.expectEqual(@as(u64, 1), (try authority.load(&txn)).?.sequence);
        }
        try capture.stage(&txn, false);
        try std.testing.expectEqualDeep(position, (try publication.inputRevision(&txn, namespace, "doc")).?);
        const original_work = (try obligations.lookupWork(alloc, &txn, active, "doc")).?;
        try obligations.complete(alloc, &txn, active, original_work);
        try std.testing.expectEqual(@as(u64, 0), (try obligations.load(&txn)).?.pending_documents);
        const manifests = @import("db/artifact_chunk_manifest.zig");
        const root = try manifests.keyAlloc(alloc, "doc", "chunks");
        defer alloc.free(root);
        const unit = try manifests.scopedKeyAlloc(alloc, "doc", "chunks", "unit\x00");
        defer alloc.free(unit);
        const root_zero = try keys.chunkArtifactKeyAlloc(alloc, "doc", "chunks", 0);
        defer alloc.free(root_zero);
        const root_one = try keys.chunkArtifactKeyAlloc(alloc, "doc", "chunks", 1);
        defer alloc.free(root_one);
        const unit_zero = try keys.documentUnitChunkArtifactKeyAlloc(alloc, "doc", "chunks", "unit\x00", 0);
        defer alloc.free(unit_zero);
        var chunk_capture: Capture = .{};
        defer chunk_capture.deinit(alloc);
        var replay_next: [8]u8 = undefined;
        std.mem.writeInt(u64, &replay_next, 42, .little);
        const replay_key = keys.replayEntryKey(keys.replay_all_kind, 41);
        try chunk_capture.touch(alloc, &txn, &keys.replay_meta_next_sequence_key, &replay_next);
        try txn.put(&keys.replay_meta_next_sequence_key, &replay_next);
        try chunk_capture.touch(alloc, &txn, &replay_key, "journal");
        try txn.put(&replay_key, "journal");
        try chunk_capture.touch(alloc, &txn, root_zero, "new");
        try chunk_capture.touch(alloc, &txn, root_one, null);
        try chunk_capture.touch(alloc, &txn, unit_zero, null);
        const head = try alloc.dupe(u8, unit);
        defer alloc.free(head);
        head[keys.findComponentTerminator(head, 1).? + 2] = keys.producer_generation_head_kind;
        try chunk_capture.touch(alloc, &txn, head, null);
        const extraction = try @import("db/artifact_generation_scope.zig").extractionKeyAlloc(alloc, "doc", "chunks");
        defer alloc.free(extraction);
        const extraction_head = try alloc.dupe(u8, extraction);
        defer alloc.free(extraction_head);
        extraction_head[keys.findComponentTerminator(extraction_head, 1).? + 2] = keys.extraction_generation_head_kind;
        try chunk_capture.touch(alloc, &txn, extraction_head, null);
        // Head and member changes deduplicate the same stream witness.
        try std.testing.expectEqual(@as(usize, 8), chunk_capture.artifacts.count());
        // A vector attached to a media window advances its own producer's
        // scope and replay frontier, including for binary stream names.
        const window = try keys.mediaWindowKeyAlloc(alloc, unit_zero, 9);
        defer alloc.free(window);
        const vector = try keys.derivedEmbeddingArtifactKeyAlloc(alloc, window, "v\x00s");
        defer alloc.free(vector);
        try chunk_capture.touch(alloc, &txn, vector, null);
        try std.testing.expect(chunk_capture.artifacts.contains(vector));
        try std.testing.expectEqual(@as(usize, 1), chunk_capture.artifact_owners.count());
        if (kind == .raft) {
            var marker: [16]u8 = undefined;
            std.mem.writeInt(u64, marker[0..8], 2, .little);
            std.mem.writeInt(u64, marker[8..16], 11, .little);
            try chunk_capture.touch(alloc, &txn, &keys.ordered_document_applied_entry_key, &marker);
        }
        try chunk_capture.stage(&txn, false);
        try std.testing.expectEqual(@as(?u64, 41), (try publication.materializationState(&txn, namespace, "doc")).?.replay_sequence);
        const chunks_frontier = try keys.artifactSourceRevisionKeyAlloc(alloc, "chunks");
        defer alloc.free(chunks_frontier);
        try std.testing.expectEqual(@as(u64, 41), std.mem.readInt(u64, (try txn.get(chunks_frontier))[0..8], .big));
        const vector_frontier = try keys.artifactSourceRevisionKeyAlloc(alloc, "v\x00s");
        defer alloc.free(vector_frontier);
        try std.testing.expectEqual(@as(u64, 41), std.mem.readInt(u64, (try txn.get(vector_frontier))[0..8], .big));
        try std.testing.expectEqualDeep(
            try publication.artifactRevision(&txn, namespace, vector),
            try publication.producerScopeRevision(&txn, namespace, "doc", "v\x00s"),
        );
        // Artifact publication cannot impersonate a primary write.
        try std.testing.expectError(error.NotFound, txn.get(&keys.primary_source_revision_key));
        const reopened_work = (try obligations.lookupWork(alloc, &txn, active, "doc")).?;
        try std.testing.expectEqualDeep(original_work.position, reopened_work.position);
        try std.testing.expectEqual(original_work.revision + 1, reopened_work.revision);
        try std.testing.expectEqual(@as(u64, 1), (try obligations.load(&txn)).?.pending_documents);
        // Several changed artifacts for one owner reopen one obligation; a
        // repeated staging call cannot increment its revision again.
        try chunk_capture.stage(&txn, false);
        try std.testing.expectEqual(reopened_work.revision, (try obligations.lookupWork(alloc, &txn, active, "doc")).?.revision);
        // A later journal deletion must abort the transaction, not leave an
        // already-staged boundary referring to a retired replay record.
        try std.testing.expectError(error.RetainedEffectsMixedControl, chunk_capture.touch(alloc, &txn, &replay_key, null));
        try std.testing.expectError(error.RetainedEffectsTransactionFailed, chunk_capture.stage(&txn, false));
        try std.testing.expectError(error.NotFound, txn.get(root));
        try std.testing.expectError(error.NotFound, txn.get(unit));
        try std.testing.expectEqualDeep(try publication.artifactRevision(&txn, namespace, root_zero), try publication.artifactRevision(&txn, namespace, root));
        try std.testing.expectEqualDeep(try publication.artifactRevision(&txn, namespace, unit_zero), try publication.artifactRevision(&txn, namespace, unit));
        try std.testing.expectEqualDeep(try publication.artifactRevision(&txn, namespace, head), try publication.artifactRevision(&txn, namespace, unit));
        try std.testing.expectEqualDeep(try publication.artifactRevision(&txn, namespace, head), try publication.materializationRevision(&txn, namespace, "doc"));
        try std.testing.expectEqualDeep(try publication.artifactRevision(&txn, namespace, extraction_head), try publication.artifactRevision(&txn, namespace, extraction));
        // A graph tombstone changes the prefix witness even when no caller
        // writes a visible-count value. The sentinel is revision-only.
        const graph_key = try keys.graphEdgeArtifactKeyWithSourceAlloc(alloc, "doc", "graph", "links", "target", "source");
        defer alloc.free(graph_key);
        const sentinel = try keys.graphEdgeContenderCountKeyAlloc(alloc, "doc", "graph");
        defer alloc.free(sentinel);
        var graph_capture: Capture = .{};
        defer graph_capture.deinit(alloc);
        // Reusing an old journal record and watermark cannot certify new
        // effects, even when both keys appear in this physical transaction.
        try graph_capture.touch(alloc, &txn, &keys.replay_meta_next_sequence_key, &replay_next);
        try graph_capture.touch(alloc, &txn, &replay_key, "journal");
        try graph_capture.touch(alloc, &txn, graph_key, null);
        if (kind == .raft) {
            var marker: [16]u8 = undefined;
            std.mem.writeInt(u64, marker[0..8], 2, .little);
            std.mem.writeInt(u64, marker[8..16], 10, .little);
            try graph_capture.touch(alloc, &txn, &keys.ordered_document_applied_entry_key, &marker);
        }
        try graph_capture.stage(&txn, false);
        try std.testing.expectEqual(null, (try publication.materializationState(&txn, namespace, "doc")).?.replay_sequence);
        try std.testing.expectError(error.NotFound, txn.get(sentinel));
        try std.testing.expect((try publication.artifactRevision(&txn, namespace, sentinel)) != null);
        try std.testing.expectEqualDeep(try publication.artifactRevision(&txn, namespace, graph_key), try publication.artifactRevision(&txn, namespace, sentinel));
        try std.testing.expectEqualDeep(try publication.artifactRevision(&txn, namespace, graph_key), try publication.materializationRevision(&txn, namespace, "doc"));
        try std.testing.expectEqualDeep(position, (try publication.inputRevision(&txn, namespace, "doc")).?);
        const before_other = try publication.materializationRevision(&txn, namespace, "doc");
        var other_capture: Capture = .{};
        defer other_capture.deinit(alloc);
        const other = try keys.chunkArtifactKeyAlloc(alloc, "other\x00", "chunks", 0);
        defer alloc.free(other);
        try other_capture.touch(alloc, &txn, other, "value");
        if (kind == .raft) {
            var marker: [16]u8 = undefined;
            std.mem.writeInt(u64, marker[0..8], 2, .little);
            std.mem.writeInt(u64, marker[8..16], 12, .little);
            try other_capture.touch(alloc, &txn, &keys.ordered_document_applied_entry_key, &marker);
        }
        try other_capture.stage(&txn, false);
        try std.testing.expectEqualDeep(before_other, try publication.materializationRevision(&txn, namespace, "doc"));
        try std.testing.expect((try publication.materializationRevision(&txn, namespace, "other\x00")) != null);
        // Nested resolver ownership belongs to the original document, not the
        // encoded chunk key. Producer completion must watch the same owner.
        const resolution = try keys.resolutionArtifactKeyAlloc(alloc, unit_zero, "entities");
        defer alloc.free(resolution);
        var nested: Capture = .{};
        defer nested.deinit(alloc);
        try nested.touch(alloc, &txn, resolution, null);
        try std.testing.expect(nested.artifact_owners.contains("doc"));
        try std.testing.expect(!nested.artifact_owners.contains(unit_zero));

        // A direct physical primary deletion, outside a DB append helper,
        // still fences consumers at its exact replay sequence.
        // No embedding artifact exists for a skipped source. The primary
        // delete must withdraw its credit even without a producer mutation.
        const inventory = @import("db/artifact_inventory.zig");
        const epoch = @import("db/artifact_coverage_epoch.zig");
        const catalog = "AIDX\x02\x00\x00\x00\x01\x00\x00\x00" ++
            "\x01\x00\x00\x00g\x01\x02\x00\x00\x00{}\x07\x00\x00\x00\x00\x00\x00\x00";
        try txn.put(inventory.index_key, catalog);
        var layout = try @import("db/artifact_coverage_layout.zig").Layout.prepare(alloc, .{ .indexes = catalog }, active);
        defer layout.deinit();
        try std.testing.expect(try layout.initializeEmpty(&txn));
        const skip_key = try epoch.marker(alloc, active, "g", 7, "doc");
        defer alloc.free(skip_key);
        const skip_count = try epoch.counter(alloc, active, "g", 7, "skipped");
        defer alloc.free(skip_count);
        try txn.put(skip_key, "skipped");
        try txn.put(skip_count, &.{ 2, 0, 0, 0, 0, 0, 0, 0 });
        var deletion: Capture = .{};
        defer deletion.deinit(alloc);
        std.mem.writeInt(u64, &replay_next, 44, .little);
        const deletion_replay = keys.replayEntryKey(keys.replay_all_kind, 43);
        try deletion.touch(alloc, &txn, &keys.replay_meta_next_sequence_key, &replay_next);
        try deletion.touch(alloc, &txn, &deletion_replay, "journal");
        try deletion.touch(alloc, &txn, document, null);
        try txn.delete(document);
        if (kind == .raft) {
            var marker: [16]u8 = undefined;
            std.mem.writeInt(u64, marker[0..8], 2, .little);
            std.mem.writeInt(u64, marker[8..16], 13, .little);
            try deletion.touch(alloc, &txn, &keys.ordered_document_applied_entry_key, &marker);
        }
        try deletion.stage(&txn, false);
        try std.testing.expectError(error.NotFound, txn.get(skip_key));
        try layout.retire(alloc, &txn, "doc");
        try std.testing.expectEqual(@as(u64, 1), try keys.decodeDerivedCoverageOutcomeCount(try txn.get(skip_count)));
        try std.testing.expectEqual(@as(u64, 43), std.mem.readInt(u64, (try txn.get(&keys.primary_source_revision_key))[0..8], .big));
        // The earlier unsequenced write to the same stream revoked its
        // marker; a later primary event cannot manufacture that proof.
        try std.testing.expectError(error.NotFound, txn.get(chunks_frontier));

        // An unsequenced replacement must revoke the scoped shortcut.
        var replacement: Capture = .{};
        defer replacement.deinit(alloc);
        try txn.put(skip_key, "skipped");
        try txn.put(skip_count, &.{ 2, 0, 0, 0, 0, 0, 0, 0 });
        try replacement.touch(alloc, &txn, document, null);
        try replacement.touch(alloc, &txn, document, "replacement");
        try txn.put(document, "replacement");
        if (kind == .raft) {
            var marker: [16]u8 = undefined;
            std.mem.writeInt(u64, marker[0..8], 2, .little);
            std.mem.writeInt(u64, marker[8..16], 14, .little);
            try replacement.touch(alloc, &txn, &keys.ordered_document_applied_entry_key, &marker);
        }
        try replacement.stage(&txn, false);
        try std.testing.expectEqualStrings("skipped", try txn.get(skip_key));
        try std.testing.expectEqual(@as(u64, 2), try keys.decodeDerivedCoverageOutcomeCount(try txn.get(skip_count)));
        try std.testing.expectError(error.NotFound, txn.get(&keys.primary_source_revision_key));

        // Seed-only replacement and removal leave the primary row unchanged.
        // An ordered producer which captured the preceding revision must lose
        // its fence for both transitions.
        const seeds = @import("db/artifact_seed_chunks.zig");
        const seed_key = try seeds.keyAlloc(alloc, "doc", "chunks");
        defer alloc.free(seed_key);
        const origin_key = try seeds.assetKeyAlloc(alloc, "doc", "asset");
        defer alloc.free(origin_key);
        var previous = (try publication.inputRevision(&txn, namespace, "doc")).?;
        for ([_]?[]const u8{ "accepted", null }, 15..) |value, index| {
            var seed_capture: Capture = .{};
            defer seed_capture.deinit(alloc);
            try seed_capture.touch(alloc, &txn, origin_key, "origin");
            try std.testing.expectEqual(@as(usize, 0), seed_capture.documents.count());
            try seed_capture.touch(alloc, &txn, seed_key, value);
            if (value) |bytes| try txn.put(seed_key, bytes) else try txn.delete(seed_key);
            if (kind == .raft) {
                var marker: [16]u8 = undefined;
                std.mem.writeInt(u64, marker[0..8], 2, .little);
                std.mem.writeInt(u64, marker[8..16], @intCast(index), .little);
                try seed_capture.touch(alloc, &txn, &keys.ordered_document_applied_entry_key, &marker);
            }
            try seed_capture.stage(&txn, false);
            const next = (try publication.inputRevision(&txn, namespace, "doc")).?;
            try std.testing.expect(!std.meta.eql(previous, next));
            try std.testing.expectEqualStrings("replacement", try txn.get(document));
            previous = next;
        }

        // A split recounts only the retained range. Both physical rows and
        // their old markers can survive until the next ordered merge scrub.
        const ranges = @import("db/range_state.zig");
        const hidden_skip = try epoch.marker(alloc, active, "g", 7, "m");
        defer alloc.free(hidden_skip);
        const hidden_produced = try epoch.marker(alloc, active, "g", 7, "z");
        defer alloc.free(hidden_produced);
        const produced_count = try epoch.counter(alloc, active, "g", 7, "produced");
        defer alloc.free(produced_count);
        const one = [_]u8{ 1, 0, 0, 0, 0, 0, 0, 0 };
        const zero = @as([8]u8, @splat(0));
        const retained_skip = try keys.documentKeyAlloc(alloc, "m");
        defer alloc.free(retained_skip);
        const retained_produced = try keys.documentKeyAlloc(alloc, "z");
        defer alloc.free(retained_produced);
        try txn.put(retained_skip, "retained");
        try txn.put(retained_produced, "retained");
        try txn.put(hidden_skip, "skipped");
        try txn.put(hidden_produced, "produced");
        try txn.put(produced_count, &one);
        const narrowed = try ranges.encodeRangeAlloc(alloc, .{ .start = "", .end = "m" });
        defer alloc.free(narrowed);
        try txn.put(ranges.range_key, narrowed);
        try txn.put(skip_count, &one);
        try txn.put(produced_count, &zero);
        var cleanup: Capture = .{};
        defer cleanup.deinit(alloc);
        for ([_][]const u8{ retained_skip, retained_produced }) |stale| {
            try cleanup.touch(alloc, &txn, stale, null);
            try txn.delete(stale);
        }
        if (kind == .raft) {
            var marker: [16]u8 = undefined;
            std.mem.writeInt(u64, marker[0..8], 2, .little);
            std.mem.writeInt(u64, marker[8..16], 17, .little);
            try cleanup.touch(alloc, &txn, &keys.ordered_document_applied_entry_key, &marker);
        }
        try cleanup.stage(&txn, false);
        try std.testing.expectError(error.NotFound, txn.get(hidden_skip));
        try std.testing.expectError(error.NotFound, txn.get(hidden_produced));
        try std.testing.expectEqualStrings("skipped", try txn.get(skip_key));
        try std.testing.expectEqualSlices(u8, &one, try txn.get(skip_count));
        try std.testing.expectEqualSlices(u8, &zero, try txn.get(produced_count));

        // Missing retained markers are idempotent. Corrupt markers and
        // broken baselines remain errors, even outside the serving range.
        try layout.retirePrimary(alloc, &txn, "m");
        try txn.put(hidden_skip, "bad");
        try std.testing.expectError(error.InvalidDerivedCoverageOutcome, layout.retirePrimary(alloc, &txn, "m"));
        try txn.put(hidden_skip, "skipped");
        try txn.delete(produced_count);
        try std.testing.expectError(error.ArtifactCoverageBaselinePending, layout.retirePrimary(alloc, &txn, "m"));
        try std.testing.expectEqualStrings("skipped", try txn.get(hidden_skip));
        try txn.put(produced_count, &zero);
        try layout.retirePrimary(alloc, &txn, "doc");
        try std.testing.expectEqualSlices(u8, &zero, try txn.get(skip_count));
        try txn.put(skip_key, "skipped");
        try std.testing.expectError(error.InvalidDerivedCoverageCounter, layout.retirePrimary(alloc, &txn, "doc"));
    }
}

// Regression for `writeReplayEntries` handing `touch` its already-read
// pre-write value of `replay_meta_next_sequence_key` (`replay_meta_previous_hint`)
// instead of letting `touch` read that same key a second time. A hint that
// disagreed with the real stored bytes, or that leaked into some later,
// unhinted call, would silently change which commits get an ambiguous
// replay sequence -- exactly the kind of cache bug the design review asked
// for a test on.
test "artifact input capture's replay-meta previous hint matches a direct txn.get, and is cleared after one touch" {
    const Fake = struct {
        values: std.StringHashMap([]u8),
        pub fn delete(self: *@This(), key: []const u8) !void {
            if (self.values.fetchRemove(key)) |entry| {
                std.testing.allocator.free(entry.key);
                std.testing.allocator.free(entry.value);
            }
        }
        pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
            return self.values.get(key) orelse error.NotFound;
        }
        pub fn put(self: *@This(), key: []const u8, value: []const u8) !void {
            const owned = try std.testing.allocator.dupe(u8, value);
            errdefer std.testing.allocator.free(owned);
            if (self.values.getPtr(key)) |old| {
                std.testing.allocator.free(old.*);
                old.* = owned;
            } else {
                const owned_key = try std.testing.allocator.dupe(u8, key);
                errdefer std.testing.allocator.free(owned_key);
                try self.values.put(owned_key, owned);
            }
        }
        pub fn deinit(self: *@This()) void {
            var iter = self.values.iterator();
            while (iter.next()) |entry| {
                std.testing.allocator.free(entry.key_ptr.*);
                std.testing.allocator.free(entry.value_ptr.*);
            }
            self.values.deinit();
        }
    };
    const alloc = std.testing.allocator;
    const namespace: [24]u8 = @splat(3);
    const activation: publication.Command = .{ .mode = .activate, .namespace = namespace, .authority_epoch = 1, .catalog_digest = @splat(2), .producer_name = "", .producer_generation = 0, .sources = &.{}, .mutations = &.{}, .publication_digest = @splat(0) };
    var txn: Fake = .{ .values = std.StringHashMap([]u8).init(alloc) };
    defer txn.deinit();
    try authority.bind(&txn, .native, namespace);
    try publication.stageAuthority(&txn, activation);

    var stored: [8]u8 = undefined;
    std.mem.writeInt(u64, &stored, 5, .little);
    try txn.put(&keys.replay_meta_next_sequence_key, &stored);

    var next_bytes: [8]u8 = undefined;
    std.mem.writeInt(u64, &next_bytes, 6, .little);

    // Baseline: no hint, so `touch` reads the key itself -- today's
    // behavior, unchanged.
    var without_hint: Capture = .{};
    defer without_hint.deinit(alloc);
    try without_hint.touch(alloc, &txn, &keys.replay_meta_next_sequence_key, &next_bytes);
    try std.testing.expect(!without_hint.replay_ambiguous);
    try std.testing.expectEqual(@as(?u64, 6), without_hint.replay_next);

    // Hinted with the exact pre-write bytes `writeReplayEntries` would have
    // stashed (the real stored value): identical outcome, no `txn.get`
    // needed, and the hint is gone afterward so it can never be reused by
    // a later, unrelated `touch` call on the same `Capture`.
    var with_hint: Capture = .{};
    defer with_hint.deinit(alloc);
    with_hint.replay_meta_previous_hint = @as(?[8]u8, stored);
    try with_hint.touch(alloc, &txn, &keys.replay_meta_next_sequence_key, &next_bytes);
    try std.testing.expect(!with_hint.replay_ambiguous);
    try std.testing.expectEqual(@as(?u64, 6), with_hint.replay_next);
    try std.testing.expect(with_hint.replay_meta_previous_hint == null);

    // A hint reporting a *different* previous value than what is actually
    // stored changes the ambiguity verdict exactly the way a direct
    // `txn.get` returning that same (different) value would -- proving the
    // hint's bytes are what drive the check, not a fixed true/false.
    var disagreeing: Capture = .{};
    defer disagreeing.deinit(alloc);
    var higher_previous: [8]u8 = undefined;
    std.mem.writeInt(u64, &higher_previous, 99, .little);
    disagreeing.replay_meta_previous_hint = @as(?[8]u8, higher_previous);
    try disagreeing.touch(alloc, &txn, &keys.replay_meta_next_sequence_key, &next_bytes);
    try std.testing.expect(disagreeing.replay_ambiguous);
}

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

//! Owned causal inputs shared by asynchronous producers. Provider execution
//! retains no storage snapshot; ordered publication revalidates every input.
const std = @import("std");
const publication = @import("artifact_publication.zig");

pub const Token = struct {
    arena: std.heap.ArenaAllocator,
    namespace: publication.Namespace,
    epoch: u64,
    catalog_digest: publication.Digest,
    producer_name: []const u8,
    producer_kind: @FieldType(publication.Command, "producer_kind"),
    producer_generation: u64,
    artifact_name: []const u8,
    source: publication.Source,
    inherited_sources: std.ArrayList(publication.Source) = .empty,
    producer_scope_key: []const u8 = "",
    execution_identity: ?publication.Digest = null,
    invocation_digest: ?publication.Digest = null,
    invocation_input: ?publication.Digest = null,
    effect_protocol: u16 = 14,
    /// Census readers accept any execution; producers explicitly bind even a null revision.
    execution_bound: bool = false,
    reads: std.ArrayList(publication.ArtifactSource) = .empty,
    preconditions: std.ArrayList(publication.ArtifactSource) = .empty,
    read_key_bytes: usize = 0,

    pub fn sources(self: *const Token) []const publication.Source {
        return if (self.inherited_sources.items.len == 0) (&self.source)[0..1] else self.inherited_sources.items;
    }

    fn sourceIndex(self: *const Token, document: []const u8) !u32 {
        const values = self.sources();
        var lower: usize = 0;
        var upper = values.len;
        while (lower < upper) {
            const middle = lower + (upper - lower) / 2;
            switch (std.mem.order(u8, values[middle].document_key, document)) {
                .lt => lower = middle + 1,
                .gt => upper = middle,
                .eq => return @intCast(middle),
            }
        }
        return error.ArtifactCatalogCorrupt;
    }

    pub fn inheritSources(self: *Token, incoming: []const publication.Source) !void {
        const owned = self.arena.allocator();
        const previous = self.sources();
        var cursor: usize = 0;
        var added: usize = 0;
        var added_bytes: usize = 0;
        for (incoming, 0..) |source, index| {
            if (source.document_key.len > publication.max_cursor_bytes) return error.ResourceBudgetExceeded;
            if (index != 0 and std.mem.order(u8, incoming[index - 1].document_key, source.document_key) != .lt) return error.ArtifactCatalogCorrupt;
            while (cursor < previous.len and std.mem.order(u8, previous[cursor].document_key, source.document_key) == .lt) : (cursor += 1) {}
            if (cursor < previous.len and std.mem.eql(u8, previous[cursor].document_key, source.document_key)) {
                const current = previous[cursor];
                if (current.exists != source.exists or current.timestamp != source.timestamp or
                    !std.meta.eql(current.content_digest, source.content_digest) or !std.meta.eql(current.input_position, source.input_position)) return error.EnrichmentSourceChanged;
            } else {
                added += 1;
                added_bytes +|= source.document_key.len;
            }
        }
        if (added == 0) return;
        if (added > publication.max_source_documents - previous.len or self.read_key_bytes +| added_bytes > publication.max_identity_bytes) return error.ResourceBudgetExceeded;
        const merged = try owned.alloc(publication.Source, previous.len + added);
        const ordinals = try owned.alloc(u32, previous.len);
        var old_index: usize = 0;
        var new_index: usize = 0;
        var output: usize = 0;
        while (old_index < previous.len or new_index < incoming.len) {
            if (old_index < previous.len and (new_index == incoming.len or std.mem.order(u8, previous[old_index].document_key, incoming[new_index].document_key) != .gt)) {
                merged[output] = previous[old_index];
                ordinals[old_index] = @intCast(output);
                if (new_index < incoming.len and std.mem.eql(u8, previous[old_index].document_key, incoming[new_index].document_key)) new_index += 1;
                old_index += 1;
            } else {
                merged[output] = incoming[new_index];
                merged[output].document_key = try owned.dupe(u8, incoming[new_index].document_key);
                new_index += 1;
            }
            output += 1;
        }
        // Merge and remap once per proof, rather than shifting every guard
        // once for each inherited neighbor. Repeated proofs allocate nothing.
        for (self.reads.items) |*guard| guard.source_index = ordinals[guard.source_index];
        for (self.preconditions.items) |*guard| guard.source_index = ordinals[guard.source_index];
        self.inherited_sources = .{ .items = merged, .capacity = merged.len, .pointer_stability = .{} };
        self.read_key_bytes += added_bytes;
    }

    /// Retain the causal input set of an accepted upstream result, not just
    /// its current bytes. A neighbor update must invalidate downstream work
    /// even while the stale upstream artifact awaits regeneration.
    pub fn inheritProof(self: *Token, proof: @import("artifact_producer_provenance.zig").Proof) !void {
        try proof.validate();
        if (proof.authority_epoch != self.epoch or !std.mem.eql(u8, &proof.namespace, &self.namespace) or
            !std.mem.eql(u8, &proof.catalog_digest, &self.catalog_digest)) return error.ArtifactCatalogDrift;
        try self.inheritSources(proof.sources);
        for (proof.artifact_sources) |guard| {
            if (guard.source_index >= proof.sources.len) return error.ArtifactCatalogCorrupt;
            try self.observeDigest(false, guard.key, guard.content_digest, guard.input_position, try self.sourceIndex(proof.sources[guard.source_index].document_key));
        }
    }

    pub fn deinit(self: *Token) void {
        self.arena.deinit();
        self.* = undefined;
    }

    /// Current semantic acceptance, not a transport acknowledgement. Resolve
    /// the full retained causal proof before a duplicate provider invocation.
    pub fn accepted(self: *Token, alloc: std.mem.Allocator, txn: anytype) !bool {
        var proof = try self.acceptedProof(alloc, txn);
        if (proof) |*value| {
            defer value.deinit();
            return true;
        }
        return false;
    }

    /// Completion censuses need the full causal scope, not only a boolean.
    /// Returning ownership avoids resolving and decoding the same proof twice.
    pub fn acceptedProof(self: *Token, alloc: std.mem.Allocator, txn: anytype) !?@import("artifact_producer_provenance.zig").Accepted {
        const selector = self.inputCommand();
        var current = (@import("artifact_producer_provenance.zig").readCurrentForSource(alloc, txn, selector, self.source) catch |err| switch (err) {
            error.EnrichmentSourceChanged => return null,
            else => return err,
        }) orelse return null;
        if ((self.execution_bound and !std.meta.eql(self.execution_identity, current.owned.proof.execution_identity)) or
            (self.invocation_digest != null and !std.mem.eql(u8, &selector.inputDigest(), &current.owned.proof.input_digest)))
        {
            current.deinit();
            return null;
        }
        return current;
    }

    /// Includes required absences (review overrides and sibling outputs).
    /// Seeing two versions of one input during computation forces a retry;
    /// publication must never bless a mixed-version provider result.
    pub fn observe(self: *Token, key: []const u8, raw: ?[]const u8, position: ?publication.Position) !void {
        return self.observeGuard(false, key, raw, position);
    }

    pub fn observePrecondition(self: *Token, key: []const u8, raw: ?[]const u8, position: ?publication.Position) !void {
        return self.observeGuard(true, key, raw, position);
    }

    /// Merge an ordered chunk window capture without duplicating its keys.
    /// The owner must keep the incoming key storage alive through submission.
    pub fn borrowWindowPreconditions(self: *Token, incoming: []const publication.ArtifactSource, key_bytes: usize) !void {
        if (incoming.len == 0) return;
        const previous = self.preconditions.items;
        if (self.reads.items.len + previous.len + incoming.len > publication.max_source_documents or
            self.read_key_bytes +| key_bytes > publication.max_identity_bytes) return error.ResourceBudgetExceeded;
        const source_index = try self.sourceIndex(self.source.document_key);
        const owned = self.arena.allocator();
        const merged = try owned.alloc(publication.ArtifactSource, previous.len + incoming.len);
        errdefer owned.free(merged);
        var i: usize = 0;
        var j: usize = 0;
        for (merged) |*guard| {
            const order: std.math.Order = if (i == previous.len) .gt else if (j == incoming.len) .lt else std.mem.order(u8, previous[i].key, incoming[j].key);
            switch (order) {
                .lt => {
                    guard.* = previous[i];
                    i += 1;
                },
                .gt => {
                    guard.* = incoming[j];
                    guard.source_index = source_index;
                    j += 1;
                },
                .eq => return error.EnrichmentSourceChanged,
            }
        }
        self.preconditions.deinit(owned);
        self.preconditions = .{ .items = merged, .capacity = merged.len, .pointer_stability = .{} };
        self.read_key_bytes += key_bytes;
    }

    fn observeGuard(self: *Token, precondition: bool, key: []const u8, raw: ?[]const u8, position: ?publication.Position) !void {
        var digest: ?publication.Digest = null;
        if (raw) |value| {
            var raw_digest: publication.Digest = undefined;
            std.crypto.hash.sha2.Sha256.hash(value, &raw_digest, .{});
            digest = raw_digest;
        }
        return self.observeDigest(precondition, key, digest, position, try self.sourceIndex(self.source.document_key));
    }

    fn observeDigest(self: *Token, precondition: bool, key: []const u8, digest: ?publication.Digest, position: ?publication.Position, source_index: u32) !void {
        const guards = if (precondition) &self.preconditions else &self.reads;
        var insertion: usize = guards.items.len;
        for (guards.items, 0..) |existing, i| {
            const order = std.mem.order(u8, existing.key, key);
            if (order == .lt) continue;
            if (order == .gt) {
                insertion = i;
                break;
            }
            if (existing.source_index != source_index or !std.meta.eql(existing.content_digest, digest) or !std.meta.eql(existing.input_position, position))
                return error.EnrichmentSourceChanged;
            return;
        }
        if (self.reads.items.len + self.preconditions.items.len >= publication.max_source_documents or key.len > publication.max_cursor_bytes or
            self.read_key_bytes +| key.len > publication.max_identity_bytes) return error.ResourceBudgetExceeded;
        const owned = self.arena.allocator();
        try guards.insert(owned, insertion, .{ .key = try owned.dupe(u8, key), .content_digest = digest, .input_position = position, .source_index = source_index });
        self.read_key_bytes += key.len;
    }

    pub fn command(self: *Token, mutations: []const publication.Mutation) !publication.Command {
        const effects = try self.arena.allocator().dupe(publication.Mutation, mutations);
        for (effects) |*effect| {
            if (effect.source_index != 0) return error.InvalidBatchRequest;
            effect.source_index = try self.sourceIndex(self.source.document_key);
        }
        var result = self.inputCommand();
        result.mutations = effects;
        result.publication_digest = result.digest();
        return result;
    }

    pub fn inputCommand(self: *const Token) publication.Command {
        return .{
            .namespace = self.namespace,
            .authority_epoch = self.epoch,
            .catalog_digest = self.catalog_digest,
            .producer_name = self.producer_name,
            .producer_kind = self.producer_kind,
            .producer_generation = self.producer_generation,
            .producer_artifact_name = self.artifact_name,
            .producer_scope_key = self.producer_scope_key,
            .execution_identity = self.execution_identity,
            .invocation_digest = self.invocation_digest,
            .invocation_input = self.invocation_input,
            .sources = self.sources(),
            .artifact_sources = self.reads.items,
            .mutation_preconditions = self.preconditions.items,
            .mutations = &.{},
            .publication_digest = @splat(0),
        };
    }

    pub fn validate(self: *const Token, alloc: std.mem.Allocator, txn: anytype) !void {
        try self.validateInputs(alloc, txn);
        try publication.validateArtifactSources(alloc, txn, self.namespace, self.sources(), self.preconditions.items);
    }

    pub fn validateInputs(self: *const Token, alloc: std.mem.Allocator, txn: anytype) !void {
        const current = (try publication.authority(txn)) orelse return error.ArtifactCatalogDrift;
        if (current.epoch != self.epoch or !std.mem.eql(u8, &current.namespace, &self.namespace) or
            !std.mem.eql(u8, &current.catalog_digest, &self.catalog_digest)) return error.ArtifactCatalogDrift;
        try publication.validateSources(alloc, txn, self.namespace, self.sources());
        try publication.validateArtifactSources(alloc, txn, self.namespace, self.sources(), self.reads.items);
    }
};

test "privacy producer capture admits large identities and retains changed-source fencing" {
    const a = std.testing.allocator;
    const document = try a.alloc(u8, 5 * 1024 * 1024);
    defer a.free(document);
    @memset(document, 'x');
    var token: Token = .{
        .arena = std.heap.ArenaAllocator.init(a),
        .namespace = @splat(1),
        .epoch = 1,
        .catalog_digest = @splat(2),
        .producer_name = "assets",
        .producer_kind = .enrichment,
        .producer_generation = 1,
        .artifact_name = "assets",
        .source = .{ .document_key = document, .timestamp = 1, .content_digest = @splat(3), .input_position = null },
        .read_key_bytes = document.len,
    };
    defer token.deinit();
    try token.observe(document, "before", null);
    try token.observe(document, "before", null);
    try std.testing.expectEqual(@as(usize, 1), token.reads.items.len);
    try std.testing.expectError(error.EnrichmentSourceChanged, token.observe(document, "after", null));
}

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

//! An ordered replay request invalidates the previous input proof and creates
//! durable producer work in one transaction. Local journal sequence numbers
//! can differ between voters and cannot identify the accepted request.
const std = @import("std");
const Allocator = std.mem.Allocator;
const publication = @import("artifact_publication.zig");
const keys = @import("../internal_keys.zig");
const extraction = @import("artifact_extraction_generation.zig");
const intent = @import("artifact_reprocess_intent.zig");
const records = @import("artifact_seed_chunks.zig");
const activation = @import("artifact_catalog_activation.zig");
const Token = @import("artifact_producer_context.zig").Token;

fn optional(txn: anytype, key: []const u8) !?[]const u8 {
    return txn.get(key) catch |err| if (err == error.NotFound) null else return err;
}

pub fn capture(a: Allocator, txn: anytype, document: []const u8, producer: []const u8) !Token {
    return captureForReplay(a, txn, document, producer, null);
}

pub fn captureForReplay(a: Allocator, txn: anytype, document: []const u8, producer: []const u8, recipe: ?[]const u8) !Token {
    const authority = (try publication.authority(txn)) orelse return error.ArtifactCatalogDrift;
    var token: Token = .{
        .arena = std.heap.ArenaAllocator.init(a),
        .namespace = authority.namespace,
        .epoch = authority.epoch,
        .catalog_digest = authority.catalog_digest,
        .producer_name = undefined,
        .artifact_name = undefined,
        .producer_kind = .enrichment,
        .producer_generation = authority.epoch,
        .source = undefined,
    };
    errdefer token.deinit();
    const owned = token.arena.allocator();
    token.producer_name = try owned.dupe(u8, producer);
    token.artifact_name = token.producer_name;
    token.source = try publication.capturePrimarySource(owned, txn, authority.namespace, document);
    try observeOutputs(a, txn, &token, recipe);
    return token;
}

/// The producer has already captured and materialized the primary in
/// this snapshot. Reuse that observation, including a primary tombstone.
pub fn observeOutputs(a: Allocator, txn: anytype, token: *Token, recipe: ?[]const u8) !void {
    const document = token.source.document_key;
    const producer = token.producer_name;
    const owned = token.arena.allocator();
    const root = try keys.artifactNamedPrefixAlloc(owned, document, "asset", producer);
    const head = try extraction.headKeyAlloc(owned, document, producer);
    const receipt = try intent.receiptKeyAlloc(owned, document, producer);
    const manifest = try optional(txn, root);
    const current = try optional(txn, receipt);
    if (recipe) |config| if (current) |raw| {
        if (intent.orderedRepairDigest(raw) != null or intent.orderedDigest(raw) == null) {
            const generation = if (manifest) |value| (try @import("enrichment/document_extraction_completion.zig").snapshot(a, value)).generation else 0;
            records.checkPublicationSlot(a, txn, document, producer, config, generation, null, 0) catch |err| switch (err) {
                error.VersionConflict => return error.ArtifactReplayNotSubmitted,
                else => return err,
            };
        }
    };
    try token.observePrecondition(root, manifest, try publication.artifactRevision(txn, token.namespace, root));
    try token.observePrecondition(head, try optional(txn, head), try publication.artifactRevision(txn, token.namespace, head));
    try token.observe(receipt, current, try publication.artifactRevision(txn, token.namespace, receipt));
}

/// An older ordered write stamped both the edit and receipt with a
/// replica-local journal position. Propose only the shared edit digest.
/// The root, selected head, source and catalog stay guarded by the token.
pub fn adoptRepair(token: *Token, repair_key: []const u8, digest: publication.Digest) !publication.Command {
    var command = try request(token);
    const owned = token.arena.allocator();
    const guard = try owned.alloc(publication.ArtifactSource, 1);
    guard[0] = .{ .source_index = 0, .key = try owned.dupe(u8, repair_key), .content_digest = digest, .input_position = null };
    command.artifact_sources = guard;
    command.publication_digest = command.digest();
    return command;
}

pub fn request(token: *Token) !publication.Command {
    var command = try token.command(&.{});
    command.mode = .request_extraction;
    command.publication_digest = command.digest();
    return command;
}

// Legacy full-pass requests carried publication guards but no policy.
// New rotations of every scope use modelRequest so retries stay bound.
pub fn guardedAllRequest(token: *Token) !publication.Command {
    var command = try request(token);
    command.extraction_guarded_all = true;
    command.publication_digest = command.digest();
    return command;
}

pub fn modelRequest(token: *Token, binding: @import("types.zig").ModelRotation.Binding, revision: u64) !publication.Command {
    var command = try request(token);
    command.extraction_model_binding = binding;
    command.extraction_model_revision = revision;
    command.publication_digest = command.digest();
    return command;
}

pub fn digestRequest(token: *Token) !publication.Command {
    var command = try request(token);
    command.extraction_digest_only = true;
    command.publication_digest = command.digest();
    return command;
}

pub fn reviewRequest(token: *Token, mask: u8) !publication.Command {
    var command = try request(token);
    command.extraction_review_mask = mask;
    command.publication_digest = command.digest();
    return command;
}

/// An initial background publication can win the race with a replay.
/// Resolve the target at the ordered position, keeping the primary and
/// prior receipt guards. Incomplete-only scans retain both output guards.
pub fn unconditionalRequest(token: *Token) !publication.Command {
    var command = try request(token);
    command.mutation_preconditions = &.{};
    command.publication_digest = command.digest();
    return command;
}

// Admission and pending work have different lifetimes. A publication
// can retire a request before the submitter reacquires its owner lease.
// Share the bounded admission history with invocation replays, preserving
// the document and producer checks even after the receipt is gone.
fn acceptance(key: []const u8, digest: publication.Digest) publication.ReplayProbe {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly-extraction-acceptance-v1\x00");
    hash.update(&digest);
    hash.update(key);
    var result: publication.Digest = undefined;
    hash.final(&result);
    return .{ .digest = result };
}

pub fn observe(a: Allocator, txn: anytype, document: []const u8, producer: []const u8, digest: publication.Digest) !?u64 {
    const key = try intent.receiptKeyAlloc(a, document, producer);
    defer a.free(key);
    if (try activeReceipt(a, txn, document, producer, key, digest)) |index| return index;
    const index = try acceptance(key, digest).acceptedIndex(txn);
    return if (index == 0) null else index;
}

pub fn observeCurrent(a: Allocator, txn: anytype, document: []const u8, producer: []const u8, digest: publication.Digest) !?u64 {
    const key = try intent.receiptKeyAlloc(a, document, producer);
    defer a.free(key);
    return activeReceipt(a, txn, document, producer, key, digest);
}

fn activeReceipt(a: Allocator, txn: anytype, document: []const u8, producer: []const u8, key: []const u8, digest: publication.Digest) !?u64 {
    const raw = (try optional(txn, key)) orelse return null;
    if (!std.meta.eql(intent.orderedDigest(raw) orelse return null, digest)) return null;
    const target_key = try intent.keyAlloc(a, document, producer);
    defer a.free(target_key);
    const target = (try optional(txn, target_key)) orelse return error.ArtifactCatalogCorrupt;
    _ = try intent.extractionGeneration(target);
    return intent.receiptSequence(raw, target) orelse error.ArtifactCatalogCorrupt;
}

pub const Prepared = struct {
    arena: std.heap.ArenaAllocator,
    command: publication.Command,
    root_guard: publication.ArtifactSource,
    receipt_guard: publication.ArtifactSource,
    repair_digest: ?publication.Digest = null,
    target_key: []const u8,
    target: [intent.encoded_len]u8,

    pub fn deinit(self: *@This()) void {
        self.arena.deinit();
        self.* = undefined;
    }

    pub fn init(a: Allocator, txn: anytype, command: publication.Command, catalogs: @import("artifact_inventory.zig").Catalogs) !Prepared {
        try command.validate(a);
        if (command.mode != .request_extraction) return error.InvalidBatchRequest;
        if (!std.meta.eql(command.catalog_digest, catalogs.digest())) return error.ArtifactCatalogDrift;
        var arena = std.heap.ArenaAllocator.init(a);
        errdefer arena.deinit();
        const owned = arena.allocator();
        const config = try @import("artifact_chunk_staging.zig").extractionConfig(owned, command, catalogs);
        const document = command.sources[0].document_key;
        const root = try keys.artifactNamedPrefixAlloc(owned, document, "asset", config.name);
        const head = try extraction.headKeyAlloc(owned, document, config.name);
        const receipt = try intent.receiptKeyAlloc(owned, document, config.name);
        const adopting = command.adoptsRepair();
        var guard = command.artifact_sources[0];
        if (adopting) {
            if (!std.mem.eql(u8, try records.repairKeyAlloc(owned, document, config.name), guard.key))
                return error.InvalidBatchRequest;
        } else if (!std.mem.eql(u8, receipt, guard.key)) return error.InvalidBatchRequest;
        for (command.mutation_preconditions) |output| {
            if (!std.mem.eql(u8, root, output.key) and !std.mem.eql(u8, head, output.key)) return error.InvalidBatchRequest;
        }
        try publication.validateArtifactSources(a, txn, command.namespace, command.sources, command.mutation_preconditions);
        const manifest = try optional(txn, root);
        const root_guard = publication.ArtifactSource{
            .key = root,
            .source_index = 0,
            .content_digest = if (manifest) |raw| try publication.guardDigest(root, raw) else null,
            .input_position = try publication.artifactRevision(txn, command.namespace, root),
        };
        const generation = if (manifest) |raw| (try @import("enrichment/document_extraction_completion.zig").snapshot(a, raw)).generation else 0;
        const next = std.math.add(u64, generation, 1) catch return error.InvalidBatchRequest;
        const key = try intent.keyAlloc(owned, document, config.name);
        const target = if (command.extraction_model_binding != null) intent.modelTarget(config.producer_json, next) else intent.encodeExtraction(config.producer_json, next, command.extraction_digest_only);
        if (adopting) {
            // Validate the old pair in one snapshot, including each voter's
            // own sequence. A replacement necessarily changes the receipt.
            const current = (try optional(txn, key)) orelse return error.EnrichmentSourceChanged;
            const prior = (try optional(txn, receipt)) orelse return error.EnrichmentSourceChanged;
            if (generation == 0 or !std.mem.eql(u8, current, &target) or intent.orderedDigest(prior) != null or
                intent.incompleteOnly(prior)) return error.EnrichmentSourceChanged;
            const sequence = intent.receiptSequence(prior, current) orelse return error.EnrichmentSourceChanged;
            const record = records.readRepairHeader(a, txn, guard.key) catch |err| if (err == error.NotFound) return error.EnrichmentSourceChanged else return err;
            const revision = (try records.repairRevision(&record)).?;
            if (!std.meta.eql(guard.content_digest.?, revision.digest) or
                !try records.repairPending(&record, generation, sequence)) return error.EnrichmentSourceChanged;
            guard = .{
                .source_index = 0,
                .key = receipt,
                .content_digest = try publication.guardDigest(receipt, prior),
                .input_position = try publication.artifactRevision(txn, command.namespace, receipt),
            };
        } else if (guard.content_digest != null and try activation.repairFenced(txn, try publication.requireCommandAuthority(txn, command))) {
            // A pending correction owns this generation. Enforce at apply as
            // well as submission, including unconditional full replays.
            records.checkPublicationSlot(a, txn, document, config.name, config.producer_json, generation, null, 0) catch |err| switch (err) {
                error.VersionConflict => return error.EnrichmentSourceChanged,
                else => return err,
            };
        }
        return .{
            .arena = arena,
            .command = command,
            .root_guard = root_guard,
            .receipt_guard = guard,
            .repair_digest = if (adopting) command.artifact_sources[0].content_digest else null,
            .target_key = key,
            .target = target,
        };
    }

    // Only the protocol that advances the receipt revision may retain
    // admission history. Even an absent -> pending -> absent cycle now
    // changes the digest of the next request against the same primary.
    pub fn stageAcceptance(self: *const @This(), txn: anytype, term: u64, index: u64) !void {
        const key = self.receipt_guard.key;
        try publication.stageArtifactRevision(txn, self.command.namespace, key, .{ .raft = .{ .term = term, .index = index } });
        if (self.repair_digest == null) try acceptance(key, self.command.publication_digest).stage(txn, index);
    }

    pub fn stage(self: *const @This(), a: Allocator, txn: anytype, index: u64) !void {
        const c = self.command;
        const authority = try publication.requireCommandAuthority(txn, c);
        try publication.validateSources(a, txn, c.namespace, c.sources);
        try publication.validateArtifactSources(a, txn, c.namespace, c.sources, &.{self.root_guard});
        try publication.validateArtifactSources(a, txn, c.namespace, c.sources, c.mutation_preconditions);
        try publication.validateArtifactSources(a, txn, c.namespace, c.sources, &.{self.receipt_guard});
        if (self.repair_digest != null and !try activation.repairFenced(txn, authority)) return error.ArtifactCatalogDrift;
        const source = c.sources[0];
        if (c.extraction_guarded_all or c.extraction_model_binding != null) {
            const marker = try @import("artifact_seed_chunks.zig").extractionKeyAlloc(a, source.document_key, c.producer_name);
            defer a.free(marker);
            if (try @import("artifact_seed_chunks.zig").protectsExtraction(a, try optional(txn, self.root_guard.key), try optional(txn, marker))) return error.EnrichmentSourceChanged;
        }
        const receipt_key = self.receipt_guard.key;
        if (!try @import("artifact_producer_obligations.zig").mark(a, txn, authority, source.document_key, source.input_position)) return error.ArtifactCatalogDrift;
        if (self.repair_digest) |digest| {
            const receipt = try intent.orderedRepairReceipt(&intent.newReceipt(&self.target), digest, index);
            return txn.put(receipt_key, &receipt);
        }
        try txn.put(self.target_key, &self.target);
        if (c.extraction_model_binding) |binding| {
            var buffer: intent.OrderedModelBuffer = undefined;
            const receipt = try intent.newOrderedModelReceipt(&buffer, &self.target, index, c.publication_digest, authority.epoch, c.extraction_model_revision, binding);
            try txn.put(receipt_key, receipt);
        } else {
            const receipt = try intent.newOrderedReceipt(&self.target, index, c.publication_digest, c.mutation_preconditions.len != 0 and !c.extraction_guarded_all, c.extraction_review_mask);
            try txn.put(receipt_key, &receipt);
        }
    }
};

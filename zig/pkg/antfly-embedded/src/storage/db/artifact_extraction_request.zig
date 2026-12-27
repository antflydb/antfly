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
const Token = @import("artifact_producer_context.zig").Token;

fn optional(txn: anytype, key: []const u8) !?[]const u8 {
    return txn.get(key) catch |err| if (err == error.NotFound) null else return err;
}

pub fn capture(a: Allocator, txn: anytype, document: []const u8, producer: []const u8) !Token {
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
    const root = try keys.artifactNamedPrefixAlloc(owned, document, "asset", producer);
    const head = try extraction.headKeyAlloc(owned, document, producer);
    const receipt = try intent.receiptKeyAlloc(owned, document, producer);
    for ([_][]const u8{ root, head }) |key|
        try token.observePrecondition(key, try optional(txn, key), try publication.artifactRevision(txn, authority.namespace, key));
    try token.observe(receipt, try optional(txn, receipt), try publication.artifactRevision(txn, authority.namespace, receipt));
    return token;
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

pub fn observe(a: Allocator, txn: anytype, document: []const u8, producer: []const u8, digest: publication.Digest) !?u64 {
    const key = try intent.receiptKeyAlloc(a, document, producer);
    defer a.free(key);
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
        if (!std.mem.eql(u8, receipt, command.artifact_sources[0].key)) return error.InvalidBatchRequest;
        for (command.mutation_preconditions) |guard| {
            if (!std.mem.eql(u8, root, guard.key) and !std.mem.eql(u8, head, guard.key)) return error.InvalidBatchRequest;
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
        return .{ .arena = arena, .command = command, .root_guard = root_guard, .target_key = key, .target = if (command.extraction_model_binding != null) intent.modelTarget(config.producer_json, next) else intent.encodeExtraction(config.producer_json, next, command.extraction_digest_only) };
    }

    pub fn stage(self: *const @This(), a: Allocator, txn: anytype, index: u64) !void {
        const c = self.command;
        const authority = try publication.requireCommandAuthority(txn, c);
        try publication.validateSources(a, txn, c.namespace, c.sources);
        try publication.validateArtifactSources(a, txn, c.namespace, c.sources, &.{self.root_guard});
        try publication.validateArtifactSources(a, txn, c.namespace, c.sources, c.mutation_preconditions);
        try publication.validateArtifactSources(a, txn, c.namespace, c.sources, c.artifact_sources);
        const source = c.sources[0];
        if (c.extraction_guarded_all or c.extraction_model_binding != null) {
            const marker = try @import("artifact_seed_chunks.zig").extractionKeyAlloc(a, source.document_key, c.producer_name);
            defer a.free(marker);
            if (try @import("artifact_seed_chunks.zig").protectsExtraction(a, try optional(txn, self.root_guard.key), try optional(txn, marker))) return error.EnrichmentSourceChanged;
        }
        const receipt_key = c.artifact_sources[0].key;
        if (!try @import("artifact_producer_obligations.zig").mark(a, txn, authority, source.document_key, source.input_position)) return error.ArtifactCatalogDrift;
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

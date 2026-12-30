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

//! Receiver-owned, ordered adoption of one imported source proof. The command
//! carries only immutable evidence identity; followers recapture their local
//! read sets and never accept donor positions or copied receipt bytes.
const std = @import("std");
const publication = @import("artifact_publication.zig");
const proof_batch = @import("source_proof_batch.zig");
const Digest = publication.Digest;
const Attempt = @import("relational/integrity/handoff_contract.zig").MergeCopyAttempt;
const pages = @import("merge_page_contract.zig");
const merge = @import("merge_state.zig");
const Namespace = @import("doc_identity_namespace.zig").Namespace;
const ByteRange = @import("../byte_range.zig").ByteRange;
const cursor_key = "\x00\x00__metadata__:merge_source_proof_cursor";
const coverage_key = "\x00\x00__metadata__:merge_source_proof_coverage";
const receipt_prefix = "\x00\x00__metadata__:merge_source_proof_adoption:";

pub const Command = struct {
    transition_id: u64,
    attempt: Attempt,
    source_pin: Digest,
    proof_digest: Digest,
    record_digest: Digest,
    graph_rebinding: bool = false,

    pub fn nativeJsonSkipField(self: Command, comptime field: []const u8) bool {
        return (comptime std.mem.eql(u8, field, "graph_rebinding")) and !self.graph_rebinding;
    }

    pub fn jsonStringify(self: Command, stream: anytype) !void {
        try @import("relational/integrity/json.zig").write(self, stream);
    }

    pub fn validate(self: Command) !void {
        if (self.transition_id == 0 or self.attempt.donor_term == 0 or self.attempt.sequence == 0 or
            std.mem.allEqual(u8, &self.source_pin, 0) or
            std.mem.allEqual(u8, &self.proof_digest, 0) or
            std.mem.allEqual(u8, &self.record_digest, 0)) return error.InvalidBatchRequest;
    }
};

/// A receiver can advance past a witness only after the matching adoption
/// receipt is durable. A new page, copy attempt, source cut, or local catalog
/// invalidates the cursor and starts discovery at the beginning of that cut.
pub const Frontier = struct {
    identity: Digest,
    after: ?Digest,
    next: ?Command,

    fn cursorIdentity(progress: pages.Progress, authority: publication.Authority) Digest {
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly-merge-proof-cursor-v2");
        hash.update(&coverageIdentity(progress));
        var epoch: [8]u8 = undefined;
        std.mem.writeInt(u64, &epoch, authority.epoch, .big);
        hash.update(&epoch);
        hash.update(&authority.namespace);
        hash.update(&authority.catalog_digest);
        var result: Digest = undefined;
        hash.final(&result);
        return result;
    }

    fn readAfter(txn: anytype, identity: Digest) !?Digest {
        const raw = txn.get(cursor_key) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        if (raw.len != 64) return error.ArtifactCatalogCorrupt;
        return if (std.mem.eql(u8, raw[0..32], &identity)) raw[32..64].* else null;
    }

    pub fn read(txn: anytype, progress: pages.Progress, authority: publication.Authority) !Frontier {
        var result: Frontier = .{ .identity = cursorIdentity(progress, authority), .after = null, .next = null };
        result.after = try readAfter(txn, result.identity);
        const key = witnessKey(progress, result.after orelse @splat(0));
        const prefix = key[0 .. key.len - 32];
        var cursor = try txn.openPhysicalKeyCursorAdapter();
        defer cursor.close();
        var entry = try cursor.seekAtOrAfter(if (result.after != null) &key else prefix);
        if (entry) |row| if (result.after != null and std.mem.eql(u8, row.key, &key)) {
            entry = try cursor.next();
        };
        const row = entry orelse return result;
        if (!std.mem.startsWith(u8, row.key, prefix)) return result;
        if (row.key.len != key.len) return error.ArtifactCatalogCorrupt;
        const proof_digest = row.key[prefix.len..][0..32].*;
        const record_digest = try txn.get(&witnessKey(progress, proof_digest));
        if (record_digest.len != 32) return error.ArtifactCatalogCorrupt;
        result.next = .{
            .transition_id = progress.transition_id,
            .attempt = progress.attempt,
            .source_pin = progress.source.pin_digest,
            .proof_digest = proof_digest,
            .record_digest = record_digest[0..32].*,
        };
        try result.next.?.validate();
        return result;
    }

    /// Caller rechecks the current page under the apply lock. Recheck the
    /// cursor and authority here so concurrent attempts cannot skip a witness.
    pub fn advance(self: Frontier, txn: anytype, progress: pages.Progress, command: Command, authority: publication.Authority) !void {
        var witness = command;
        witness.graph_rebinding = false;
        if (!std.meta.eql(self.next, @as(?Command, witness))) return;
        if (!std.meta.eql(try publication.authority(txn), @as(?publication.Authority, authority)) or
            !std.meta.eql(try readAfter(txn, self.identity), self.after) or
            try Receipt.read(txn, command, authority) == null) return;
        const raw = self.identity ++ command.proof_digest;
        try txn.put(cursor_key, &raw);
        if ((try Frontier.read(txn, progress, authority)).next == null)
            try txn.put(coverage_key, &coverageIdentity(progress));
    }
};

fn witnessKey(progress: pages.Progress, proof: Digest) @TypeOf(proof_batch.witnessKey(@splat(0), @splat(0), @splat(0))) {
    var donor: publication.Namespace = undefined;
    @import("doc_identity.zig").encodeNamespace(&donor, progress.source.namespace);
    return proof_batch.witnessKey(donor, progress.source.pin_digest, proof);
}

fn coverageIdentity(progress: pages.Progress) Digest {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly-merge-proof-coverage-v1");
    var numbers: [40]u8 = undefined;
    std.mem.writeInt(u64, numbers[0..8], progress.transition_id, .big);
    std.mem.writeInt(u64, numbers[8..16], progress.attempt.donor_term, .big);
    std.mem.writeInt(u64, numbers[16..24], progress.attempt.sequence, .big);
    std.mem.writeInt(u64, numbers[24..32], progress.sequence, .big);
    std.mem.writeInt(u64, numbers[32..40], progress.tail_sequence, .big);
    hash.update(&numbers);
    hash.update(&@import("online_source_contract.zig").namespaceBytes(progress.receiver_namespace));
    hash.update(&progress.last_digest);
    hash.update(&progress.source.pin_digest);
    var result: Digest = undefined;
    hash.final(&result);
    return result;
}

/// The coverage record survives a later catalog change. It certifies the
/// past adoption of every witness at this exact page, which is immutable
/// once the donor's final tail has applied. Catalog checks still govern
/// whether an individual adopted artifact can serve a live query.
pub fn completion(txn: anytype, progress: pages.Progress, final_cut: Digest) !?Digest {
    const identity = coverageIdentity(progress);
    const raw = txn.get(coverage_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    const covered = if (raw) |value| blk: {
        if (value.len != identity.len) return error.ArtifactCatalogCorrupt;
        break :blk std.mem.eql(u8, value, &identity);
    } else false;
    if (!covered) {
        const lower = witnessKey(progress, @splat(0));
        if (try txn.hasPrefix(lower[0 .. lower.len - 32])) return null;
    }
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly-merge-proof-completion-v1");
    hash.update(&identity);
    hash.update(&final_cut);
    var result: Digest = undefined;
    hash.final(&result);
    return result;
}

pub fn validateCompletion(txn: anytype, progress: pages.Progress, finish: pages.Tail.Finish) !void {
    const claimed = finish.adoption_end orelse return error.OnlineMergeProvenanceAdoptionRequired;
    const actual = (try completion(txn, progress, finish.cut_digest)) orelse return error.OnlineMergeProvenanceAdoptionRequired;
    if (!std.mem.eql(u8, &actual, &claimed)) return error.OnlineMergeProvenanceAdoptionRequired;
}

/// An ordered watermark also advances for stale commands. Only successful
/// native adoption writes this receipt alongside the receiver proof.
pub const Receipt = struct {
    proof_digest: Digest,
    term: u64,
    index: u64,

    const encoded_len = 80;

    fn key(command: Command, authority: publication.Authority) [receipt_prefix.len + 112]u8 {
        var identity: [24]u8 = undefined;
        std.mem.writeInt(u64, identity[0..8], command.transition_id, .big);
        std.mem.writeInt(u64, identity[8..16], command.attempt.donor_term, .big);
        std.mem.writeInt(u64, identity[16..24], command.attempt.sequence, .big);
        var epoch: [8]u8 = undefined;
        std.mem.writeInt(u64, &epoch, authority.epoch, .big);
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update(&epoch);
        hash.update(&command.proof_digest);
        hash.update(&command.record_digest);
        hash.update(&authority.catalog_digest);
        var digest: Digest = undefined;
        hash.final(&digest);
        return receipt_prefix.* ++ authority.namespace ++ identity ++ command.source_pin ++ digest;
    }

    pub fn read(txn: anytype, command: Command, authority: publication.Authority) !?Receipt {
        const raw = txn.get(&key(command, authority)) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        if (raw.len != encoded_len) return error.ArtifactCatalogCorrupt;
        var checksum: Digest = undefined;
        std.crypto.hash.Blake3.hash(raw[0..48], &checksum, .{});
        if (!std.mem.eql(u8, raw[48..80], &checksum)) return error.ArtifactCatalogCorrupt;
        const receipt: Receipt = .{
            .proof_digest = raw[0..32].*,
            .term = std.mem.readInt(u64, raw[32..40], .big),
            .index = std.mem.readInt(u64, raw[40..48], .big),
        };
        if (receipt.term == 0 or receipt.index == 0 or
            std.mem.allEqual(u8, &receipt.proof_digest, 0)) return error.ArtifactCatalogCorrupt;
        return receipt;
    }

    pub fn stage(self: Receipt, txn: anytype, command: Command, authority: publication.Authority) !void {
        var raw: [encoded_len]u8 = @splat(0);
        raw[0..32].* = self.proof_digest;
        std.mem.writeInt(u64, raw[32..40], self.term, .big);
        std.mem.writeInt(u64, raw[40..48], self.index, .big);
        std.crypto.hash.Blake3.hash(raw[0..48], raw[48..80], .{});
        try txn.put(&key(command, authority), &raw);
    }
};

/// The copied proof is not authority on its own. Both preflight and ordered
/// apply read this receiver-owned fence; a replaced attempt becomes a durable
/// no-op rather than adopting evidence from an obsolete source cut.
pub const Fence = struct {
    progress: std.json.Parsed(pages.Progress),
    state: merge.State,
    progress_raw: []u8,
    state_raw: []u8,

    pub fn deinit(self: *Fence, alloc: std.mem.Allocator) void {
        self.progress.deinit();
        self.state.deinit(alloc);
        alloc.free(self.progress_raw);
        alloc.free(self.state_raw);
        self.* = undefined;
    }

    /// Exact serialized compare is cheaper than rebuilding both large parsed
    /// controls under the global writer lock and catches even a same-attempt
    /// cursor, catalog or source-cut replacement.
    pub fn matchesStored(self: *const Fence, txn: anytype) !bool {
        const current_state = txn.get(merge.key) catch |err| {
            if (err == error.NotFound) return false;
            return err;
        };
        if (!std.mem.eql(u8, current_state, self.state_raw)) return false;
        const current_progress = txn.get(pages.key) catch |err| {
            if (err == error.NotFound) return false;
            return err;
        };
        return std.mem.eql(u8, current_progress, self.progress_raw);
    }

    pub fn donorRange(self: *const Fence) !ByteRange {
        const merged = self.state.merged_range orelse return error.InvalidMergeState;
        const base = self.state.receiver_base_range;
        if (base.start.len != 0 and base.end.len != 0 and std.mem.order(u8, base.start, base.end) != .lt)
            return error.InvalidMergeState;
        const extends_left = !std.mem.eql(u8, merged.start, base.start);
        const extends_right = !std.mem.eql(u8, merged.end, base.end);
        if (extends_left == extends_right) return error.InvalidMergeState;
        if (extends_left) {
            if (base.start.len == 0 or
                (merged.start.len != 0 and std.mem.order(u8, merged.start, base.start) != .lt))
                return error.InvalidMergeState;
            return .{ .start = merged.start, .end = base.start };
        }
        if (base.end.len == 0 or
            (merged.end.len != 0 and std.mem.order(u8, base.end, merged.end) != .lt))
            return error.InvalidMergeState;
        return .{ .start = base.end, .end = merged.end };
    }
};

pub fn loadFence(alloc: std.mem.Allocator, txn: anytype, receiver: Namespace, transition_id: u64, attempt: Attempt, source_pin: Digest) !?Fence {
    return loadReceiverFence(alloc, txn, .{
        .receiver = receiver,
        .transition_id = transition_id,
        .attempt = attempt,
        .source_pin = source_pin,
    });
}

const ExpectedCopy = struct {
    receiver: Namespace,
    transition_id: u64,
    attempt: Attempt,
    source_pin: Digest,
};

/// Receiver replay sees imported rows before their guarded artifacts and
/// witnesses. Only the active copy can supply their proofs. No ownership or
/// completion credit is conferred by observing this fence.
pub fn pendingProducerFence(alloc: std.mem.Allocator, txn: anytype) !?Fence {
    return loadReceiverFence(alloc, txn, null);
}

fn loadReceiverFence(alloc: std.mem.Allocator, txn: anytype, expected: ?ExpectedCopy) !?Fence {
    const state_raw = txn.get(merge.key) catch |err| {
        if (err == error.NotFound) return null;
        return err;
    };
    var state = try merge.decodeAlloc(alloc, state_raw);
    var state_owned = true;
    defer if (state_owned) state.deinit(alloc);
    if (state.phase != .accepting or state.bootstrap_complete) return null;
    const progress_raw = txn.get(pages.key) catch |err| {
        if (err == error.NotFound) return null;
        return err;
    };
    var progress = try pages.decode(alloc, progress_raw);
    var progress_owned = true;
    defer if (progress_owned) progress.deinit();
    const source = progress.value.source;
    if (expected) |copy| {
        if (!progress.value.receiver_namespace.eql(copy.receiver) or
            !std.mem.eql(u8, &source.pin_digest, &copy.source_pin) or
            progress.value.transition_id != copy.transition_id or
            progress.value.attempt.order(copy.attempt) != .eq) return null;
    } else if (!progress.value.provenance_pending) return null;
    if (!source.provenance_required or
        !merge.copyAllowed(state, .{
            .transition_id = progress.value.transition_id,
            .donor_group_id = progress.value.donor_group_id,
            .receiver_group_id = progress.value.receiver_group_id,
            .identity_namespace = progress.value.receiver_namespace,
            .copy_attempt = progress.value.attempt,
        })) return null;
    const state_copy = try alloc.dupe(u8, state_raw);
    errdefer alloc.free(state_copy);
    const progress_copy = try alloc.dupe(u8, progress_raw);
    errdefer alloc.free(progress_copy);
    const fence: Fence = .{ .progress = progress, .state = state, .progress_raw = progress_copy, .state_raw = state_copy };
    _ = try fence.donorRange();
    state_owned = false;
    progress_owned = false;
    return fence;
}

pub fn prepare(alloc: std.mem.Allocator, txn: anytype, current: *const Fence, command: Command) !?proof_batch.PreparedAdoption {
    var mapping = try proof_batch.ReceiverProducerPlan.initForMerge(alloc, txn, current.progress.value);
    defer mapping.deinit();
    var receiver_namespace: publication.Namespace = undefined;
    var donor_namespace: publication.Namespace = undefined;
    const identity = @import("doc_identity.zig");
    identity.encodeNamespace(&receiver_namespace, current.progress.value.receiver_namespace);
    identity.encodeNamespace(&donor_namespace, current.progress.value.source.namespace);
    var candidate = (try proof_batch.prepareAdoption(alloc, txn, receiver_namespace, try current.donorRange(), command.source_pin, donor_namespace, command.proof_digest, &mapping)) orelse return null;
    errdefer candidate.deinit(alloc);
    if (candidate.candidate.donor.producer_kind == .graph and !try graphEnrollmentCurrent(alloc, txn, current.progress.value))
        return error.ArtifactAdoptionUnsupported;
    const proof = candidate.adopted.proof;
    if (proof.producer_kind == .index and mapping.receiver_binding.effect_protocol >= 17) {
        const catalogs = try @import("artifact_inventory.zig").catalogs(txn);
        if (catalogs.enrichments.len != 0) {
            const configs = try @import("catalog/index_manager.zig").deserializeCatalog(alloc, catalogs.indexes);
            defer @import("types.zig").freeIndexConfigs(alloc, configs);
            candidate.coverage = try @import("guarded_vector_merge.zig").adoptionCoverage(alloc, candidate.candidate.arena.allocator(), configs, catalogs.enrichments, proof);
        }
    }
    return candidate;
}

/// A copied output proof can be adopted only while the same receiver owns
/// the active DAG domains certified for this copy attempt.
pub fn graphEnrollmentCurrent(alloc: std.mem.Allocator, txn: anytype, progress: pages.Progress) !bool {
    if (progress.source.dag_enrollment == null)
        return !try @import("artifact_inventory.zig").requiresDagCohort(alloc, txn);
    progress.source.requireDagReceiver(alloc, txn, progress.transition_id, progress.receiver_namespace, .materialized) catch |err| switch (err) {
        error.OnlineSourceScopeChanged => return false,
        else => return err,
    };
    return true;
}

/// A proof-adoption log entry is its own bounded control. Mixing it with row,
/// page, publication, or catalog mutations would make stale-evidence rejection
/// ambiguous and could give a response credit to unrelated effects.
pub fn validateRequest(req: anytype) !void {
    const command = req.merge_proof_adoption orelse return;
    try command.validate();
    const empty: @TypeOf(req) = .{};
    inline for (@typeInfo(@TypeOf(req)).@"struct".field_names, @typeInfo(@TypeOf(req)).@"struct".field_types) |reflected_name, field_type| {
        if (comptime std.mem.eql(u8, reflected_name, "document_version_scheme")) continue;
        if (comptime !std.mem.eql(u8, reflected_name, "merge_proof_adoption") and !std.mem.eql(u8, reflected_name, "sync_level")) {
            if (comptime @typeInfo(field_type) == .pointer and @typeInfo(field_type).pointer.size == .slice) {
                if (@field(req, reflected_name).len != 0) return error.InvalidBatchRequest;
            } else if (!@import("../control_field_defaults.zig").isolatedFieldMatchesDefault(reflected_name, @field(req, reflected_name), @field(empty, reflected_name))) return error.InvalidBatchRequest;
        }
    }
}

test "ordered artifact inventory merge proof adoption has bounded isolated identity" {
    const Request = struct {
        merge_proof_adoption: ?Command = null,
        sync_level: enum { write, full_index } = .write,
        writes: []const []const u8 = &.{},
        merge_page: ?u64 = null,
        artifact_publication: ?u64 = null,
    };
    const command: Command = .{ .transition_id = 1, .attempt = .{ .donor_term = 2, .sequence = 3 }, .source_pin = @splat(4), .proof_digest = @splat(5), .record_digest = @splat(6) };
    try validateRequest(Request{ .merge_proof_adoption = command });
    try std.testing.expectError(error.InvalidBatchRequest, validateRequest(Request{ .merge_proof_adoption = command, .writes = &.{"doc"} }));
    try std.testing.expectError(error.InvalidBatchRequest, validateRequest(Request{ .merge_proof_adoption = command, .merge_page = 1 }));
    var invalid = command;
    invalid.record_digest = @splat(0);
    try std.testing.expectError(error.InvalidBatchRequest, invalid.validate());
}

test "ordered artifact inventory adoption fence compares both exact receiver controls" {
    const Txn = struct {
        state: []const u8 = "state",
        progress: []const u8 = "page",
        fn get(self: *@This(), key: []const u8) ![]const u8 {
            if (std.mem.eql(u8, key, merge.key)) return self.state;
            if (std.mem.eql(u8, key, pages.key)) return self.progress;
            return error.NotFound;
        }
    };
    var fence: Fence = .{ .state = .{ .donor_group_id = 2, .receiver_group_id = 3, .phase = .accepting, .receiver_base_range = .{ .start = "m", .end = "z" }, .merged_range = .{ .start = "a", .end = "z" } }, .progress = undefined, .state_raw = @constCast("state"), .progress_raw = @constCast("page") };
    var txn: Txn = .{};
    try std.testing.expect(try fence.matchesStored(&txn));
    try std.testing.expectEqualStrings("m", (try fence.donorRange()).end);
    fence.state.merged_range = .{ .start = "a", .end = "zz" };
    try std.testing.expectError(error.InvalidMergeState, fence.donorRange());
    fence.state.merged_range = .{ .start = "m", .end = "z" };
    try std.testing.expectError(error.InvalidMergeState, fence.donorRange());
    fence.state.merged_range = .{ .start = "n", .end = "z" };
    try std.testing.expectError(error.InvalidMergeState, fence.donorRange());
    fence.state.merged_range = .{ .start = "m", .end = "y" };
    try std.testing.expectError(error.InvalidMergeState, fence.donorRange());
    fence.state.merged_range = .{ .start = "m", .end = "" };
    try std.testing.expectEqualStrings("z", (try fence.donorRange()).start);
    fence.state.receiver_base_range = .{ .start = "", .end = "z" };
    fence.state.merged_range = .{ .start = "a", .end = "z" };
    try std.testing.expectError(error.InvalidMergeState, fence.donorRange());
    txn.progress = "later-page";
    try std.testing.expect(!try fence.matchesStored(&txn));
    txn.progress = "page";
    txn.state = "later-state";
    try std.testing.expect(!try fence.matchesStored(&txn));
}

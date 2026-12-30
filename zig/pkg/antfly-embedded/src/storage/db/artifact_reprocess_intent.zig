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

//! A document-owned target generation, staged with the source mutation.
//! Deferred replay reads this instead of depending on a transient force flag.
//! One bounded record per producer remains after fulfillment; source deletion
//! retires it with the document range. Assets scope targets to configuration;
//! embeddings retain a monotonic epoch across configuration changes.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const keys = @import("../internal_keys.zig");
const kind = keys.asset_reprocess_intent_kind;
pub const encoded_len = 76;
const receipt_len = 53;
const retry_code_capacity = 96;
const diagnostic_receipt_len = receipt_len + 1 + retry_code_capacity;

const ordered_len = diagnostic_receipt_len + 32;

// Ordered model receipts seal the accepting epoch, the catalog revision
// (ARR6) and the command digest. Backoff moves this suffix as a unit.
// Legacy commands must still materialize exactly the ARR5 bytes on replay.
const legacy_suffix_len = @sizeOf(u64) + 32;
const model_suffix_len = legacy_suffix_len + @sizeOf(u64);
pub const OrderedModelBuffer = [diagnostic_receipt_len + model_suffix_len]u8;

fn modelSuffix(raw: []const u8) ?[]const u8 {
    if (!hasModel(raw)) return null;
    const size: usize = if (std.mem.eql(u8, raw[0..4], "ARR6")) model_suffix_len else if (std.mem.eql(u8, raw[0..4], "ARR5")) legacy_suffix_len else return null;
    if (raw.len != diagnostic_receipt_len + size and raw.len != model_retry_len + size) return null;
    return raw[raw.len - size ..];
}

fn modelAuthority(raw: []const u8) ?u64 {
    const suffix = modelSuffix(raw) orelse return null;
    return std.mem.readInt(u64, suffix[0..8], .little);
}

/// Ordered repair receipts bind the immutable repair revision. This lets
/// an upgrade adopt a pending edit without rewriting its accumulated pages
/// or relying on the local sequence in its original record.
pub fn orderedRepairDigest(raw: []const u8) ?[32]u8 {
    if (raw.len != ordered_len or !std.mem.eql(u8, raw[0..4], "ARR7") or raw[receipt_len] & selection_bits != 0) return null;
    return raw[diagnostic_receipt_len..][0..32].*;
}

pub fn orderedDigest(raw: []const u8) ?[32]u8 {
    if (orderedRepairDigest(raw)) |digest| return digest;
    if (modelSuffix(raw) != null or (raw.len == ordered_len and std.mem.eql(u8, raw[0..4], "ARR3") and !hasModel(raw)))
        return raw[raw.len - 32 ..][0..32].*;
    return null;
}

pub fn newOrderedReceipt(target: *const [encoded_len]u8, index: u64, digest: [32]u8, guarded: bool, review_mask: ?u8) ![ordered_len]u8 {
    var result: [ordered_len]u8 = @splat(0);
    @memcpy(result[0..4], "ARR3");
    @memcpy(result[4..36], target[44..76]);
    if (guarded) result[receipt_len] = incomplete_bit;
    if (requiresDigestReceipt(target)) {
        if (!guarded or review_mask != null) return error.InvalidArtifactPayload;
        result[receipt_len] |= digest_bit;
    }
    if (review_mask) |mask| {
        result[receipt_len] |= incomplete_bit | quality_bit;
        result[diagnostic_receipt_len - 1] = mask;
    }
    @memcpy(result[diagnostic_receipt_len..], &digest);
    try stampReceipt(&result, index);
    return result;
}

pub fn newOrderedModelReceipt(buffer: *OrderedModelBuffer, target: *const [encoded_len]u8, index: u64, digest: [32]u8, epoch: u64, revision: u64, binding: Binding) ![]const u8 {
    if (epoch == 0 or !requiresBinding(target)) return error.InvalidArtifactPayload;
    const size: usize = if (revision == 0) legacy_suffix_len else model_suffix_len;
    const result = buffer[0 .. diagnostic_receipt_len + size];
    @memset(result, 0);
    @memcpy(result[0..4], if (revision == 0) "ARR5" else "ARR6");
    @memcpy(result[4..36], target[44..76]);
    const suffix = result[diagnostic_receipt_len..];
    std.mem.writeInt(u64, suffix[0..8], epoch, .little);
    if (revision != 0) std.mem.writeInt(u64, suffix[8..16], revision, .little);
    @memcpy(suffix[size - 32 ..], &digest);
    bindModel(result, binding);
    try stampReceipt(result, index);
    return result;
}

fn isReceipt(raw: []const u8) bool {
    return orderedDigest(raw) != null or (raw.len == receipt_len and std.mem.eql(u8, raw[0..4], "ARR1")) or
        (raw.len == diagnostic_receipt_len and std.mem.eql(u8, raw[0..4], "ARR2")) or
        (raw.len == model_retry_len and std.mem.eql(u8, raw[0..4], "ARR4") and hasModel(raw));
}

/// Grouped-source outboxes share the receipt kind byte. Their two binary
/// digests can even end in a component terminator. Only in that ambiguous
/// case do we need the value envelope to establish ownership.
pub fn isDocumentReceipt(key: []const u8, value: []const u8) bool {
    return keys.isAssetReprocessReceiptKey(key) and
        (!@import("group_source_transfer.zig").isKey(key) or isReceipt(value));
}

pub const RetryReason = enum(u8) { provider_capacity = 1, provider_retry_after = 2, transient = 3 };
pub const RetryStage = enum(u8) { source_fetch = 1, pdf_prepare, pdf_inspect, pdf_render, ocr, publication, enrichment };
pub const RetryErrorCode = @import("types.zig").InlineStatusText(retry_code_capacity);
pub const RetryObservation = struct {
    retry_at_ms: u64,
    reason: RetryReason,
    stage: ?RetryStage = null,
    error_code: ?RetryErrorCode = null,
};

/// The companion preserves the existing ARP1 reader during a rolling upgrade.
/// It describes a replay sequence in the accepting store's journal.
pub fn receiptKeyAlloc(alloc: std.mem.Allocator, document: []const u8, producer: []const u8) ![]u8 {
    return keyForKindAlloc(alloc, document, producer, keys.asset_reprocess_receipt_kind);
}

/// The prepared seed packet predates the ordered acceptance. Bind its
/// target to this exact edit and commit, independently of the local journal.
pub fn orderedRepairReceipt(raw: []const u8, revision: [32]u8, index: u64) ![ordered_len]u8 {
    if (!isSeedReceipt(raw)) return error.InvalidArtifactPayload;
    var result: [ordered_len]u8 = @splat(0);
    @memcpy(result[0..4], "ARR7");
    @memcpy(result[4..36], raw[4..36]);
    @memcpy(result[diagnostic_receipt_len..], &revision);
    try stampReceipt(&result, index);
    return result;
}

pub fn isSeedReceipt(raw: []const u8) bool {
    return raw.len == receipt_len and std.mem.eql(u8, raw[0..4], "ARR1");
}

pub fn newReceipt(intent: *const [encoded_len]u8) [receipt_len]u8 {
    return "ARR1".* ++ intent[44..76].* ++ @as([17]u8, @splat(0));
}

// ARR2 reserves the high bit of the optional stage. Older readers still
// honor the publication fence, retry reason and deadline, and safely do
// a full reprocess when they don't recognize the selection.
const incomplete_bit: u8 = 0x80;
const quality_bit: u8 = 0x40;
// A page digest repair is accepted only after the same reader floor as
// content-aware OCR. It cannot fall through to a full extraction.
const digest_bit: u8 = 0x20;
const model_bit: u8 = 0x10;
const selection_bits: u8 = incomplete_bit | quality_bit | digest_bit | model_bit;

// ARM1 starts with a compact binding in the unused diagnostic space.
// On backoff ARR4 (local) and ARR5/6 (ordered) move the same sealed binding
// behind the full error code. Older compact receipts remain readable.
const Binding = @import("types.zig").ModelRotation.Binding;

/// One durable selection per extraction. All scopes bind the destination
/// policy. Only previous_model needs the source role and outgoing digest.
/// Keep the original role encoding for those receipts. For the other scopes
/// use the disjoint high tags and reserve one byte for the review mask.
pub const ModelSelection = struct {
    const Rotation = @import("types.zig").ModelRotation;
    const Selection = @import("types.zig").ArtifactReprocessSelection;
    const Kind = enum(u8) { previous_model = 0, all = 0x80, incomplete = 0x81, needs_review = 0x82 };

    kind: Kind,
    binding: Binding,
    authority_epoch: ?u64 = null,
    catalog_revision: u64 = 0,
    review_mask: u8 = 0,

    pub fn init(binding: Binding, selection: Selection, mask: u8) !ModelSelection {
        if (binding[0] > Rotation.invocation) return error.InvalidArgument;
        return .{
            .binding = binding,
            .kind = switch (selection) {
                .previous_model => if (binding[0] <= Rotation.detector) .previous_model else return error.InvalidArgument,
                .all => .all,
                .incomplete => .incomplete,
                .needs_review => .needs_review,
                else => return error.InvalidArgument,
            },
            .review_mask = if (selection == .needs_review) mask else 0,
        };
    }

    pub fn stillApplies(self: *const ModelSelection, alloc: std.mem.Allocator, producer: []const u8, execution: []const u8, observed: u64) !bool {
        const policy = try @import("enrichment/execution_policy.zig").parseExecutionPolicyJson(alloc, execution);
        return self.deployment(producer, &policy, observed) != .superseded;
    }

    pub fn deployment(self: *const ModelSelection, producer: []const u8, policy: anytype, observed: u64) Rotation.Deployment {
        const state = Rotation.deploymentAt(&self.binding, producer, policy, self.catalog_revision, observed);
        // A local request observed its policy at admission. An older
        // generation now means this producer was removed and recreated.
        // Only an ordered replica can be awaiting policy projection.
        if (state == .pending and self.authority_epoch == null) return .superseded;
        return state;
    }

    pub fn encode(self: *const ModelSelection) Binding {
        if (self.kind == .previous_model) return self.binding;
        var raw: Binding = @splat(0);
        raw[0] = @backingInt(self.kind);
        raw[1] = self.review_mask;
        @memcpy(raw[33..], self.binding[33..]);
        return raw;
    }

    pub fn decode(raw: *const Binding) ?ModelSelection {
        if (Rotation.generation(raw) > std.math.maxInt(i64)) return null;
        if (raw[0] <= Rotation.detector) return .{ .kind = .previous_model, .binding = raw.* };
        const decoded_kind = std.enums.fromInt(Kind, raw[0]) orelse return null;
        if ((decoded_kind != .needs_review and raw[1] != 0) or !std.mem.allEqual(u8, raw[2..33], 0)) return null;
        var binding: Binding = @splat(0);
        @memcpy(binding[33..], raw[33..]);
        return .{ .kind = decoded_kind, .binding = binding, .review_mask = raw[1] };
    }
};

const sealed_binding_len = @sizeOf(Binding) + 16;
const model_retry_len = diagnostic_receipt_len + sealed_binding_len;

fn bindingStart(raw: []const u8) usize {
    return if (raw.len >= model_retry_len) diagnostic_receipt_len else diagnostic_receipt_len - sealed_binding_len;
}

fn requiresBinding(raw: []const u8) bool {
    return raw.len == encoded_len and std.mem.eql(u8, raw[0..4], "ARM1");
}

pub fn modelTarget(config: []const u8, target: u64) [encoded_len]u8 {
    var raw = encode(config, target);
    @memcpy(raw[0..4], "ARM1");
    std.crypto.hash.Blake3.hash(raw[0..44], raw[44..76], .{});
    return raw;
}

fn bindingChecksum(raw: []const u8) [16]u8 {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update(raw[4..36]);
    hash.update(raw[bindingStart(raw)..][0..@sizeOf(Binding)]);
    if (modelSuffix(raw)) |suffix| hash.update(suffix);
    var digest: [32]u8 = undefined;
    hash.final(&digest);
    return digest[0..16].*;
}

fn bindModel(receipt: []u8, binding: Binding) void {
    receipt[receipt_len] = model_bit;
    const start = bindingStart(receipt);
    @memcpy(receipt[start..][0..@sizeOf(Binding)], &binding);
    @memcpy(receipt[start + @sizeOf(Binding) ..][0..16], &bindingChecksum(receipt));
}

pub fn modelReceipt(target: *const [encoded_len]u8, binding: Binding) [diagnostic_receipt_len]u8 {
    var result = incompleteReceipt(target);
    bindModel(&result, binding);
    return result;
}

fn hasModel(raw: []const u8) bool {
    return raw.len >= diagnostic_receipt_len and raw[receipt_len] & model_bit != 0;
}

pub fn modelSelection(raw: []const u8) ?ModelSelection {
    if (!isReceipt(raw) or !hasModel(raw) or raw[receipt_len] & selection_bits != model_bit) return null;
    const start = bindingStart(raw);
    if (!std.mem.eql(u8, raw[start + @sizeOf(Binding) ..][0..16], &bindingChecksum(raw))) return null;
    var selected = ModelSelection.decode(raw[start..][0..@sizeOf(Binding)]) orelse return null;
    selected.authority_epoch = modelAuthority(raw);
    if (modelSuffix(raw)) |suffix| {
        if (suffix.len == model_suffix_len) {
            selected.catalog_revision = std.mem.readInt(u64, suffix[8..16], .little);
            if (selected.catalog_revision == 0) return null;
        }
    }
    if (selected.authority_epoch == 0) return null;
    return selected;
}

pub fn stillApplies(alloc: std.mem.Allocator, receipt: []const u8, producer: []const u8, execution: []const u8, observed: u64) !bool {
    const selected = modelSelection(receipt) orelse return !hasModel(receipt);
    return selected.stillApplies(alloc, producer, execution, observed);
}

pub fn digestReceipt(intent: *const [encoded_len]u8) [diagnostic_receipt_len]u8 {
    var receipt = incompleteReceipt(intent);
    receipt[receipt_len] |= digest_bit;
    return receipt;
}

pub fn digestOnly(raw: []const u8) bool {
    return incompleteOnly(raw) and raw[receipt_len] & digest_bit != 0;
}
// Review receipts reserve the final byte of the fixed diagnostic area.
pub fn reviewMask(raw: []const u8) u8 {
    return if (reviewOnly(raw)) raw[diagnostic_receipt_len - 1] else 0;
}
pub fn reviewReceipt(intent: *const [encoded_len]u8, bits: u8) [diagnostic_receipt_len]u8 {
    var receipt = incompleteReceipt(intent);
    receipt[receipt_len] |= quality_bit;
    receipt[diagnostic_receipt_len - 1] = bits;
    return receipt;
}
pub fn reviewOnly(raw: []const u8) bool {
    return incompleteOnly(raw) and raw[receipt_len] & quality_bit != 0;
}
pub fn incompleteReceipt(intent: *const [encoded_len]u8) [diagnostic_receipt_len]u8 {
    var result: [diagnostic_receipt_len]u8 = @splat(0);
    @memcpy(result[0..receipt_len], &newReceipt(intent));
    @memcpy(result[0..4], "ARR2");
    result[receipt_len] = incomplete_bit;
    return result;
}

pub fn incompleteOnly(raw: []const u8) bool {
    return isReceipt(raw) and raw.len >= diagnostic_receipt_len and raw[receipt_len] & incomplete_bit != 0;
}

pub fn stampReceipt(raw: []u8, sequence: u64) !void {
    if (!isReceipt(raw) or sequence == 0)
        return error.InvalidArtifactPayload;
    std.mem.writeInt(u64, raw[36..44], sequence, .little);
}

pub fn receiptSequence(raw: []const u8, checked_intent: []const u8) ?u64 {
    if (!isReceipt(raw) or checked_intent.len != encoded_len or
        !std.mem.eql(u8, raw[4..36], checked_intent[44..76])) return null;
    if (requiresBinding(checked_intent) != hasModel(raw) or (hasModel(raw) and modelSelection(raw) == null)) return null;
    if (requiresDigestReceipt(checked_intent) != digestOnly(raw) or (digestOnly(raw) and reviewOnly(raw))) return null;
    return stampedSequence(raw);
}

pub fn receiptIdentity(raw: []const u8) ![]const u8 {
    _ = stampedSequence(raw) orelse return error.ArtifactCatalogCorrupt;
    return raw[4..44];
}

pub fn extractionSequence(checked_intent: []const u8, receipt: ?[]const u8) !?u64 {
    if (receipt) |raw| {
        if (receiptSequence(raw, checked_intent)) |seq| return seq;
        if (digestOnly(raw) or hasModel(raw)) return error.InvalidArtifactPayload;
    }
    if (requiresDigestReceipt(checked_intent) or requiresBinding(checked_intent)) return error.InvalidArtifactPayload;
    return null;
}

fn stampedSequence(raw: []const u8) ?u64 {
    if (!isReceipt(raw)) return null;
    const sequence = std.mem.readInt(u64, raw[36..44], .little);
    return if (sequence == 0) null else sequence;
}

pub fn requireSequence(txn: anytype, key: []const u8, sequence: u64) !void {
    return requireState(txn, key, sequence, false);
}

pub fn requireState(txn: anytype, key: []const u8, sequence: u64, rejected: bool) !void {
    const raw = txn.get(key) catch |err| switch (err) {
        error.NotFound => return error.EnrichmentSourceChanged,
        else => return err,
    };
    if (stampedSequence(raw) != sequence or (raw[52] == failure_marker) != rejected) return error.EnrichmentSourceChanged;
}

// A terminal observation occupies the existing bounded diagnostics slot.
// It cannot be confused with a scheduled retry (no deadline, distinct tag)
// or alter the request's immutable target, selection or sequence.
const failure_marker = 0xff;

pub fn terminalError(raw: []const u8) ?RetryErrorCode {
    if (!isReceipt(raw) or raw.len < diagnostic_receipt_len or raw[52] != failure_marker or
        std.mem.readInt(u64, raw[44..52], .little) != 0) return null;
    const end = diagnostic_receipt_len - @as(usize, @intFromBool(reviewOnly(raw)));
    const code = std.mem.sliceTo(raw[receipt_len + 1 .. end], 0);
    if (code.len == 0) return null;
    for (code) |c| if (!std.ascii.isAlphanumeric(c) and c != '_') return null;
    return RetryErrorCode.init(code);
}

pub fn observeRetry(raw: []const u8) ?RetryObservation {
    if (!isReceipt(raw)) return null;
    const reason = std.enums.fromInt(RetryReason, raw[52]) orelse return null;
    const retry_at_ms = std.mem.readInt(u64, raw[44..52], .little);
    if (retry_at_ms == 0) return null;
    var observation: RetryObservation = .{ .reason = reason, .retry_at_ms = retry_at_ms };
    if (raw.len >= diagnostic_receipt_len) {
        observation.stage = std.enums.fromInt(RetryStage, raw[receipt_len] & ~selection_bits);
        const code = std.mem.sliceTo(raw[receipt_len + 1 .. if (hasModel(raw)) bindingStart(raw) else diagnostic_receipt_len - @as(usize, @intFromBool(reviewOnly(raw)))], 0);
        if (code.len != 0 and std.unicode.utf8ValidateSlice(code)) observation.error_code = RetryErrorCode.init(code);
    }
    return observation;
}

pub const RetryBuffer = [model_retry_len + model_suffix_len]u8;

/// Preserve the immutable selection and (when present) the ordered digest.
/// Only a model replay pays for extra space, and only after its first retry.
pub fn retryInto(buffer: *RetryBuffer, raw: []const u8, accepted_sequence: u64, retry: RetryObservation) ?[]const u8 {
    return observationInto(buffer, raw, accepted_sequence, retry.retry_at_ms, @backingInt(retry.reason), retry.stage, retry.error_code);
}

pub fn failedInto(buffer: *RetryBuffer, raw: []const u8, accepted_sequence: u64, code: []const u8) ?[]const u8 {
    if (code.len == 0 or code.len > retry_code_capacity - 2) return null;
    for (code) |c| if (!std.ascii.isAlphanumeric(c) and c != '_') return null;
    // Ordered receipts are owned by replicated publication.
    if (orderedDigest(raw) != null) return null;
    return observationInto(buffer, raw, accepted_sequence, 0, failure_marker, null, RetryErrorCode.init(code));
}

fn observationInto(buffer: *RetryBuffer, raw: []const u8, accepted_sequence: u64, deadline: u64, reason: u8, observed_stage: ?RetryStage, observed_code: ?RetryErrorCode) ?[]const u8 {
    if (stampedSequence(raw) != accepted_sequence or raw[52] == failure_marker) return null;
    const model = hasModel(raw);
    if (model and modelSelection(raw) == null) return null;
    const end: usize = if (model) model_retry_len else diagnostic_receipt_len;
    const suffix: usize = if (modelSuffix(raw)) |saved| saved.len else if (orderedDigest(raw) != null) 32 else 0;
    const revised = buffer[0 .. end + suffix];
    @memset(revised, 0);
    @memcpy(revised[0..receipt_len], raw[0..receipt_len]);
    @memcpy(revised[0..4], if (model) "ARR4" else "ARR2");
    if (suffix != 0) {
        @memcpy(revised[0..4], raw[0..4]);
        @memcpy(revised[end..], raw[raw.len - suffix ..]);
    }
    std.mem.writeInt(u64, revised[44..52], deadline, .little);
    revised[52] = reason;
    if (observed_stage) |stage| revised[receipt_len] = @backingInt(stage);
    if (incompleteOnly(raw) or model) revised[receipt_len] |= raw[receipt_len] & selection_bits;
    if (observed_code) |code| @memcpy(revised[receipt_len + 1 ..][0..code.len], code.slice());
    if (model) @memcpy(revised[diagnostic_receipt_len..end], raw[bindingStart(raw)..][0..sealed_binding_len]);
    if (reviewOnly(raw)) {
        revised[diagnostic_receipt_len - 2] = 0;
        revised[diagnostic_receipt_len - 1] = reviewMask(raw);
    }
    return revised;
}

/// The sequence remains the publication fence across generations, even
/// when a newer source supplanted the selected input before fulfillment.
pub const Publication = struct {
    sequence: u64 = 0,
    superseded: bool = false,
};

/// The caller has validated the receipt against its intent. A later
/// scheduler wake does not establish a change to the primary.
pub fn sourceSuperseded(a: std.mem.Allocator, txn: anytype, doc: []const u8, raw: []const u8, sequence: u64) !bool {
    if (!hasModel(raw)) return false;
    if (modelAuthority(raw)) |epoch| {
        const publication = @import("artifact_publication.zig");
        const authority = try publication.authority(txn) orelse return false;
        if (authority.epoch != epoch) return true;
        const position = try publication.inputRevision(txn, authority.namespace, doc) orelse return false;
        return position == .raft and position.raft.index > sequence;
    }
    const primary = try @import("artifact_producer_readiness.zig").localPrimaryRevision(a, txn, doc);
    return (primary orelse 0) > sequence;
}

/// Borrow both records from a single sorted read. The caller supplies a
/// snapshot or an atomic batch probe and consumes the pair before abort.
pub const Pair = struct { target: []const u8, receipt: ?[]const u8 };

pub fn readPair(a: std.mem.Allocator, txn: anytype, key: []const u8, doc: []const u8, producer: []const u8) !?Pair {
    const companion = try receiptKeyAlloc(a, doc, producer);
    defer a.free(companion);
    // Intent (0x52) precedes receipt (0x55) under the document prefix.
    var values: [2]?[]const u8 = undefined;
    try txn.getManySorted(&.{ key, companion }, &values);
    return .{ .target = values[0] orelse return null, .receipt = values[1] };
}

pub fn isPublished(accepted: u64, target: u64, published: u64, published_generation: u64) bool {
    return published == accepted and published_generation >= target;
}

pub fn keyAlloc(alloc: std.mem.Allocator, document: []const u8, producer: []const u8) ![]u8 {
    return keyForKindAlloc(alloc, document, producer, kind);
}

pub fn embeddingKeyAlloc(alloc: std.mem.Allocator, document: []const u8, producer: []const u8) ![]u8 {
    return keyForKindAlloc(alloc, document, producer, keys.embedding_reprocess_intent_kind);
}

/// Embedding epochs belong to the document/producer, not its configuration.
/// Resetting on a config change aliases distinct A -> B -> A executions.
/// Catalog templates deliberately omit this document-owned execution state.
pub fn requireEmbeddingGeneration(alloc: std.mem.Allocator, txn: anytype, document: []const u8, producer: []const u8, expected: u64) !void {
    const key = try embeddingKeyAlloc(alloc, document, producer);
    defer alloc.free(key);
    const raw = txn.get(key) catch |err| switch (err) {
        error.NotFound => {
            if (expected != 0) return error.EnrichmentSourceChanged;
            return;
        },
        else => return err,
    };
    if (try generation(raw) != expected) return error.EnrichmentSourceChanged;
}

fn keyForKindAlloc(alloc: std.mem.Allocator, document: []const u8, producer: []const u8, record_kind: u8) ![]u8 {
    var result: std.ArrayList(u8) = .empty;
    defer result.deinit(alloc);
    try keys.appendDocumentPrefix(&result, alloc, document);
    try result.append(alloc, record_kind);
    try keys.appendEncodedComponent(&result, alloc, producer);
    return result.toOwnedSlice(alloc);
}

pub fn encode(config: []const u8, target: u64) [encoded_len]u8 {
    return encodeExtraction(config, target, false);
}

// Bind the no-inference requirement into the checksummed intent itself.
// A missing or stale companion must never turn repair into legacy replay.
// An older reader also rejects ARD1 instead of interpreting the selection.
pub fn encodeExtraction(config: []const u8, target: u64, digest_only: bool) [encoded_len]u8 {
    var raw: [encoded_len]u8 = undefined;
    @memcpy(raw[0..4], if (digest_only) "ARD1" else "ARP1");
    std.crypto.hash.Blake3.hash(config, raw[4..36], .{});
    std.mem.writeInt(u64, raw[36..44], target, .little);
    std.crypto.hash.Blake3.hash(raw[0..44], raw[44..76], .{});
    return raw;
}

pub fn pending(raw: []const u8, config: []const u8, completed_generation: u64) !bool {
    return try generationForConfig(raw, config) > completed_generation;
}

/// Read a checked, configuration-independent embedding epoch. Keep the ARP1
/// representation compatible with existing stores; assets still use the
/// config-scoped accessor below.
pub fn generation(raw: []const u8) !u64 {
    if (requiresDigestReceipt(raw) or requiresBinding(raw)) return error.InvalidArtifactPayload;
    return extractionGeneration(raw);
}

fn requiresDigestReceipt(raw: []const u8) bool {
    return raw.len == encoded_len and std.mem.eql(u8, raw[0..4], "ARD1");
}

pub fn extractionGeneration(raw: []const u8) !u64 {
    if (raw.len != encoded_len or !(requiresBinding(raw) or requiresDigestReceipt(raw) or std.mem.eql(u8, raw[0..4], "ARP1"))) return error.InvalidArtifactPayload;
    var checksum: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(raw[0..44], &checksum, .{});
    if (!std.mem.eql(u8, &checksum, raw[44..76])) return error.InvalidArtifactPayload;
    return std.mem.readInt(u64, raw[36..44], .little);
}

pub fn generationForConfig(raw: []const u8, config: []const u8) !u64 {
    const target = try extractionGeneration(raw);
    var config_hash: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(config, &config_hash, .{});
    return if (std.mem.eql(u8, &config_hash, raw[4..36])) target else 0;
}

test "deferred reprocess intent is bounded generation and config fenced" {
    var raw = encode("producer", 2);
    try std.testing.expect(try pending(&raw, "producer", 1));
    try std.testing.expect(!try pending(&raw, "producer", 2));
    try std.testing.expect(!try pending(&raw, "replacement", 1));
    try std.testing.expectEqual(@as(u64, 2), try generationForConfig(&raw, "producer"));
    try std.testing.expectEqual(@as(u64, 0), try generationForConfig(&raw, "replacement"));
    raw[36] ^= 1;
    try std.testing.expectError(error.InvalidArtifactPayload, pending(&raw, "producer", 1));
    const alloc = std.testing.allocator;
    const key = try keyAlloc(alloc, "doc\x00\xff", "producer\x00");
    defer alloc.free(key);
    const owner = (try keys.decodeDocumentComponentAlloc(alloc, key)).?;
    defer alloc.free(owner);
    try std.testing.expectEqualStrings("doc\x00\xff", owner);
    const embedding_key = try embeddingKeyAlloc(alloc, "doc\x00\xff", "producer\x00");
    defer alloc.free(embedding_key);
    try std.testing.expect(!std.mem.eql(u8, key, embedding_key));
    try std.testing.expect(keys.isRestoreArtifactKey(embedding_key));
}

test "embedding epochs fence zero and repeated model incarnations without resetting" {
    const a = std.testing.allocator;
    const Read = struct {
        raw: ?[]const u8 = null,
        pub fn get(self: *@This(), _: []const u8) anyerror![]const u8 {
            return self.raw orelse error.NotFound;
        }
    };
    var read = Read{};
    try requireEmbeddingGeneration(a, &read, "doc", "vectors", 0);
    try std.testing.expectError(error.EnrichmentSourceChanged, requireEmbeddingGeneration(a, &read, "doc", "vectors", 1));
    const b = encode("B", 2);
    read.raw = &b;
    try std.testing.expectEqual(@as(u64, 2), try generation(&b));
    try requireEmbeddingGeneration(a, &read, "doc", "vectors", 2);
    // Config-scoped asset lookup must not be used as an embedding epoch.
    try std.testing.expectEqual(@as(u64, 0), try generationForConfig(&b, "A"));
    try std.testing.expectError(error.EnrichmentSourceChanged, requireEmbeddingGeneration(a, &read, "doc", "vectors", 0));
    const new_a = encode("A", 3);
    read.raw = &new_a;
    try std.testing.expectError(error.EnrichmentSourceChanged, requireEmbeddingGeneration(a, &read, "doc", "vectors", 1));
    try requireEmbeddingGeneration(a, &read, "doc", "vectors", 3);
    var corrupt = new_a;
    corrupt[36] ^= 1;
    read.raw = &corrupt;
    try std.testing.expectError(error.InvalidArtifactPayload, requireEmbeddingGeneration(a, &read, "doc", "vectors", 3));
}

test "extraction receipt requires its own publication witness even when another recipe reached its target" {
    const target = encode("recipe A", 3);
    var receipt = newReceipt(&target);
    try stampReceipt(&receipt, 90);
    try std.testing.expectEqual(@as(?u64, 90), receiptSequence(&receipt, &target));
    try std.testing.expectEqual(@as(?u64, null), receiptSequence(&receipt, &encode("recipe B", 3)));
    try std.testing.expect(!isPublished(90, 3, 0, 3));
    try std.testing.expect(!isPublished(90, 3, 91, 4));
    try std.testing.expect(isPublished(90, 3, 90, 3));
    const retry = RetryObservation{
        .retry_at_ms = 200,
        .reason = .provider_retry_after,
        .stage = .ocr,
        .error_code = RetryErrorCode.init("ReadRateLimited"),
    };
    var deferred_buf: RetryBuffer = undefined;
    try std.testing.expect(retryInto(&deferred_buf, &receipt, 89, retry) == null);
    const deferred = retryInto(&deferred_buf, &receipt, 90, retry).?;
    try std.testing.expectEqual(@as(?u64, 90), receiptSequence(deferred, &target));
    try std.testing.expectEqual(retry, observeRetry(deferred).?);
}

test "extraction receipt publication fence accepts diagnostics and rejects a replacement attempt" {
    const target = encode("ocr", 2);
    var first = newReceipt(&target);
    try stampReceipt(&first, 100);
    var updated_buf: RetryBuffer = undefined;
    const updated = retryInto(&updated_buf, &first, 100, .{
        .retry_at_ms = 200,
        .reason = .provider_retry_after,
        .stage = .ocr,
    }).?;
    var replacement = newReceipt(&target);
    try stampReceipt(&replacement, 101);

    const View = struct {
        receipt: ?[]const u8,
        pub fn get(self: @This(), _: []const u8) anyerror![]const u8 {
            return self.receipt orelse error.NotFound;
        }
    };
    try requireSequence(View{ .receipt = &first }, "receipt", 100);
    try requireSequence(View{ .receipt = updated }, "receipt", 100);
    try std.testing.expectError(error.EnrichmentSourceChanged, requireSequence(View{ .receipt = &replacement }, "receipt", 100));
    try std.testing.expectError(error.EnrichmentSourceChanged, requireSequence(View{ .receipt = null }, "receipt", 100));
}

test "extraction receipt requires its own publication witness and incomplete selection survives retries without changing full reprocess" {
    const target = encode("same recipe", 3);
    var review = reviewReceipt(&target, 5);
    try stampReceipt(&review, 89);
    var retried_buf: RetryBuffer = undefined;
    const retried = retryInto(&retried_buf, &review, 89, .{ .reason = .transient, .stage = .ocr, .retry_at_ms = 42 }).?;
    try std.testing.expect(reviewOnly(retried));
    try std.testing.expectEqual(5, reviewMask(retried));
    try std.testing.expectEqual(RetryStage.ocr, observeRetry(retried).?.stage.?);
    var receipt = incompleteReceipt(&target);
    try stampReceipt(&receipt, 90);
    try std.testing.expect(!incompleteOnly(&newReceipt(&target)));
    try std.testing.expect(observeRetry(&receipt) == null);
    var retry_buf: RetryBuffer = undefined;
    const retry = retryInto(&retry_buf, &receipt, 90, .{ .reason = .transient, .stage = .pdf_render, .retry_at_ms = 500 }).?;
    try std.testing.expect(incompleteOnly(retry));
    try std.testing.expectEqual(RetryStage.pdf_render, observeRetry(retry).?.stage.?);
    try std.testing.expectEqual(@as(u64, 90), receiptSequence(retry, &target).?);
}

test "content aware OCR page digest receipt keeps its selection across durable backoff" {
    const target = encodeExtraction("ocr", 2, true);
    try std.testing.expectEqual(@as(u64, 2), try generationForConfig(&target, "ocr"));
    try std.testing.expectError(error.InvalidArtifactPayload, generation(&target));
    try std.testing.expectError(error.InvalidArtifactPayload, extractionSequence(&target, null));
    var stale = incompleteReceipt(&target);
    try stampReceipt(&stale, 32);
    try std.testing.expectError(error.InvalidArtifactPayload, extractionSequence(&target, &stale));
    stale[receipt_len] |= digest_bit | quality_bit;
    try std.testing.expectError(error.InvalidArtifactPayload, extractionSequence(&target, &stale));
    var receipt = digestReceipt(&target);
    try stampReceipt(&receipt, 33);
    var next_buf: RetryBuffer = undefined;
    const next = retryInto(&next_buf, &receipt, 33, .{ .reason = .transient, .stage = .source_fetch, .retry_at_ms = 500 }).?;
    try std.testing.expect(digestOnly(next) and !reviewOnly(next));
    try std.testing.expectEqual(@as(u64, 33), (try extractionSequence(&target, next)).?);
    try std.testing.expectError(error.InvalidArtifactPayload, extractionSequence(&encode("ocr", 2), next));
    try std.testing.expect(observeRetry(next).?.stage == .source_fetch);
    try std.testing.expect(!digestOnly(&incompleteReceipt(&target)));
    try std.testing.expect(!digestOnly(&reviewReceipt(&target, 1)));
}

test "content aware OCR model rotation receipt rejects lost or stale selection on retry" {
    const rotation = @import("types.zig").ModelRotation;
    const binding = rotation.bind(false, "old", "recipe", "new", "");
    const target = modelTarget("recipe", 4);
    try std.testing.expectEqual(@as(u64, 4), try generationForConfig(&target, "recipe"));
    try std.testing.expectError(error.InvalidArtifactPayload, extractionSequence(&target, null));
    var receipt = modelReceipt(&target, binding);
    try stampReceipt(&receipt, 123);
    var next_buf: RetryBuffer = undefined;
    const next = retryInto(&next_buf, &receipt, 123, .{ .reason = .transient, .retry_at_ms = 55, .stage = .ocr, .error_code = RetryErrorCode.init("ResourceTemporarilyUnavailable") }).?;
    try std.testing.expectEqual(binding, modelSelection(next).?.binding);
    try std.testing.expectEqual(@as(u64, 123), (try extractionSequence(&target, next)).?);
    try std.testing.expectEqual(RetryStage.ocr, observeRetry(next).?.stage.?);
    try std.testing.expectEqualStrings("ResourceTemporarilyUnavailable", observeRetry(next).?.error_code.?.slice());
    var buf: RetryBuffer = undefined;
    const full: [retry_code_capacity]u8 = @splat('x');
    const retry = RetryObservation{ .reason = .transient, .retry_at_ms = 110, .stage = .ocr, .error_code = RetryErrorCode.init(&full) };
    const again = retryInto(&buf, next, 123, retry).?;
    try std.testing.expectEqual(binding, modelSelection(again).?.binding);
    try std.testing.expectEqual(retry, observeRetry(again).?);
    buf[bindingStart(again) + 1] ^= 1;
    try std.testing.expectError(error.InvalidArtifactPayload, extractionSequence(&target, again));
    const digest: [32]u8 = @splat(9);
    var ordered_buffer: OrderedModelBuffer = undefined;
    const legacy = try newOrderedModelReceipt(&ordered_buffer, &target, 123, digest, 13, 0, binding);
    const legacy_retry = retryInto(&buf, legacy, 123, retry).?;
    try std.testing.expectEqualStrings("ARR5", legacy_retry[0..4]);
    try std.testing.expectEqual(0, modelSelection(legacy_retry).?.catalog_revision);
    try std.testing.expectEqual(digest, orderedDigest(legacy_retry).?);
    const ordered = try newOrderedModelReceipt(&ordered_buffer, &target, 123, digest, 13, 71, binding);
    const deferred = retryInto(&buf, ordered, 123, retry).?;
    try std.testing.expectEqualStrings("ARR6", deferred[0..4]);
    try std.testing.expectEqual(71, modelSelection(deferred).?.catalog_revision);
    try std.testing.expectEqual(binding, modelSelection(deferred).?.binding);
    try std.testing.expectEqual(digest, orderedDigest(deferred).?);
    try std.testing.expectEqual(retry, observeRetry(deferred).?);
    try std.testing.expectEqualSlices(u8, try receiptIdentity(ordered), try receiptIdentity(deferred));
    try std.testing.expectEqual(@as(u64, 13), modelSelection(deferred).?.authority_epoch.?);
    buf[deferred.len - legacy_suffix_len] ^= 1;
    try std.testing.expectError(error.InvalidArtifactPayload, extractionSequence(&target, deferred));
    buf[deferred.len - legacy_suffix_len] ^= 1;
    buf[deferred.len - model_suffix_len] ^= 1;
    try std.testing.expectError(error.InvalidArtifactPayload, extractionSequence(&target, deferred));
    receipt[bindingStart(&receipt) + 1] ^= 1;
    try std.testing.expectError(error.InvalidArtifactPayload, extractionSequence(&target, &receipt));
}

pub fn mayHaveLegacyRejection(receipt: []const u8) bool {
    if (!incompleteOnly(receipt) or hasModel(receipt) or digestOnly(receipt) or reviewOnly(receipt)) return false;
    if (orderedDigest(receipt) != null) return false;
    return receipt[52] != failure_marker;
}

/// Before terminal receipts, an evidence rejection parked the exact
/// request in the repair ledger. A cursor watermark alone proves nothing.
/// Read at most one retirement page under the caller's snapshot. Any
/// missing, stale or ambiguous witness leaves the slot unavailable.
pub fn legacyRejection(a: std.mem.Allocator, txn: anytype, doc: []const u8, name: []const u8, receipt: []const u8, sequence: u64) !bool {
    if (comptime !@hasDecl(@TypeOf(txn.*), "openPhysicalCursorAdapter")) return false;
    if (!mayHaveLegacyRejection(receipt)) return false;
    if (txn.get(@import("artifact_publication.zig").authority_key)) |_| return false else |err| if (err != error.NotFound) return err;
    const res = @import("execution_resources.zig");
    const lower = try keys.enrichmentTerminalFailureSequencePrefixAlloc(a, sequence);
    defer a.free(lower);
    var cursor = try txn.openPhysicalCursorAdapter();
    defer cursor.close();
    var next = try cursor.seekAtOrAfter(lower);
    var remaining: usize = res.enrichment_terminal_failure_retirement_page_size;
    while (next) |row| : (next = try cursor.next()) {
        if (remaining == 0 or !std.mem.startsWith(u8, row.key, lower)) break;
        remaining -= 1;
        const marker = res.decodeEnrichmentTerminalFailureMarkerValue(row.value) catch continue;
        if (marker.generation == 0) continue;
        var pair = try res.EnrichmentTerminalFailureMarkerPair.init(a, marker.issue_key, sequence);
        defer pair.deinit(a);
        if (!std.mem.eql(u8, pair.sequence_key, row.key)) continue;
        const counter = try keys.enrichmentTerminalFailureGenerationKeyAlloc(a, marker.issue_key);
        defer a.free(counter);
        const incarnation = txn.get(counter) catch |err| if (err == error.NotFound) continue else return err;
        if (incarnation.len != 8 or std.mem.readInt(u64, incarnation[0..8], .big) != marker.generation) continue;
        const reverse = txn.get(pair.issue_key) catch |err| if (err == error.NotFound) continue else return err;
        if (!std.mem.eql(u8, reverse, pair.sequence_key)) continue;
        const raw = txn.get(marker.issue_key) catch |err| if (err == error.NotFound) continue else return err;
        const Witness = struct {
            artifact_kind: []const u8,
            reason: []const u8,
            doc_key: []const u8,
            artifact_name: []const u8,
            generation_error: []const u8,
            sequence: u64,
        };
        var issue = record_reader.parseFromSlice(Witness, a, raw, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => continue,
        };
        defer issue.deinit();
        const item = issue.value;
        if (item.sequence == sequence and std.mem.eql(u8, item.artifact_kind, "asset") and
            std.mem.eql(u8, item.reason, "enrichment_failed") and std.mem.eql(u8, item.generation_error, "OcrEvidenceRegression") and
            std.mem.eql(u8, item.doc_key, doc) and std.mem.eql(u8, item.artifact_name, name))
        {
            const rev = try @import("artifact_producer_readiness.zig").localPrimaryRevision(a, txn, doc);
            return (rev orelse 0) <= sequence;
        }
    }
    return false;
}

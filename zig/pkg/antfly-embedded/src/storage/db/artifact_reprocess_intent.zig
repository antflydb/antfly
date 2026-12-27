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
const keys = @import("../internal_keys.zig");
const kind = keys.asset_reprocess_intent_kind;
pub const encoded_len = 76;
const receipt_len = 53;
const retry_code_capacity = 96;
const diagnostic_receipt_len = receipt_len + 1 + retry_code_capacity;

const ordered_len = diagnostic_receipt_len + 32;

pub fn orderedDigest(raw: []const u8) ?[32]u8 {
    if (raw.len == ordered_len and std.mem.eql(u8, raw[0..4], "ARR3")) return raw[diagnostic_receipt_len..][0..32].*;
    if (raw.len == model_retry_len + 32 and std.mem.eql(u8, raw[0..4], "ARR5") and hasModel(raw)) return raw[model_retry_len..][0..32].*;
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
// On backoff ARR4 (local) and ARR5 (ordered) move the same sealed binding
// behind the full error code. Older compact receipts remain readable.
const Binding = @import("types.zig").ModelRotation.Binding;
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
    var digest: [32]u8 = undefined;
    hash.final(&digest);
    return digest[0..16].*;
}

pub fn bindModel(receipt: []u8, binding: Binding) void {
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

pub fn modelBinding(raw: []const u8) ?Binding {
    if (!isReceipt(raw) or !hasModel(raw) or raw[receipt_len] & selection_bits != model_bit) return null;
    const start = bindingStart(raw);
    if (raw[start] > @import("types.zig").ModelRotation.detector or
        !std.mem.eql(u8, raw[start + @sizeOf(Binding) ..][0..16], &bindingChecksum(raw))) return null;
    return raw[start..][0..@sizeOf(Binding)].*;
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
    if (requiresBinding(checked_intent) != hasModel(raw) or (hasModel(raw) and modelBinding(raw) == null)) return null;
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
    const raw = txn.get(key) catch |err| switch (err) {
        error.NotFound => return error.EnrichmentSourceChanged,
        else => return err,
    };
    if (stampedSequence(raw) != sequence) return error.EnrichmentSourceChanged;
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

pub const RetryBuffer = [model_retry_len + 32]u8;

/// Preserve the immutable selection and (when present) the ordered digest.
/// Only a model replay pays for extra space, and only after its first retry.
pub fn retryInto(buffer: *RetryBuffer, raw: []const u8, accepted_sequence: u64, retry: RetryObservation) ?[]const u8 {
    if (stampedSequence(raw) != accepted_sequence) return null;
    const model = hasModel(raw);
    if (model and modelBinding(raw) == null) return null;
    const end: usize = if (model) model_retry_len else diagnostic_receipt_len;
    const ordered = orderedDigest(raw);
    const revised = buffer[0 .. end + @as(usize, if (ordered != null) 32 else 0)];
    @memset(revised, 0);
    @memcpy(revised[0..receipt_len], raw[0..receipt_len]);
    @memcpy(revised[0..4], if (model) "ARR4" else "ARR2");
    if (ordered) |digest| {
        @memcpy(revised[0..4], if (model) "ARR5" else "ARR3");
        @memcpy(revised[end..], &digest);
    }
    std.mem.writeInt(u64, revised[44..52], retry.retry_at_ms, .little);
    revised[52] = @backingInt(retry.reason);
    if (retry.stage) |stage| revised[receipt_len] = @backingInt(stage);
    if (incompleteOnly(raw) or model) revised[receipt_len] |= raw[receipt_len] & selection_bits;
    if (retry.error_code) |code| @memcpy(revised[receipt_len + 1 ..][0..code.len], code.slice());
    if (model) @memcpy(revised[diagnostic_receipt_len..end], raw[bindingStart(raw)..][0..sealed_binding_len]);
    if (reviewOnly(raw)) {
        revised[diagnostic_receipt_len - 2] = 0;
        revised[diagnostic_receipt_len - 1] = reviewMask(raw);
    }
    return revised;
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
    try std.testing.expectEqual(binding, modelBinding(next).?);
    try std.testing.expectEqual(@as(u64, 123), (try extractionSequence(&target, next)).?);
    try std.testing.expectEqual(RetryStage.ocr, observeRetry(next).?.stage.?);
    try std.testing.expectEqualStrings("ResourceTemporarilyUnavailable", observeRetry(next).?.error_code.?.slice());
    var buf: RetryBuffer = undefined;
    const full: [retry_code_capacity]u8 = @splat('x');
    const retry = RetryObservation{ .reason = .transient, .retry_at_ms = 110, .stage = .ocr, .error_code = RetryErrorCode.init(&full) };
    const again = retryInto(&buf, next, 123, retry).?;
    try std.testing.expectEqual(binding, modelBinding(again).?);
    try std.testing.expectEqual(retry, observeRetry(again).?);
    buf[bindingStart(again) + 1] ^= 1;
    try std.testing.expectError(error.InvalidArtifactPayload, extractionSequence(&target, again));
    const digest: [32]u8 = @splat(9);
    var ordered = try newOrderedReceipt(&target, 123, digest, true, null);
    bindModel(&ordered, binding);
    const deferred = retryInto(&buf, &ordered, 123, retry).?;
    try std.testing.expectEqual(binding, modelBinding(deferred).?);
    try std.testing.expectEqual(digest, orderedDigest(deferred).?);
    try std.testing.expectEqual(retry, observeRetry(deferred).?);
    try std.testing.expectEqualSlices(u8, try receiptIdentity(&ordered), try receiptIdentity(deferred));
    receipt[bindingStart(&receipt) + 1] ^= 1;
    try std.testing.expectError(error.InvalidArtifactPayload, extractionSequence(&target, &receipt));
}

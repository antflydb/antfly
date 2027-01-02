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

//! Publication convergence is independent of successful OCR coverage. A PDF
//! may publish usable embedded text while some pages still need inference.
const std = @import("std");
const record_reader = @import("antfly-json").records;

/// A successful chunker can emit no keys. Remember the child definition
/// alongside the extraction even in that case. The name borrows the plan,
/// catalog view, or parsed state until the sidecar is serialized.
pub const ChunkReceipt = struct {
    name: []const u8,
    recipe: [64]u8,

    pub fn init(plan: *const @import("../artifact_completion_plan.zig").Plan, name: []const u8) !@This() {
        return .{ .name = name, .recipe = std.fmt.bytesToHex((try plan.unitChild(name)).definition, .lower) };
    }

    pub const Header = struct {
        fingerprint: ?[]const u8 = null,
        children_pending: bool = false,
        publishing_chunks: bool = false,
        chunk_unit_fingerprint_version: std.json.Value = .null,
        chunk_producers: []const ChunkReceipt = &.{},
        navigation_digest: std.json.Value = .null,
        navigation_block_count: std.json.Value = .null,
        navigation_block_size: std.json.Value = .null,

        pub fn current(self: @This(), fingerprint: ?[]const u8) bool {
            if (fingerprint) |expected| if (!std.mem.eql(u8, self.fingerprint orelse return false, expected)) return false;
            return !self.children_pending and @import("document_unit_fingerprint.zig").stateVersionIsCurrent(self.chunk_unit_fingerprint_version);
        }
    };

    const Recipes = std.StringHashMapUnmanaged(*const [64]u8);

    pub fn index(a: std.mem.Allocator, receipts: []const ChunkReceipt) !Recipes {
        var recipes = Recipes.empty;
        errdefer recipes.deinit(a);
        for (receipts) |*receipt| {
            const slot = try recipes.getOrPut(a, receipt.name);
            if (slot.found_existing or receipt.name.len == 0) return error.InvalidDocumentExtractionState;
            slot.value_ptr.* = &receipt.recipe;
        }
        return recipes;
    }

    pub fn matches(self: @This(), recipes: *const Recipes) bool {
        return std.mem.eql(u8, recipes.get(self.name) orelse return false, &self.recipe);
    }

    pub fn read(a: std.mem.Allocator, state: []const u8) !std.json.Parsed(Header) {
        return record_reader.parseFromSlice(Header, a, state, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidDocumentExtractionState,
        };
    }
};

pub const Coverage = struct {
    failed: bool = false,
    retryable: bool = false,
    retry_error: anyerror = error.ReadTransientFailure,
};

/// Unit warnings may include remediation after the error code. Never use
/// diagnostic prose as the identity stored in a retry ticket or repair issue.
pub fn unitFailureCode(message: []const u8) []const u8 {
    const delimiter = " failed: ";
    const name = if (std.mem.indexOf(u8, message, delimiter)) |at| message[at + delimiter.len ..] else message;
    return name[0 .. std.mem.indexOfScalar(u8, name, ';') orelse name.len];
}

pub fn isUnitFailureCode(name: []const u8) bool {
    if (name.len == 0 or name.len > 96 or !std.ascii.isAlphabetic(name[0])) return false;
    for (name[1..]) |byte| if (!std.ascii.isAlphanumeric(byte) and byte != '_') return false;
    return true;
}

// Only reproduce known request-owned retry errors from durable input.
// Unknown codes retain the ordinary bounded request retry policy.
pub fn retryErrorForName(name: []const u8) anyerror {
    inline for (.{ error.RenderWorkerMemoryLimitExceeded, error.RenderBatchAdmissionExceeded, error.PdfRenderTimeout, error.RemoteCapabilityDiscoveryTransient, error.RemoteCapabilitySelectorAbsent, error.InferenceTransportUnavailable, error.InferenceUpstreamRateLimited, error.ReadTransientFailure, error.ReadRequestTimeout, error.ReadExecutionTimeout, error.ReadModelLoadTimeout }) |err|
        if (std.mem.eql(u8, name, @errorName(err))) return err;
    return error.ReadTransientFailure;
}

// Decode only the completion header. Unknown child ranges, merge operations
// and retained unit bodies are skipped by the typed streaming JSON parser.
pub const ManifestHeader = struct {
    const Merge = struct { status: ?[]const u8 = null };
    manifest_version: u64 = 0,
    source_fingerprint: []const u8 = "",
    unit_count: u64 = 0,
    chunk_count: u64 = 0,
    _parent_doc_key: []const u8 = "",
    _artifact_name: []const u8 = "",
    source_url: []const u8 = "",
    reprocess_sequence: u64 = 0,
    reprocess_superseded: bool = false,
    local_chunk_digest: ?[]const u8 = null,
    generation: u64 = 0,
    route_type: ?[]const u8 = null,
    merge_plan: ?Merge = null,
    merge: ?Merge = null,
    merge_status: ?[]const u8 = null,
    last_error: ?std.json.Value = null,
    unsupported_reason: ?[]const u8 = null,
    incomplete_unit_count: u64 = 0,
    retryable_incomplete_unit_count: u64 = 0,
    pdf_sha256: ?[]const u8 = null,
    ocr_attempted_count: ?u64 = null,
    review_selection_version: u8 = 1,
    quality_counts: ?@import("../types.zig").QualitySummary = null,
    ocr_failed_count: u64 = 0,
    ocr_retryable_failed_count: u64 = 0,
    retryable_unit_error: ?[]const u8 = null,
    ocr_failed_page_numbers: []const u64 = &.{},
    ocr_failed_pages_truncated: bool = false,
    ocr_failure_details: []const struct { page_number: ?u64 = null, retryable: ?bool = null, error_code: ?[]const u8 = null, error_message: ?[]const u8 = null } = &.{},

    /// Older sidecars may be the only source of identity. Any binding
    /// present on the manifest must agree before reusing that sidecar.
    pub fn matches(self: *const @This(), doc: []const u8, artifact: []const u8, fingerprint: []const u8) bool {
        return (self._parent_doc_key.len == 0 or std.mem.eql(u8, self._parent_doc_key, doc)) and
            (self._artifact_name.len == 0 or std.mem.eql(u8, self._artifact_name, artifact)) and
            (self.source_fingerprint.len == 0 or std.mem.eql(u8, self.source_fingerprint, fingerprint));
    }

    pub fn terminalFailure(self: *const @This()) bool {
        if (self.last_error != null or std.mem.eql(u8, self.route_type orelse "", "error") or
            std.mem.eql(u8, self.merge_status orelse "", "failed")) return true;
        if (self.merge_plan orelse self.merge) |plan| if (std.mem.eql(u8, plan.status orelse "", "failed")) return true;
        return self.chunk_count == 0 and (self.ocr_failed_count != 0 or self.ocr_failed_page_numbers.len != 0);
    }

    pub fn failureCause(self: *const @This()) ?[]const u8 {
        for (self.ocr_failure_details) |detail| {
            if (detail.error_code) |code| if (isUnitFailureCode(code)) return code;
            const name = unitFailureCode(detail.error_message orelse continue);
            if (isUnitFailureCode(name)) return name;
        }
        return null;
    }

    pub fn coverage(self: *const @This()) Coverage {
        var value: Coverage = .{
            .failed = (if (self.unsupported_reason) |reason| reason.len != 0 else false) or
                self.incomplete_unit_count != 0 or self.retryable_incomplete_unit_count != 0 or
                self.ocr_failed_count != 0 or self.ocr_retryable_failed_count != 0 or
                self.ocr_failed_page_numbers.len != 0 or self.ocr_failure_details.len != 0,
            .retryable = self.retryable_incomplete_unit_count != 0 or self.ocr_retryable_failed_count != 0,
        };
        for (self.ocr_failure_details) |detail| {
            if (detail.retryable != true) continue;
            value.retryable = true;
            value.retry_error = retryErrorForName(detail.error_code orelse unitFailureCode(detail.error_message orelse ""));
            break;
        }
        if (self.retryable_unit_error) |name| value.retry_error = retryErrorForName(name);
        return value;
    }

    fn state(self: *const @This()) PublicationState {
        const publication = self.mergeState();
        if (publication != .complete) return publication;
        return if (self.coverage().failed) .failed else .complete;
    }

    pub fn mergeState(self: *const @This()) PublicationState {
        const route = self.route_type orelse return .pending;
        if (route.len == 0) return .pending;
        if (std.mem.eql(u8, route, "error") or self.last_error != null) return .failed;
        var published = false;
        if (self.merge_plan orelse self.merge) |merge| {
            const status = merge.status orelse return .pending;
            if (std.mem.eql(u8, status, "failed")) return .failed;
            if (!std.mem.eql(u8, status, "converged")) return .pending;
            published = true;
        }
        if (self.merge_status) |status| {
            if (std.mem.eql(u8, status, "failed")) return .failed;
            if (!std.mem.eql(u8, status, "converged")) return .pending;
            published = true;
        }
        return if (published) .complete else .pending;
    }
};

pub fn parseHeader(alloc: std.mem.Allocator, manifest: []const u8) !std.json.Parsed(ManifestHeader) {
    return record_reader.parseFromSlice(ManifestHeader, alloc, manifest, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidDocumentExtractionManifest,
    };
}

/// A malformed optional field disqualifies reuse but must not let an
/// ordinary replacement restart the generation at one.
pub fn previousGeneration(a: std.mem.Allocator, manifest: ?[]const u8) !u64 {
    const raw = manifest orelse return 0;
    const parsed = record_reader.parseFromSlice(struct { generation: u64 = 0 }, a, raw, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        error.SyntaxError, error.UnexpectedEndOfInput => return 0,
        else => return error.InvalidDocumentExtractionManifest,
    };
    defer parsed.deinit();
    return parsed.value.generation;
}

/// Only page-local, deterministic failures can survive a delivery retry.
/// Do not admit provider, configuration, admission or transport errors here.
pub const terminal_page_causes = [_]anyerror{
    error.ReadOutputTruncated,
    error.RenderedPageOutputTooLarge,
    error.InvalidVisualDescription,
    error.DocumentUnresolved,
    error.OcrPromptEcho,
    error.TrivialOcrOutput,
    error.InvalidImageDimensions,
    error.ImageAspectRatioExceeded,
    error.GeneratedTextRequestTooLarge,
    error.EncodedAttachmentTooLarge,
    error.InferenceDecodedPixelsExceeded,
    error.ReaderRequestTooLarge,
    error.DocumentTokenLimitExceeded,
    error.ImageTooLarge,
    error.DocumentPixelLimitExceeded,
    error.DocumentOutputTooLarge,
    error.DocumentSourceLimitExceeded,
};

pub fn terminalPageCause(code: []const u8) ?anyerror {
    inline for (terminal_page_causes) |cause|
        if (std.mem.eql(u8, code, @errorName(cause))) return cause;
    return null;
}

/// An unchanged source may reuse a fully published diagnostic. Keep this
/// separate from completion: the caller must still publish terminal coverage.
pub fn reusableForUnchangedSource(alloc: std.mem.Allocator, manifest: []const u8, fingerprint: []const u8, terminal_execution: ?[]const u8) !bool {
    var parsed = try parseHeader(alloc, manifest);
    defer parsed.deinit();
    return reusableHeader(alloc, &parsed.value, manifest, fingerprint, terminal_execution);
}

pub fn reusableHeader(alloc: std.mem.Allocator, h: *const ManifestHeader, manifest: []const u8, fingerprint: []const u8, terminal_execution: ?[]const u8) !bool {
    if (h.source_fingerprint.len != 0 and !std.mem.eql(u8, h.source_fingerprint, fingerprint)) return false;
    // Version two introduced an explicit owner and merge receipt. Only
    // older publications may rely on a sidecar alone.
    if (h.manifest_version >= 2 and (h.generation == 0 or h.source_fingerprint.len == 0 or
        h._parent_doc_key.len == 0 or h._artifact_name.len == 0 or h.mergeState() != .complete)) return false;
    if (h.retryable_unit_error != null) return false;
    const coverage = h.coverage();
    if (!coverage.failed) {
        if (h.last_error != null or std.mem.eql(u8, h.route_type orelse "", "error")) return false;
        // A legacy sidecar can predate the merge protocol. Once a merge
        // is declared, in-progress or failed work cannot satisfy a retry.
        return (h.merge_plan == null and h.merge == null and h.merge_status == null) or h.mergeState() == .complete;
    }
    if (terminal_execution == null or coverage.retryable or h.last_error != null or h.unsupported_reason != null or
        !std.mem.eql(u8, h.route_type orelse "", "pdf") or h.generation == 0 or
        h.incomplete_unit_count == 0 or h.ocr_failed_count != h.incomplete_unit_count or
        h.ocr_failure_details.len != h.ocr_failed_count) return false;
    // A bounded diagnostic sample alone cannot prove that every failure is terminal.
    // Current writers emit the two lists in page order. Check their one-to-one
    // correspondence without allocating a set or scanning any page payloads.
    if (h.ocr_failed_pages_truncated or (h.ocr_failed_page_numbers.len != 0 and h.ocr_failed_page_numbers.len != h.ocr_failed_count)) return false;
    var previous_page: u64 = 0;
    for (h.ocr_failure_details, 0..) |detail, i| {
        if (h.ocr_failed_page_numbers.len != 0) {
            const number = h.ocr_failed_page_numbers[i];
            if (number <= previous_page or (h.unit_count != 0 and number > h.unit_count) or detail.page_number != number) return false;
            previous_page = number;
        }
        const code = detail.error_code orelse return false;
        const cause = terminalPageCause(code) orelse return false;
        // Legacy output-limit receipts predate per-page retry flags.
        if (h.manifest_version < 2 and (cause == error.ReadOutputTruncated or cause == error.RenderedPageOutputTooLarge)) continue;
        if ((h.manifest_version >= 2 and (h.ocr_failed_page_numbers.len == 0 or h.unit_count == 0)) or detail.retryable != false) return false;
    }
    const merge = h.merge_plan orelse h.merge;
    if (merge) |m| if (!std.mem.eql(u8, m.status orelse "", "converged")) return false;
    if (h.merge_status) |status| if (!std.mem.eql(u8, status, "converged")) return false;
    if (merge == null and h.merge_status == null) return false;
    if (!std.mem.eql(u8, h.source_fingerprint, fingerprint)) return false;
    // Decode execution evidence only on this uncommon path.
    const Binding = struct { execution: ?std.json.Value = null };
    var binding = try record_reader.parseFromSlice(Binding, alloc, manifest, .{ .ignore_unknown_fields = true });
    defer binding.deinit();
    const stored = binding.value.execution orelse return terminal_execution.?.len == 0;
    if (terminal_execution.?.len == 0) return false;
    var requested = try std.json.parseFromSlice(std.json.Value, alloc, terminal_execution.?, .{});
    defer requested.deinit();
    return @import("../../../api/json_helpers.zig").jsonValuesEqual(stored, requested.value);
}

pub fn inspect(alloc: std.mem.Allocator, manifest: []const u8) !Coverage {
    var parsed = try parseHeader(alloc, manifest);
    defer parsed.deinit();
    return parsed.value.coverage();
}

/// Coverage and generation come from the same immutable manifest snapshot.
pub const Snapshot = struct {
    digest_pages: u64 = 0,

    // Count successful OCR pages to resume. Failed pages may still carry literal evidence.
    // An older manifest without counts must not authorize discarding text.
    retained_ocr: ?u64 = 0,
    review_selection_version: u8 = 1,
    quality_known: bool = false,
    quality: @import("../types.zig").QualitySummary = .{},
    review_pages: u64 = 0,
    failed_ocr: u64 = 0,
    pdf_sha256: ?[64]u8 = null,
    reprocess_sequence: u64 = 0,
    generation: u64 = 0,
    state: PublicationState = .pending,

    pub fn canRepairDigests(self: Snapshot) bool {
        return self.complete() and self.generation > 0 and self.pdf_sha256 != null and self.digest_pages > 0 and self.retained_ocr != null and self.retained_ocr.? <= self.digest_pages;
    }
    pub fn matchesPdf(self: Snapshot, digest: *const [64]u8) bool {
        const stored = self.pdf_sha256 orelse return true;
        return std.mem.eql(u8, &stored, digest);
    }

    pub fn complete(self: Snapshot) bool {
        return self.state == .complete;
    }
};

pub fn snapshot(alloc: std.mem.Allocator, manifest: []const u8) !Snapshot {
    var parsed = try parseHeader(alloc, manifest);
    defer parsed.deinit();
    return snapshotFromHeader(&parsed.value);
}

pub fn snapshotFromHeader(h: *const ManifestHeader) !Snapshot {
    const converged_pdf = (h.ocr_failed_count != 0 or (h.ocr_attempted_count orelse 0) != 0) and h.mergeState() == .complete and std.mem.eql(u8, h.route_type orelse "", "pdf");
    const retained: ?u64 = if (!converged_pdf) 0 else if (h.ocr_attempted_count) |attempts|
        std.math.sub(u64, attempts, h.ocr_failed_count) catch null
    else
        null;
    // A partially written or malformed histogram must not underflow the
    // preview's reuse count or cause selection to diverge during replay.
    if (h.quality_counts) |q| if (q.version == 1) {
        var remaining = q.retryable_pages;
        for (q.by_reason) |count| remaining = std.math.sub(usize, remaining, count) catch return error.InvalidDocumentExtractionManifest;
        if (remaining != 0 or q.retryable_pages > q.needs_review) return error.InvalidDocumentExtractionManifest;
    };
    const digest: ?[64]u8 = if (h.pdf_sha256) |hex| blk: {
        if (hex.len != 64) return error.InvalidDocumentExtractionManifest;
        for (hex) |byte| if (!std.ascii.isHex(byte)) return error.InvalidDocumentExtractionManifest;
        break :blk hex[0..64].*;
    } else null;
    // Future review policies must not disable reads or unrelated repair.
    // Hide only the selection counts until their replay semantics are known.
    const known_policy = h.review_selection_version == 1 or h.review_selection_version == @import("document_extraction.zig").review_selection_version;
    const known_quality = known_policy and h.quality_counts != null and h.quality_counts.?.version == 1;
    return .{
        .review_selection_version = h.review_selection_version,
        .digest_pages = if (std.mem.eql(u8, h.route_type orelse "", "pdf") and h.ocr_attempted_count != null) h.unit_count else 0,
        .generation = h.generation,
        .state = h.state(),
        .reprocess_sequence = h.reprocess_sequence,
        .retained_ocr = retained,
        .quality_known = known_quality,
        .quality = if (known_quality) h.quality_counts.? else .{},
        .review_pages = if (converged_pdf and known_quality) h.quality_counts.?.retryable_pages else 0,
        .failed_ocr = if (converged_pdf) h.ocr_failed_count else 0,
        .pdf_sha256 = digest,
    };
}

pub fn isComplete(alloc: std.mem.Allocator, manifest: []const u8) !bool {
    return (try snapshot(alloc, manifest)).complete();
}

test "producer readiness local receipt migration refuses incomplete modern manifests" {
    const a = std.testing.allocator;
    const manifest =
        \\{"manifest_version":2,"generation":9,"_parent_doc_key":"doc","_artifact_name":"units","source_fingerprint":"rev","route_type":"pdf","merge_status":"converged"}
    ;
    try std.testing.expect(try reusableForUnchangedSource(a, manifest, "rev", null));
    // Older unversioned publications relied solely on their sidecar.
    try std.testing.expect(try reusableForUnchangedSource(a, "{}", "rev", null));
    for ([_][]const u8{ "\"generation\":9,", "\"_parent_doc_key\":\"doc\",", "\"_artifact_name\":\"units\",", "\"source_fingerprint\":\"rev\",", ",\"merge_status\":\"converged\"" }) |field| {
        const missing = try std.mem.replaceOwned(u8, a, manifest, field, "");
        defer a.free(missing);
        try std.testing.expect(!try reusableForUnchangedSource(a, missing, "rev", null));
    }
}

test "producer readiness local receipt migration binds successful manifests and skips merge payloads" {
    const a = std.testing.allocator;
    const start =
        \\{"route_type":"pdf","_parent_doc_key":"doc","_artifact_name":"units","source_fingerprint":"rev","last_error":null,"generation":1,"merge_plan":{"status":"converged","operations":[
    ;
    const op =
        \\{"op":"upsert","range_kind":"unit","first_key":"x","key_count":1},
    ;
    var body: std.ArrayList(u8) = .empty;
    defer body.deinit(a);
    try body.appendSlice(a, start);
    for (0..512) |_| try body.appendSlice(a, op);
    try body.appendSlice(a, "{}]}}");
    const raw = body.items;
    var storage: [8192]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&storage);
    const parsed = try parseHeader(bounded.allocator(), raw);
    defer parsed.deinit();
    const h = &parsed.value;
    try std.testing.expect(h.matches("doc", "units", "rev"));
    try std.testing.expect(!h.matches("other", "units", "rev"));
    try std.testing.expect(!h.matches("doc", "other", "rev"));
    try std.testing.expect(!h.terminalFailure());
    try std.testing.expect(try reusableHeader(a, h, raw, "rev", null));
    try std.testing.expect(!try reusableHeader(a, h, raw, "other", null));
    try std.testing.expect(!try reusableForUnchangedSource(a, "{\"route_type\":\"pdf\",\"merge_status\":\"in_progress\"}", "rev", null));
    try std.testing.expect(!try reusableForUnchangedSource(a, "{\"last_error\":\"failed\"}", "rev", null));
}

test "document extraction completion retains retryable page debt" {
    const a = std.testing.allocator;
    const mixed = try inspect(a,
        \\{"merge_status":"converged","chunk_count":3,"ocr_failed_count":2,"ocr_failure_details":[{"retryable":false},{"retryable":true}]}
    );
    try std.testing.expect(mixed.failed and mixed.retryable);
    const permanent = try inspect(a,
        \\{"chunk_count":3,"ocr_failed_count":1,"ocr_failure_details":[{"retryable":false}]}
    );
    try std.testing.expect(permanent.failed and !permanent.retryable);
    try std.testing.expectEqual(Coverage{}, try inspect(a, "{\"chunk_count\":3,\"ocr_failed_count\":0}"));
    const unknown = try inspect(a, "{\"chunk_count\":3,\"ocr_failed_count\":1}");
    try std.testing.expect(unknown.failed and !unknown.retryable);
    try std.testing.expectError(error.InvalidDocumentExtractionManifest, inspect(a, "{\"ocr_failed_count\":-1}"));
}

test "aggregate OCR retry debt survives truncated terminal diagnostics" {
    const a = std.testing.allocator;
    const coverage = try inspect(a,
        \\{"ocr_failed_count":33,"ocr_retryable_failed_count":1,"ocr_failed_pages_truncated":true,"ocr_failure_details":[{"retryable":false}]}
    );
    try std.testing.expect(coverage.failed and coverage.retryable);
    const terminal = try inspect(a,
        \\{"ocr_failed_count":33,"ocr_retryable_failed_count":0,"ocr_failed_pages_truncated":true,"ocr_failure_details":[{"retryable":false}]}
    );
    try std.testing.expect(terminal.failed and !terminal.retryable);
    try std.testing.expectError(error.InvalidDocumentExtractionManifest, inspect(a, "{\"ocr_retryable_failed_count\":-1}"));
}

test "missing modality producers and transcription failures remain incomplete" {
    const a = std.testing.allocator;
    const absent = try inspect(a, "{\"incomplete_unit_count\":1,\"retryable_incomplete_unit_count\":0}");
    try std.testing.expect(absent.failed and !absent.retryable);
    const transient = try inspect(a, "{\"incomplete_unit_count\":1,\"retryable_incomplete_unit_count\":1,\"ocr_failed_count\":0,\"ocr_retryable_failed_count\":0}");
    try std.testing.expect(transient.failed and transient.retryable);
    const unsupported = try inspect(a, "{\"unsupported_reason\":\"video route not configured\"}");
    try std.testing.expect(unsupported.failed and !unsupported.retryable);
}

/// A converged merge can still contain incomplete OCR or another modality.
/// All repair paths use this predicate instead of equating readability with
/// complete extraction. Parse once; never inspect retained child bodies.
pub const PublicationState = enum { pending, failed, complete };
pub fn publicationState(alloc: std.mem.Allocator, manifest: []const u8) !PublicationState {
    return (try snapshot(alloc, manifest)).state;
}

test "publication health separates readable partial and pending extraction from success" {
    const a = std.testing.allocator;
    const prefix = "{\"route_type\":\"pdf\",\"merge_plan\":{\"status\":\"converged\"},\"unit_count\":25,";
    try std.testing.expectEqual(PublicationState.complete, try publicationState(a, prefix ++ "\"ocr_failed_count\":0}"));
    inline for (.{ "\"ocr_failed_count\":1", "\"ocr_failed_page_numbers\":[7]", "\"ocr_failure_details\":[{\"retryable\":false}]", "\"incomplete_unit_count\":1", "\"unsupported_reason\":\"missing_transcriber\"", "\"last_error\":{\"code\":\"ReadTransientFailure\"}" }) |failure|
        try std.testing.expectEqual(PublicationState.failed, try publicationState(a, prefix ++ failure ++ "}"));
    try std.testing.expectEqual(PublicationState.pending, try publicationState(a, "{\"route_type\":\"pdf\",\"merge_plan\":{\"status\":\"in_progress\"}}"));
}

test "incomplete selection preserves only published error-free coverage" {
    const a = std.testing.allocator;
    const published = "{\"route_type\":\"pdf\",\"generation\":7,\"merge_plan\":{\"status\":\"converged\"},\"ocr_failed_count\":0}";
    const view = try snapshot(a, published);
    try std.testing.expect(view.complete());
    try std.testing.expectEqual(@as(u64, 7), view.generation);
    try std.testing.expect(try isComplete(a, published));
    inline for (.{ "{}", "{\"route_type\":\"pdf\",\"merge_plan\":{\"status\":\"pending\"}}", "{\"route_type\":\"pdf\",\"merge_plan\":{\"status\":\"converged\"},\"ocr_failed_count\":1}", "{\"route_type\":\"pdf\",\"merge_plan\":{\"status\":\"converged\"},\"incomplete_unit_count\":1}" }) |manifest|
        try std.testing.expect(!try isComplete(a, manifest));
    try std.testing.expectError(error.InvalidDocumentExtractionManifest, snapshot(a, "{\"generation\":-1}"));
}

test "completion header skips large retained payloads" {
    const a = std.testing.allocator;
    const retained = try a.alloc(u8, 512 * 1024);
    defer a.free(retained);
    @memset(retained, 'x');
    const raw = try std.fmt.allocPrint(a, "{{\"route_type\":\"pdf\",\"generation\":7,\"merge_plan\":{{\"status\":\"converged\",\"operations\":[{{\"retained_payload\":\"{s}\"}}]}},\"ocr_failed_count\":0}}", .{retained});
    defer a.free(raw);
    var memory: [8192]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&memory);
    const header = try snapshot(bounded.allocator(), raw);
    try std.testing.expect(header.complete());
    try std.testing.expectEqual(@as(u64, 7), header.generation);
}

// Only the number of retained keys and descriptors is needed for eligibility.
const ArrayLength = struct {
    len: usize = 0,

    pub fn jsonParse(_: std.mem.Allocator, source: anytype, _: std.json.ParseOptions) !@This() {
        if (try source.next() != .array_begin) return error.UnexpectedToken;
        var count: usize = 0;
        while (try source.peekNextTokenType() != .array_end) {
            try source.skipValue();
            count += 1;
        }
        _ = try source.next();
        return .{ .len = count };
    }
};

/// Retained replay needs one authenticated descriptor per published page.
pub fn repairStateMatches(a: std.mem.Allocator, state: ?[]const u8, fingerprint: []const u8, pages: u32) !bool {
    const Header = struct {
        fingerprint: []const u8 = "",
        children_pending: bool = false,
        unit_keys: ArrayLength = .{},
        unit_descriptors: []const struct { fingerprint: []const u8 = "" } = &.{},
    };
    const header = try record_reader.parseFromSlice(Header, a, state orelse return false, .{ .ignore_unknown_fields = true });
    defer header.deinit();
    const h = header.value;
    if (h.children_pending or pages == 0 or h.unit_keys.len != pages or h.unit_descriptors.len != pages or
        !std.mem.eql(u8, h.fingerprint, fingerprint)) return false;
    for (h.unit_descriptors) |unit| if (@import("document_unit_fingerprint.zig").persistedVersion(unit.fingerprint) == null) return false;
    return true;
}

pub fn repairPageCount(a: std.mem.Allocator, manifest: ?[]const u8, url: []const u8, fingerprint: []const u8) !?u32 {
    const parsed = try parseHeader(a, manifest orelse return null);
    defer parsed.deinit();
    return repairPageCountFromHeader(&parsed.value, url, fingerprint);
}

pub fn repairPageCountFromHeader(h: *const ManifestHeader, url: []const u8, fingerprint: []const u8) ?u32 {
    const merged = if (h.merge_plan orelse h.merge) |plan| plan.status else h.merge_status;
    if (h.merge_status) |status| if (!std.mem.eql(u8, status, "converged")) return null;
    if (!std.mem.eql(u8, h.route_type orelse "", "pdf") or
        !std.mem.eql(u8, merged orelse "", "converged") or h.last_error != null or
        !std.mem.eql(u8, h.source_url, url) or !std.mem.eql(u8, h.source_fingerprint, fingerprint)) return null;
    return std.math.cast(u32, h.unit_count);
}

test "page repair admits a converged PDF with failed OCR using the stored merge plan" {
    const a = std.testing.allocator;
    const manifest =
        \\{"source_url":"gs://test/file","source_fingerprint":"rev","route_type":"pdf","unit_count":2,"ocr_failed_count":2,"merge_plan":{"status":"converged"}}
    ;
    try std.testing.expectEqual(@as(?u32, 2), try repairPageCount(a, manifest, "gs://test/file", "rev"));
    try std.testing.expectEqual(@as(?u32, null), try repairPageCount(a, manifest, "gs://test/file", "old"));
    try std.testing.expect(!try repairStateMatches(a, "{\"fingerprint\":\"rev\",\"unit_keys\":[\"p\"]}", "rev", 1));
    const pending = try std.mem.replaceOwned(u8, a, manifest, "converged", "in_progress");
    defer a.free(pending);
    try std.testing.expectEqual(@as(?u32, null), try repairPageCount(a, pending, "gs://test/file", "rev"));
}

/// Replay a completed pre-table generation through ordinary, fenced publication.
/// Source identity includes both the file and the extraction recipe.
pub fn retainedOcrRoute(a: std.mem.Allocator, state: ?[]const u8, manifest: ?[]const u8, fingerprint: []const u8) !?[]const u8 {
    const bytes = state orelse return null;
    const Header = struct {
        fingerprint: []const u8 = "",
        chunk_unit_fingerprint_version: u32 = 0,
        children_pending: bool = false,
        unit_keys: ArrayLength = .{},
        unit_descriptors: ArrayLength = .{},
    };
    const stored = record_reader.parseFromSlice(Header, a, bytes, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return null,
    };
    defer stored.deinit();
    const meta = stored.value;
    if (meta.children_pending or !std.mem.eql(u8, meta.fingerprint, fingerprint) or
        (meta.chunk_unit_fingerprint_version != 5 and meta.chunk_unit_fingerprint_version != 6) or
        meta.unit_keys.len == 0 or meta.unit_keys.len != meta.unit_descriptors.len) return null;
    const summary = manifest orelse return null;
    const header = try parseHeader(a, summary);
    defer header.deinit();
    if (header.value.state() != .complete or
        (header.value.source_fingerprint.len != 0 and !std.mem.eql(u8, header.value.source_fingerprint, fingerprint))) return null;
    const route = header.value.route_type orelse return null;
    for ([_][]const u8{ "pdf", "image", "ocr" }) |supported|
        if (std.mem.eql(u8, supported, route)) return supported;
    return null;
}

test "retained OCR backfill requires complete matching pre-table state" {
    const a = std.testing.allocator;
    const state =
        \\{"fingerprint":"file-and-recipe","chunk_unit_fingerprint_version":6,"unit_keys":["p"],"unit_descriptors":[{"key":"p","fingerprint":"f"}]}
    ;
    const manifest =
        \\{"route_type":"pdf","merge_status":"converged","generation":1}
    ;
    try std.testing.expectEqualStrings("pdf", (try retainedOcrRoute(a, state, manifest, "file-and-recipe")).?);
    const pending = try std.mem.replaceOwned(u8, a, state, "\"fingerprint\"", "\"children_pending\":true,\"fingerprint\"");
    defer a.free(pending);
    try std.testing.expect(try retainedOcrRoute(a, pending, manifest, "file-and-recipe") == null);
    try std.testing.expect(try retainedOcrRoute(a, state, manifest, "changed-source") == null);
    try std.testing.expect(try retainedOcrRoute(a, state, "{}", "file-and-recipe") == null);
}

test "retry reporting preserves the selected retryable failure independently of terminal windows" {
    const a = std.testing.allocator;
    const mixed = try inspect(a,
        \\{"ocr_failure_details":[{"retryable":false,"error_message":"ocr_text failed: RenderedPageOutputTooLarge; inspect render policy"},{"retryable":true,"error_message":"ocr_text failed: RenderWorkerMemoryLimitExceeded"}]}
    );
    try std.testing.expectEqual(error.RenderWorkerMemoryLimitExceeded, mixed.retry_error);
    const unsampled = try inspect(a,
        \\{"retryable_incomplete_unit_count":1,"retryable_unit_error":"RemoteCapabilitySelectorAbsent"}
    );
    try std.testing.expectEqual(error.RemoteCapabilitySelectorAbsent, unsampled.retry_error);
    try std.testing.expectEqualStrings("ReadOutputTruncated", unitFailureCode("ocr_text failed: ReadOutputTruncated; detail: retry"));
    try std.testing.expectEqual(error.ReadTransientFailure, retryErrorForName("OutOfMemory"));
}

test "incomplete PDF resume requires a complete terminal inventory and unchanged policy for reuse" {
    const a = std.testing.allocator;
    const base =
        \\{"generation":3,"source_fingerprint":"paper","route_type":"pdf","merge_status":"converged","incomplete_unit_count":1,"ocr_failed_count":1,"ocr_failure_details":[{"error_code":"ReadOutputTruncated","retryable":false}],"execution":{"regions":2,"tokens":4000}}
    ;
    const same = "{\"tokens\":4000,\"regions\":2}";
    try std.testing.expect(try reusableForUnchangedSource(a, base, "paper", same));
    for ([_][]const u8{ "DocumentUnresolved", "InvalidVisualDescription" }) |code| {
        const failed = try std.mem.replaceOwned(u8, a, base, "ReadOutputTruncated", code);
        defer a.free(failed);
        try std.testing.expect(try reusableForUnchangedSource(a, failed, "paper", same));
        try std.testing.expectEqual(PublicationState.failed, try publicationState(a, failed));
        try std.testing.expect(!try reusableForUnchangedSource(a, failed, "paper", "{}"));
        try std.testing.expect(!try reusableForUnchangedSource(a, failed, "paper", null));
        const unknown = try std.mem.replaceOwned(u8, a, failed, "false", "null");
        defer a.free(unknown);
        try std.testing.expect(!try reusableForUnchangedSource(a, unknown, "paper", same));
        const transient = try std.mem.replaceOwned(u8, a, failed, "false", "true");
        defer a.free(transient);
        try std.testing.expect(!try reusableForUnchangedSource(a, transient, "paper", same));
    }
    const oversized = try std.mem.replaceOwned(u8, a, base, "ReadOutputTruncated", "RenderedPageOutputTooLarge");
    defer a.free(oversized);
    try std.testing.expect(try reusableForUnchangedSource(a, oversized, "paper", same));
    try std.testing.expect(!try reusableForUnchangedSource(a, oversized, "paper", "{}"));
    try std.testing.expect(!try reusableForUnchangedSource(a, base, "new-paper", same));
    try std.testing.expect(!try reusableForUnchangedSource(a, base, "paper", "{}"));
    try std.testing.expect(!try reusableForUnchangedSource(a, base, "paper", null));
    try std.testing.expect(!try reusableForUnchangedSource(a, "{\"route_type\":\"error\",\"last_error\":\"fetch failed\"}", "paper", same));
    try std.testing.expect(!try reusableForUnchangedSource(a, "{\"route_type\":\"pdf\",\"merge_status\":\"failed\"}", "paper", same));
    for ([_][2][]const u8{
        .{ "converged", "pending" },
        .{ "false", "true" },
        .{ "ReadOutputTruncated", "ReadTransientFailure" },
        .{ "\"ocr_failed_count\":1", "\"ocr_failed_count\":33" },
    }) |case| {
        const changed = try std.mem.replaceOwned(u8, a, base, case[0], case[1]);
        defer a.free(changed);
        try std.testing.expect(!try reusableForUnchangedSource(a, changed, "paper", same));
    }
}

/// Validate the manifest identity before trusting its saved unit and chunk
/// counts for receipt recovery or a new child producer.
pub fn receiptCounts(h: *const ManifestHeader, doc: []const u8, artifact: []const u8, fingerprint: []const u8) ?struct { units: u32, chunks: usize } {
    if (h.state() != .complete or h.generation == 0 or
        !std.mem.eql(u8, h._parent_doc_key, doc) or !std.mem.eql(u8, h._artifact_name, artifact) or
        fingerprint.len == 0 or !std.mem.eql(u8, h.source_fingerprint, fingerprint)) return null;
    return .{ .units = std.math.cast(u32, h.unit_count) orelse return null, .chunks = std.math.cast(usize, h.chunk_count) orelse return null };
}

/// Rebinding is only safe when the published manifest already attests to
/// these exact bytes. A stable locator or metadata fingerprint is insufficient.
pub fn canRepairPageDigests(a: std.mem.Allocator, manifest: []const u8, doc: []const u8, artifact: []const u8, url: []const u8, fingerprint: []const u8, digest: *const [64]u8) !bool {
    var parsed = try parseHeader(a, manifest);
    defer parsed.deinit();
    const h = parsed.value;
    return h.state() == .complete and h.generation > 0 and h.unit_count > 0 and h.ocr_attempted_count != null and
        std.mem.eql(u8, h.route_type orelse "", "pdf") and std.mem.eql(u8, h.pdf_sha256 orelse return false, digest) and
        std.mem.eql(u8, h._parent_doc_key, doc) and std.mem.eql(u8, h._artifact_name, artifact) and std.mem.eql(u8, h.source_url, url) and
        fingerprint.len != 0 and std.mem.eql(u8, h.source_fingerprint, fingerprint);
}

/// A failed merge or an inspection timeout with no attempted pages is
/// never a stable source of prior OCR output.
pub fn canResumePdf(a: std.mem.Allocator, manifest: []const u8, fingerprint: []const u8) !bool {
    var parsed = try parseHeader(a, manifest);
    defer parsed.deinit();
    const m = parsed.value;
    return (m.ocr_failed_count > 0 or (m.ocr_attempted_count orelse 0) > 0) and m.generation > 0 and m.mergeState() == .complete and
        std.mem.eql(u8, m.route_type orelse "", "pdf") and std.mem.eql(u8, m.source_fingerprint, fingerprint);
}

test "index repair retains successful OCR on a complete publication" {
    const a = std.testing.allocator;
    const manifest =
        \\{"route_type":"pdf","generation":2,"source_fingerprint":"source","merge_status":"converged","ocr_attempted_count":3,"ocr_failed_count":0,"unit_count":3,"chunk_count":3}
    ;
    try std.testing.expectEqual(@as(?u64, 3), (try snapshot(a, manifest)).retained_ocr);
    try std.testing.expect(try canResumePdf(a, manifest, "source"));
    try std.testing.expect(!try canResumePdf(a, manifest, "other"));
}

test "incomplete PDF resume requires converged merge with OCR attempts" {
    const timeout =
        \\{"route_type":"pdf","merge_status":"failed","ocr_attempted_count":0}
    ;
    const partial =
        \\{"generation":1,"source_fingerprint":"source","route_type":"pdf","merge_status":"converged","ocr_failed_count":1,"incomplete_unit_count":1}
    ;
    const a = std.testing.allocator;
    try std.testing.expect((try snapshot(a, timeout)).state == .failed);
    const digest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    try std.testing.expect(!try canResumePdf(a, timeout, "source"));
    try std.testing.expect(try canResumePdf(a, partial, "source"));
    try std.testing.expect(!try canResumePdf(a, partial, "changed"));
    const bound = partial[0 .. partial.len - 1] ++ ",\"pdf_sha256\":\"" ++ digest ++ "\"}";
    const stored = try snapshot(a, bound);
    try std.testing.expect(stored.matchesPdf(digest));
    try std.testing.expect(!stored.matchesPdf("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"));
    try std.testing.expect((try snapshot(a, partial)).matchesPdf(digest));
    try std.testing.expectError(error.InvalidDocumentExtractionManifest, snapshot(a, "{\"pdf_sha256\":\"bad\"}"));
}

test "incomplete PDF resume identifies previously successful pages independently of failure samples" {
    const a = std.testing.allocator;
    const prefix = "{\"route_type\":\"pdf\",\"merge_status\":\"converged\",\"ocr_failed_count\":4";
    try std.testing.expectEqual(@as(?u64, 2), (try snapshot(a, prefix ++ ",\"ocr_attempted_count\":6}")).retained_ocr);
    try std.testing.expectEqual(@as(?u64, 0), (try snapshot(a, prefix ++ ",\"ocr_attempted_count\":4}")).retained_ocr);
    try std.testing.expect((try snapshot(a, prefix ++ "}")).retained_ocr == null);
    try std.testing.expect((try snapshot(a, prefix ++ ",\"ocr_attempted_count\":2}")).retained_ocr == null);
}

pub fn permitsRegionRecovery(warning: []const u8) bool {
    const code = unitFailureCode(warning);
    return std.mem.eql(u8, code, "ReadOutputTruncated") or std.mem.eql(u8, code, "DocumentUnresolved");
}

test "incomplete PDF resume restricts crop recovery to output failures" {
    try std.testing.expect(permitsRegionRecovery("ocr_text failed: DocumentUnresolved; inspect page"));
    try std.testing.expect(permitsRegionRecovery("ReadOutputTruncated"));
    try std.testing.expect(!permitsRegionRecovery("ReadTransientFailure"));
    try std.testing.expect(!permitsRegionRecovery("ReadOutputTruncatedOther"));
}

test "content aware OCR replays the review selection policy of the published generation" {
    const legacy = try snapshot(std.testing.allocator, "{}");
    try std.testing.expectEqual(1, legacy.review_selection_version);
    const current = try snapshot(std.testing.allocator,
        \\{"review_selection_version":2,"merge_status":"converged","route_type":"pdf","ocr_attempted_count":3,"quality_counts":{"version":1,"needs_review":3,"retryable_pages":1,"by_reason":[1,0,0,0,0,0,0,0]}}
    );
    try std.testing.expectEqual(2, current.review_selection_version);
    try std.testing.expectEqual(1, current.review_pages);
    try std.testing.expectEqual(3, current.quality.needs_review);
    const future = try snapshot(std.testing.allocator,
        \\{"review_selection_version":3,"merge_status":"converged","route_type":"pdf","ocr_attempted_count":1,"quality_counts":{"version":1,"needs_review":1,"retryable_pages":1,"by_reason":[1,0,0,0,0,0,0,0]}}
    );
    try std.testing.expect(future.complete() and !future.quality_known);
    try std.testing.expectEqual(0, future.review_pages);
    try std.testing.expectEqual(0, future.quality.selected(0));
}

test "OCR resume rejects inconsistent review histograms before computing reuse" {
    try std.testing.expectError(error.InvalidDocumentExtractionManifest, snapshot(std.testing.allocator,
        \\{"quality_counts":{"version":1,"needs_review":1,"retryable_pages":1,"by_reason":[1,1,0,0,0,0,0,0]}}
    ));
}

test "content aware OCR digest repair requires sealed matching page evidence" {
    const a = std.testing.allocator;
    const digest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const base =
        \\{"_parent_doc_key":"d","_artifact_name":"p","source_url":"u","source_fingerprint":"f","generation":4,"route_type":"pdf","unit_count":2,"ocr_attempted_count":2,"merge_status":"converged"
    ;
    const manifest = base ++ ",\"pdf_sha256\":\"" ++ digest ++ "\"}";
    try std.testing.expect((try snapshot(a, manifest)).canRepairDigests());
    try std.testing.expect(try canRepairPageDigests(a, manifest, "d", "p", "u", "f", digest));
    try std.testing.expect(!try canRepairPageDigests(a, manifest, "d", "p", "u", "g", digest));
    try std.testing.expect(!try canRepairPageDigests(a, manifest, "d", "p", "u", "f", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"));
    try std.testing.expect(!try canRepairPageDigests(a, manifest, "d", "wrong", "u", "f", digest));
    try std.testing.expect(!(try snapshot(a, base ++ "}")).canRepairDigests());
    try std.testing.expect(!(try snapshot(a, base ++ ",\"ocr_failed_count\":1}")).canRepairDigests());
}

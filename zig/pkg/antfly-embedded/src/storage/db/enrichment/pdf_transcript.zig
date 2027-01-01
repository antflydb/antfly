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

//! One compare-and-swap page replacement. The application owns the private
//! decision journal. The only public attribution is an opaque decision digest.
//! The native repair record carries the source and publication binding.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const doc = @import("document_extraction.zig");
const evidence = @import("pdf_evidence.zig");
const Allocator = std.mem.Allocator;
const invalid = error.OcrEvidenceRegression;

/// A failed page may keep exactly the same visible text when a reviewer
/// confirms the text is complete or the rest is hidden. The event binds why.
/// No diagnostic, detector output or model response can assert this by itself.
pub const Disposition = enum { corrected, obscured, redacted, complete };

pub const Edit = struct {
    disposition: ?Disposition = null,
    generation: u64,
    page: u32,
    pdf_sha256: []const u8,
    text_sha256: []const u8,
    event: []const u8,
    text: []const u8,

    // The four strings borrow from the parsed seed, just like review fragments.
    pub fn decode(value: std.json.Value, page: u32, generation: u64) !Edit {
        if (value != .object or value.object.count() != 4 + @as(usize, @intFromBool(value.object.contains("disposition"))) or page == 0 or generation == 0) return error.InvalidArtifactSeed;
        var e: Edit = undefined;
        e.disposition = if (value.object.get("disposition")) |field| blk: {
            if (field != .string) return error.InvalidArtifactSeed;
            break :blk std.meta.stringToEnum(Disposition, field.string) orelse return error.InvalidArtifactSeed;
        } else null;
        e.generation = generation;
        e.page = page;
        inline for (.{ "text", "event", "pdf_sha256", "text_sha256" }) |name| {
            const field = value.object.get(name) orelse return error.InvalidArtifactSeed;
            if (field != .string) return error.InvalidArtifactSeed;
            @field(e, name) = field.string;
        }
        if (e.text.len > 65536 or !doc.isValidSha256Hex(e.pdf_sha256) or !doc.isValidSha256Hex(e.text_sha256) or
            !doc.isValidSha256Hex(e.event) or !doc.hasMeaningfulOcrContent(e.text) or evidence.hasFigure(e.text) or
            evidence.hasImageMarkup(e.text) or std.mem.indexOf(u8, e.text, "\xef\xbf\xbd") != null) return error.InvalidArtifactSeed;
        for (e.text) |ch| if (std.ascii.isControl(ch) and ch != '\r' and ch != '\n' and ch != '\t') return error.InvalidArtifactSeed;
        return e;
    }

    pub fn acceptsManifest(e: Edit, h: *const @import("document_extraction_completion.zig").ManifestHeader) !bool {
        const snapshot = try @import("document_extraction_completion.zig").snapshotFromHeader(h);
        if (e.disposition == null) return snapshot.complete();
        // Merge convergence alone can include retryable work. The renderer
        // caps the diagnostic sample, so require the complete failed-page list.
        if (snapshot.failed_ocr == 0 or snapshot.retained_ocr == null or
            h.unsupported_reason != null or h.coverage().retryable or
            h.incomplete_unit_count != h.ocr_failed_count or
            h.ocr_failed_page_numbers.len != h.ocr_failed_count or
            h.ocr_attempted_count.? > h.unit_count) return false;
        var previous: u64 = 0;
        var found = false;
        for (h.ocr_failed_page_numbers) |n| {
            if (n <= previous or n > h.unit_count) return false;
            previous = n;
            if (n == e.page) found = true;
        }
        return found;
    }

    pub fn validatePage(e: Edit, a: Allocator, bytes: []const u8, document: []const u8, producer: []const u8, id: []const u8, url: []const u8) !void {
        var saved = try @import("document_unit_payload.zig").decodeAlloc(a, bytes, .{ .document = document, .producer = producer, .unit = id, .source_url = url });
        defer saved.deinit();
        const next = e.apply(a, saved.unit) catch |err| switch (err) {
            error.OcrEvidenceRegression => return error.ArtifactSeedNotAccepted,
            else => return err,
        };
        a.free(next.ocr_output_quality.?);
    }

    pub fn alreadyApplied(e: Edit, a: Allocator, unit: doc.Unit) !bool {
        if (!std.mem.eql(u8, unit.method, "reviewed_transcript") or unit.page_number != e.page or !std.mem.eql(u8, unit.text, e.text) or
            !std.mem.eql(u8, unit.source_sha256 orelse return false, e.pdf_sha256)) return false;
        const receipt = try record_reader.parseFromSlice(struct { correction: struct { event: []const u8, generation: u64, text_sha256: []const u8 } }, a, unit.ocr_output_quality orelse return false, .{});
        defer receipt.deinit();
        const c = receipt.value.correction;
        return c.generation == e.generation and std.mem.eql(u8, c.event, e.event) and std.mem.eql(u8, c.text_sha256, e.text_sha256);
    }

    // Resolve the stored page, never an empty slot, a failed extraction
    // or generated content. A reviewed page retains its original attempt bit.
    fn editableNativePage(page: doc.Unit) bool {
        if (page.ocr_used or page.ocr_failure_stage != null or page.ocr_failure_retryable != null or
            page.native_text_diagnostics == null or !doc.hasMeaningfulOcrContent(page.text)) return false;
        if (std.mem.eql(u8, page.method, "reviewed_transcript"))
            return std.mem.eql(u8, page.extraction_status orelse "", "completed") and page.ocr_output_quality != null;
        // Routing can explicitly retain a complete native text layer.
        // The same digest and version guards apply to that source text.
        return std.mem.eql(u8, page.method, "pdf_text") and page.native_text_quality != null and
            (page.extraction_status == null or std.mem.eql(u8, page.extraction_status.?, "skipped_covered"));
    }

    // Borrowed for immediate serialization by the ordered PDF spool.
    pub fn apply(e: Edit, a: Allocator, saved: doc.Unit) !doc.Unit {
        const old = saved.source_sha256 orelse return invalid;
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(saved.text, &digest, .{});
        if (e.page != saved.page_number or !std.mem.eql(u8, old, e.pdf_sha256) or
            !std.mem.eql(u8, e.text_sha256, &std.fmt.bytesToHex(digest, .lower)) or
            (!saved.ocr_attempted and !editableNativePage(saved)) or saved.tables_json != null) return invalid;
        const failed = std.mem.eql(u8, saved.extraction_status orelse "", "failed_ocr");
        if (failed != (e.disposition != null)) return invalid;
        if (failed and ((saved.ocr_failure_retryable orelse true) or saved.ocr_used or !std.mem.eql(u8, saved.method, "pdf_text") or
            !doc.hasMeaningfulOcrContent(saved.text))) return invalid;
        const unchanged = std.mem.eql(u8, e.text, saved.text);
        const retain = if (e.disposition) |choice| switch (choice) {
            .corrected => false,
            .obscured, .redacted, .complete => true,
        } else false;
        if (unchanged != retain) return invalid;
        if (@hasField(doc.Unit, "page_review") and saved.page_review != null) return invalid;
        if (evidence.nativeStamp(saved.text)) |stamp| {
            if (!std.mem.eql(u8, stamp, evidence.nativeStamp(e.text) orelse return invalid)) return invalid;
        }
        var out = saved;
        out.text = @constCast(e.text);
        out.method = @constCast("reviewed_transcript");
        out.extraction_status = @constCast("completed");
        out.ocr_used = false;
        out.reader_model = null;
        out.reader_revision = null;
        if (@hasField(doc.Unit, "reader_provenance_json")) out.reader_provenance_json = null;
        out.ocr_failure_stage = null;
        out.ocr_failure_retryable = null;
        out.grounded_page_json = null;
        out.ocr_confidence = null;
        out.ocr_bbox = null;
        out.text_regions = &.{};
        out.text_blocks = &.{};
        out.extraction_warning = null;
        out.ocr_recovery = null;
        out.ocr_output_quality = try std.json.Stringify.valueAlloc(a, .{ .correction = .{
            .event = e.event,
            .generation = e.generation,
            .text_sha256 = e.text_sha256,
        } }, .{});
        return out;
    }
};

test "content aware OCR publishes only bound corrections and clears displaced spans" {
    const a = std.testing.allocator;
    const sha: [64]u8 = @splat('a');
    const prior = "EFTA00000123";
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(prior, &digest, .{});
    const e = Edit{ .generation = 9007199254740993, .page = 1, .pdf_sha256 = &sha, .text_sha256 = &std.fmt.bytesToHex(digest, .lower), .event = &sha, .text = "Sign\n" ++ prior };
    const json = try std.json.Stringify.valueAlloc(a, .{ .text = e.text, .pdf_sha256 = e.pdf_sha256, .text_sha256 = e.text_sha256, .event = e.event }, .{});
    defer a.free(json);
    const value = try std.json.parseFromSlice(std.json.Value, a, json, .{});
    defer value.deinit();
    const parsed = try Edit.decode(value.value, 1, e.generation);
    try std.testing.expectError(error.InvalidArtifactSeed, Edit.decode(value.value, 0, e.generation));
    var saved = doc.Unit{ .page_number = 1, .unit_type = @constCast("page"), .unit_id = @constCast("page:1"), .method = @constCast("ocr_text"), .source_sha256 = @constCast(&sha), .text = @constCast(prior), .ocr_attempted = true, .ocr_used = true, .ocr_confidence = 0.9, .reader_model = @constCast("reader") };
    const out = try parsed.apply(a, saved);
    defer a.free(out.ocr_output_quality.?);
    try std.testing.expectEqualStrings(e.text, out.text);
    try std.testing.expect(out.reader_model == null and out.ocr_confidence == null and !out.ocr_used);
    try std.testing.expectEqualStrings("reviewed_transcript", doc.pageQuality(out).reasons[0]);
    try std.testing.expect(doc.pageTasks(out).?.ocr == .partial);
    var stale = e;
    stale.text = "Sign\nEFTA00000124";
    try std.testing.expectError(invalid, stale.apply(a, saved));
    saved.page_number = 2;
    try std.testing.expectError(invalid, e.apply(a, saved));
    saved.page_number = 1;
    saved.ocr_attempted = false;
    saved.ocr_used = false;
    try std.testing.expectError(invalid, e.apply(a, saved));
    saved.method = @constCast("pdf_text");
    saved.native_text_quality = std.mem.zeroes(doc.TextQuality);
    saved.native_text_diagnostics = .{ .source_run_count = 106, .invisible_runs = 105, .has_nontext_visual = true, .semantic_coverage = .partial, .glyph_mappings = .{ .fallback = 655 } };
    const quality = doc.pageQuality(saved);
    try std.testing.expectEqualStrings("unverified_text_layer", quality.reasons[0]);
    try std.testing.expect(quality.reviewReason(saved, 2) == null);
    try std.testing.expect(doc.pageTasks(saved).?.ocr == .not_applicable);
    const native = try e.apply(a, saved);
    defer a.free(native.ocr_output_quality.?);
    try std.testing.expect(!native.ocr_attempted and doc.pageTasks(native).?.ocr == .not_applicable);
    try std.testing.expect(Edit.editableNativePage(native));
    saved.extraction_status = @constCast("skipped_covered");
    saved.ocr_output_quality = @constCast("{\"comparison_disagreement\":true}");
    try std.testing.expect(doc.pageQuality(saved).status == .needs_review);
    const covered = try e.apply(a, saved);
    defer a.free(covered.ocr_output_quality.?);
    try std.testing.expect(!covered.ocr_attempted and doc.pageTasks(covered).?.ocr == .not_applicable);
    saved.extraction_status = @constCast("skipped_blank");
    try std.testing.expectError(invalid, e.apply(a, saved));
    saved.extraction_status = null;
    saved.ocr_output_quality = null;
    saved.native_text_diagnostics.?.invisible_runs = 2;
    try std.testing.expect(doc.pageQuality(saved).status != .needs_review);
    saved.native_text_diagnostics.?.invisible_runs = 105;
    saved.native_text_diagnostics.?.glyph_mappings.?.direct = 1;
    try std.testing.expectEqualStrings("unverified_text_layer", doc.pageQuality(saved).reasons[0]);
    saved.native_text_diagnostics.?.glyph_mappings.?.direct = 800;
    try std.testing.expect(doc.pageQuality(saved).status != .needs_review);
    saved.text = @constCast("different");
    try std.testing.expectError(invalid, e.apply(a, saved));
}

test "content aware OCR failed page disposition is explicit and preserves obscured evidence" {
    const a = std.testing.allocator;
    const sha: [64]u8 = @splat('a');
    const prior = "EFTA00000123";
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(prior, &digest, .{});
    var e = Edit{ .generation = 1, .page = 1, .pdf_sha256 = &sha, .text_sha256 = &std.fmt.bytesToHex(digest, .lower), .event = &sha, .text = prior };
    var page = doc.Unit{ .page_number = 1, .unit_type = @constCast("page"), .unit_id = @constCast("page:1"), .method = @constCast("pdf_text"), .source_sha256 = @constCast(&sha), .text = @constCast(prior), .ocr_attempted = true, .extraction_status = @constCast("failed_ocr"), .ocr_failure_stage = @constCast("read"), .ocr_failure_retryable = false };
    try std.testing.expectError(invalid, e.apply(a, page));
    e.disposition = .obscured;
    var h = @import("document_extraction_completion.zig").ManifestHeader{
        .unit_count = 2,
        .merge_status = "converged",
        .route_type = "pdf",
        .ocr_attempted_count = 2,
        .incomplete_unit_count = 1,
        .ocr_failed_count = 1,
        .ocr_failed_page_numbers = &.{1},
    };
    try std.testing.expect(try e.acceptsManifest(&h));
    h.retryable_incomplete_unit_count = 1;
    try std.testing.expect(!try e.acceptsManifest(&h));
    h.retryable_incomplete_unit_count = 0;
    h.ocr_failed_page_numbers = &.{2};
    try std.testing.expect(!try e.acceptsManifest(&h));
    h.ocr_failed_page_numbers = &.{};
    try std.testing.expect(!try e.acceptsManifest(&h));
    page.ocr_failure_retryable = true;
    try std.testing.expectError(invalid, e.apply(a, page));
    page.ocr_failure_retryable = false;
    const copy = try e.apply(a, page);
    defer a.free(copy.ocr_output_quality.?);
    try std.testing.expect(!copy.ocr_used and copy.ocr_failure_stage == null and copy.ocr_failure_retryable == null);
    try std.testing.expectEqualStrings(prior, copy.text);
    try std.testing.expect(try e.alreadyApplied(a, copy));
    try std.testing.expectError(invalid, e.apply(a, copy));
    e.text = "Recovered line\n" ++ prior;
    try std.testing.expectError(invalid, e.apply(a, page));
    e.disposition = .complete;
    try std.testing.expectError(invalid, e.apply(a, page));
    var retained = e;
    retained.text = prior;
    const confirmed = try retained.apply(a, page);
    defer a.free(confirmed.ocr_output_quality.?);
    try std.testing.expectEqualStrings(prior, confirmed.text);
    try std.testing.expect(try retained.alreadyApplied(a, confirmed));
    e.disposition = .corrected;
    const fixed = try e.apply(a, page);
    defer a.free(fixed.ocr_output_quality.?);
    try std.testing.expectEqualStrings(e.text, fixed.text);
    page.extraction_status = @constCast("completed");
    try std.testing.expectError(invalid, e.apply(a, page));
}

test "content aware OCR retained hidden layer requires review even after reading a scan" {
    var page = doc.Unit{
        .unit_id = &.{},
        .unit_type = @constCast("page"),
        .page_number = 1,
        .method = @constCast("pdf_text"),
        .text = @constCast("---....,.,\nAB12345678"),
        .native_text_quality = .{},
        .native_text_diagnostics = .{ .source_run_count = 2, .invisible_runs = 1, .has_nontext_visual = true, .semantic_coverage = .partial, .glyph_mappings = .{ .fallback = 22 } },
        .extraction_status = @constCast("skipped_covered"),
    };
    try std.testing.expectEqualStrings("unverified_text_layer", doc.pageQuality(page).reasons[0]);
    try std.testing.expect(doc.pageTasks(page).?.ocr == .not_applicable);
    page.ocr_attempted = true;
    page.extraction_status = @constCast("completed_embedded_preferred");
    page.ocr_output_quality = @constCast("{}");
    const quality = doc.pageQuality(page);
    try std.testing.expectEqualStrings("unverified_text_layer", quality.reasons[0]);
    try std.testing.expect(quality.reviewReason(page, 2) == null);
    try std.testing.expect(doc.pageTasks(page).?.ocr == .partial);

    page.text = @constCast("AB12345678");
    try std.testing.expectEqualStrings("footer_only", doc.pageQuality(page).reasons[0]);
    page.text = @constCast("Legible evidence on the scan");
    page.method = @constCast("ocr_text");
    page.ocr_used = true;
    page.extraction_status = @constCast("completed");
    try std.testing.expect(doc.pageQuality(page).status == .accepted);
    try std.testing.expect(doc.pageTasks(page).?.ocr == .completed);
    page.ocr_used = false;
    page.method = @constCast("pdf_text");
    page.extraction_status = @constCast("failed_ocr");
    try std.testing.expect(doc.pageQuality(page).status == .failed);
}

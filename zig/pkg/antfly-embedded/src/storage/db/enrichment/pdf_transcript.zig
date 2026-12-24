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
const doc = @import("document_extraction.zig");
const evidence = @import("pdf_evidence.zig");
const Allocator = std.mem.Allocator;
const invalid = error.OcrEvidenceRegression;

pub const Edit = struct {
    generation: u64,
    page: u32,
    pdf_sha256: []const u8,
    text_sha256: []const u8,
    event: []const u8,
    text: []const u8,

    // The four strings borrow from the parsed seed, just like review fragments.
    pub fn decode(value: std.json.Value, page: u32, generation: u64) !Edit {
        if (value != .object or value.object.count() != 4 or page == 0 or generation == 0) return error.InvalidArtifactSeed;
        var e: Edit = undefined;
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
        const receipt = try std.json.parseFromSlice(struct { correction: struct { event: []const u8, generation: u64, text_sha256: []const u8 } }, a, unit.ocr_output_quality orelse return false, .{});
        defer receipt.deinit();
        const c = receipt.value.correction;
        return c.generation == e.generation and std.mem.eql(u8, c.event, e.event) and std.mem.eql(u8, c.text_sha256, e.text_sha256);
    }

    // Borrowed for immediate serialization by the ordered PDF spool.
    pub fn apply(e: Edit, a: Allocator, saved: doc.Unit) !doc.Unit {
        const old = saved.source_sha256 orelse return invalid;
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(saved.text, &digest, .{});
        if (e.page != saved.page_number or !std.mem.eql(u8, old, e.pdf_sha256) or
            !std.mem.eql(u8, e.text_sha256, &std.fmt.bytesToHex(digest, .lower)) or
            !saved.ocr_attempted or saved.tables_json != null or std.mem.eql(u8, e.text, saved.text)) return invalid;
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
    saved.text = @constCast("different");
    try std.testing.expectError(invalid, e.apply(a, saved));
}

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
//! The generation makes the source command a no-op after publication.
const std = @import("std");
const doc = @import("document_extraction.zig");
const evidence = @import("pdf_evidence.zig");
const Allocator = std.mem.Allocator;
const invalid = error.OcrEvidenceRegression;

pub const Edit = struct {
    artifact: []const u8,
    generation: u64,
    page: u32,
    pdf_sha256: []const u8,
    text_sha256: []const u8,
    event: []const u8,
    text: []const u8,

    pub fn pending(a: Allocator, raw: []const u8, field: []const u8, artifact: []const u8, generation: u64) !?std.json.Parsed(Edit) {
        if (field.len == 0) return null;
        // Parse the source only on opted-in producers. Copy the command,
        // never retain the JSON tree across the fetch or rendering.
        const root = try std.json.parseFromSlice(std.json.Value, a, raw, .{ .parse_numbers = false });
        defer root.deinit();
        if (root.value != .object) return invalid;
        const value = root.value.object.get(field) orelse return null;
        if (value == .null) return null;
        if (value != .object or value.object.count() != 7) return invalid;
        const text = value.object.get("text") orelse return invalid;
        if (text != .string or text.string.len > 65536) return invalid;
        const bytes = try std.json.Stringify.valueAlloc(a, value, .{});
        defer a.free(bytes);
        const parsed = std.json.parseFromSlice(Edit, a, bytes, .{ .allocate = .alloc_always }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return invalid,
        };
        errdefer parsed.deinit();
        const e = parsed.value;
        if (!std.mem.eql(u8, e.artifact, artifact) or e.generation == 0 or e.page == 0 or !doc.isValidSha256Hex(e.pdf_sha256) or
            !doc.isValidSha256Hex(e.text_sha256) or !doc.isValidSha256Hex(e.event)) return invalid;
        if (e.generation < generation) {
            parsed.deinit();
            return null;
        }
        if (e.generation != generation or !doc.hasMeaningfulOcrContent(e.text) or evidence.hasFigure(e.text)) return invalid;
        for (e.text) |ch| if (std.ascii.isControl(ch) and ch != '\r' and ch != '\n' and ch != '\t') return invalid;
        return parsed;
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
    const e = Edit{ .artifact = "units", .generation = 9007199254740993, .page = 1, .pdf_sha256 = &sha, .text_sha256 = &std.fmt.bytesToHex(digest, .lower), .event = &sha, .text = "Sign\n" ++ prior };
    const json = try std.json.Stringify.valueAlloc(a, .{ .correction = e }, .{});
    defer a.free(json);
    const parsed = (try Edit.pending(a, json, "correction", "units", e.generation)).?;
    defer parsed.deinit();
    try std.testing.expect(try Edit.pending(a, json, "correction", "units", e.generation + 1) == null);
    try std.testing.expectError(invalid, Edit.pending(a, json, "correction", "units", e.generation - 1));
    try std.testing.expectError(invalid, Edit.pending(a, json, "correction", "other", e.generation));
    var saved = doc.Unit{ .page_number = 1, .unit_type = @constCast("page"), .unit_id = @constCast("page:1"), .method = @constCast("ocr_text"), .source_sha256 = @constCast(&sha), .text = @constCast(prior), .ocr_attempted = true, .ocr_used = true, .ocr_confidence = 0.9, .reader_model = @constCast("reader") };
    const out = try parsed.value.apply(a, saved);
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

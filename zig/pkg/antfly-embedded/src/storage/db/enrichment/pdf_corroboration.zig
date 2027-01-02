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

const std = @import("std");
const record_reader = @import("antfly-json").records;
const doc = @import("document_extraction.zig");
const registry = @import("asset_producer.zig");
const readers = @import("antfly_readers");

pub const trigger = "unverified_text_layer";

pub fn suspect(d: doc.NativeTextDiagnostics) bool {
    const glyphs = d.glyph_mappings orelse return false;
    // One visible footer can tie the number of hidden runs or contribute
    // direct glyphs without validating the raster underneath.
    return d.policy == .page and d.has_nontext_visual and d.semantic_coverage == .partial and
        d.invisible_runs != 0 and d.invisible_runs >= d.source_run_count -| d.invisible_runs and
        glyphs.fallback > glyphs.direct;
}

// Spending a read solely to corroborate an incomplete native extraction
// cannot resolve the underlying problem. Ordinary fallback still applies.
pub fn eligible(d: doc.NativeTextDiagnostics) bool {
    return suspect(d) and d.extraction_complete and !d.actual_text_incomplete and
        !d.has_unrendered_annotations and !d.outline_fallback and d.outside_page_runs == 0 and d.outside_page_spans == 0 and
        d.unaligned_runs == 0 and d.unsupported_ordering_runs == 0 and d.unpositioned_spans == 0 and
        d.source_run_count == d.emitted_run_count and d.invisible_runs <= d.source_run_count and
        d.glyph_mappings.?.unresolved == 0;
}

// The reader adapter preserves per-document and region scores in
// document_json. A stronger outer score must not mask a weak inner one.
fn credible(score: f64) bool {
    return score >= 0.70 and score <= 1;
}

const CheckedConfidence = struct {
    pub fn jsonParse(a: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !@This() {
        if (try source.peekNextTokenType() != .number) return error.UnexpectedToken;
        if (!credible(try std.json.innerParse(f64, a, source, options))) return error.UnexpectedToken;
        return .{};
    }
};

const Complete = struct {
    pub fn jsonParse(a: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !@This() {
        if (!std.mem.eql(u8, try std.json.innerParse([]const u8, a, source, options), "complete")) return error.UnexpectedToken;
        return .{};
    }
};

// The frame can contain many regions. Validate each as it arrives and
// reject any evidence of substitution without materializing a second tree.
const LeafRegions = struct {
    model: ?[]const u8 = null,

    pub fn jsonParse(a: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !@This() {
        const Region = struct {
            model: ?[]const u8 = null,
            status: Complete = .{},
            origin: []const u8 = "transcription",
            findings: [0][]const u8 = .{},
            completion: Complete = .{},
            confidence: ?CheckedConfidence = null,
            response_model_mismatch: bool = false,
            validated: bool = false,
            warning: ?[]const u8 = null,
            extraction_warning: ?[]const u8 = null,
            base_reader_attribution: ?struct {} = null,
            reader_attribution: ?struct {} = null,
            reader_evidence: [0]struct {} = .{},
            children: [0]struct {} = .{},
        };
        if (try source.next() != .array_begin) return error.UnexpectedToken;
        var leaves: LeafRegions = .{};
        while (try source.peekNextTokenType() != .array_end) {
            const item = try record_reader.innerParse(Region, a, source, options);
            if (!std.mem.eql(u8, item.origin, "transcription") or item.response_model_mismatch or item.validated or item.warning != null or item.extraction_warning != null or
                item.base_reader_attribution != null or item.reader_attribution != null) return error.UnexpectedToken;
            // A region can echo a bare name or a pin. Retain the most
            // specific echo for the final comparison with the request.
            if (item.model) |model| {
                if (leaves.model) |prior| {
                    if (readers.imageModelMatches(prior, model)) continue;
                    if (!readers.imageModelMatches(model, prior)) return error.UnexpectedToken;
                }
                leaves.model = model;
            }
        }
        _ = try source.next();
        return leaves;
    }
};

// The image adapter can return standalone regions without document_json.
// Validate the borrowed outer values even when a second, serialized frame
// exists. Neither representation can override a weak or composite read.
fn credibleLeaf(value: std.json.ObjectMap, reference: []const u8) bool {
    if (value.get("model")) |v| if (v != .null and (v != .string or !readers.imageModelMatches(reference, v.string))) return false;
    for ([_][]const u8{ "completion", "status" }) |name| {
        if (value.get(name)) |v| if (v != .string or !std.mem.eql(u8, v.string, "complete")) return false;
    }
    if (value.get("confidence")) |v| switch (v) {
        .null => {},
        .integer => |score| if (!credible(@floatFromInt(score))) return false,
        .float => |score| if (!credible(score)) return false,
        else => return false,
    };
    for ([_][]const u8{ "warning", "extraction_warning", "reader_attribution", "base_reader_attribution" }) |name| {
        if (value.get(name)) |v| if (v != .null) return false;
    }
    if (value.get("origin")) |v| if (v != .string or !std.mem.eql(u8, v.string, "transcription")) return false;
    for ([_][]const u8{ "reader_evidence", "children", "findings" }) |name| {
        if (value.get(name)) |v| if (v != .array or v.array.items.len != 0) return false;
    }
    for ([_][]const u8{ "validated", "response_model_mismatch" }) |name| {
        if (value.get(name)) |v| if (v != .bool or v.bool) return false;
    }
    return true;
}

/// Managed connections send only the provider model. Use that pin for
/// response checks and retain the full route in the grounding and receipt.
pub fn readerPin(configured: []const u8) ?[]const u8 {
    if (configured.len > 512) return null;
    const route = @import("../../../common/config.zig").InferenceModelReference.parse(configured) catch return null;
    const model = if (route) |ref| ref.model else configured;
    return if (registry.immutableAntflyModel(model)) model else null;
}

// Only a complete leaf read can corroborate the native layer. A pinned
// invocation may have no document metadata. If present, that metadata must
// agree and must not attribute any range to a different or unknown reader.
pub fn completeRead(a: std.mem.Allocator, result: std.json.ObjectMap, configured: []const u8, text: []const u8) !bool {
    const reference = readerPin(configured) orelse return false;
    if (!result.contains("completion") or !credibleLeaf(result, reference)) return false;
    if (result.get("regions")) |regions| {
        if (regions != .array) return false;
        for (regions.array.items) |region| if (region != .object or !credibleLeaf(region.object, reference)) return false;
    }
    const raw = result.get("document_json") orelse return true;
    if (raw == .null) return true;
    if (raw != .string or raw.string.len > 2 * 1024 * 1024) return false;
    const Reader = struct { model: []const u8, revision: []const u8, revision_source: []const u8 };
    const Frame = struct {
        text: []const u8,
        // Legacy image results omit status. The enclosing result must
        // explicitly be complete and any reported status must agree.
        status: Complete = .{},
        completion: Complete = .{},
        origin: []const u8 = "transcription",
        findings: [0][]const u8 = .{},
        response_model_mismatch: bool = false,
        model: ?[]const u8 = null,
        validated: bool = false,
        children: [0]struct {} = .{},
        confidence: ?CheckedConfidence = null,
        warning: ?[]const u8 = null,
        extraction_warning: ?[]const u8 = null,
        reader_attribution: ?Reader = null,
        base_reader_attribution: ?struct {} = null,
        reader_evidence: [0]struct {} = .{},
        regions: LeafRegions = .{},
    };
    var parsed = record_reader.parseFromSlice(Frame, a, raw.string, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return false,
    };
    defer parsed.deinit();
    const frame = parsed.value;
    if (frame.warning != null or frame.extraction_warning != null or frame.validated or !std.mem.eql(u8, frame.text, text) or frame.base_reader_attribution != null) return false;
    if (frame.response_model_mismatch or !std.mem.eql(u8, frame.origin, "transcription")) return false;
    if (frame.model) |alias| if (!readers.imageModelMatches(reference, alias)) return false;
    if (frame.regions.model) |alias| if (!readers.imageModelMatches(reference, alias)) return false;
    const reader = frame.reader_attribution orelse return true;
    const name = if (std.mem.startsWith(u8, reference, "hf:")) reference[3..] else reference;
    const split = std.mem.lastIndexOfScalar(u8, name, '@') orelse return false;
    return (std.mem.eql(u8, reader.revision_source, "verified_installation") or std.mem.eql(u8, reader.revision_source, "configured")) and
        std.mem.eql(u8, reader.model, name[0..split]) and std.ascii.eqlIgnoreCase(reader.revision, name[split + 1 ..]);
}

pub fn requested(unit: doc.Unit) bool {
    return std.mem.eql(u8, unit.ocr_trigger_reasons orelse "", trigger);
}

// Match the whole visible reading. Do not apply these typography rules to
// frozen comparisons, code-like markup, grids or delimited data.
fn nextLine(rest: *[]const u8) ?[]const u8 {
    while (rest.*.len > 0) {
        const end = std.mem.indexOfScalar(u8, rest.*, '\n') orelse rest.*.len;
        const line = std.mem.trim(u8, rest.*[0..end], " \r");
        rest.* = rest.*[@min(end + 1, rest.*.len)..];
        if (line.len != 0) return line;
    }
    return null;
}

fn quote(a: u8, b: []const u8) bool {
    if (b.len < 3 or b[0] != 0xe2 or b[1] != 0x80) return false;
    return (a == 39 and (b[2] == 0x98 or b[2] == 0x99)) or
        (a == 34 and (b[2] == 0x9c or b[2] == 0x9d));
}

fn sameLine(a: []const u8, b: []const u8) bool {
    var x = a;
    var y = b;
    while (x.len != 0 and y.len != 0) {
        if (x[0] != y[0]) {
            if (quote(x[0], y)) {
                y = y[2..];
            } else if (quote(y[0], x)) {
                x = x[2..];
            } else return false;
        }
        x = x[1..];
        y = y[1..];
    }
    return x.len == y.len;
}

fn matches(native: []const u8, literal: []const u8) bool {
    if (std.mem.eql(u8, native, literal)) return native.len != 0;
    for ([_][]const u8{ native, literal }) |text| {
        if (std.mem.indexOfAny(u8, text, "|\t<`") != null or std.mem.indexOf(u8, text, "  ") != null) return false;
    }
    var left = native;
    var right = literal;
    var count: usize = 0;
    while (nextLine(&left)) |line| {
        if (!sameLine(line, nextLine(&right) orelse return false)) return false;
        count += 1;
    }
    return count > 0 and nextLine(&right) == null;
}

fn digest(bytes: []const u8) [64]u8 {
    var hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &hash, .{});
    return std.fmt.bytesToHex(hash, .lower);
}

// The unit fingerprint already seals the PDF, page geometry, literal text,
// grounding and this receipt. Do not publish a second transcript or replace
// native citation spans with coordinates from the generated reading.
const Receipt = struct {
    version: u8,
    page: u32,
    pdf_sha256: []const u8,
    text_sha256: []const u8,
    reading_sha256: []const u8,
    grounding_sha256: []const u8,
    reader: []const u8,
};

fn intact(unit: doc.Unit) bool {
    if (!requested(unit) or unit.page_number == null or unit.page_number.? == 0 or
        !std.mem.eql(u8, unit.unit_type, "page") or !doc.validRecoveryGeometry(unit) or
        !eligible(unit.native_text_diagnostics orelse return false) or
        !doc.isValidSha256Hex(unit.source_sha256 orelse return false) or
        unit.extraction_warning != null or unit.ocr_failure_stage != null or unit.ocr_recovery != null or
        unit.grounded_page_json == null or unit.grounded_page_json.?.len > 2 * 1024 * 1024 or
        doc.hasRejectedVisual(unit) or doc.hasUncoveredDetection(unit) or doc.hasGroundedCandidate(unit) or
        (unit.ocr_rendered_width orelse 0) == 0 or
        (unit.ocr_rendered_height orelse 0) == 0 or (unit.ocr_effective_render_dpi orelse 0) == 0 or
        unit.tables_json != null or (@hasField(doc.Unit, "page_review") and unit.page_review != null)) return false;
    return true;
}

pub fn record(a: std.mem.Allocator, unit: doc.Unit, reader: []const u8, literal: []const u8, base: []const u8) !?[]u8 {
    if (!intact(unit) or readerPin(reader) == null or
        !doc.hasMeaningfulOcrContent(literal) or @import("pdf_evidence.zig").hasImageMarkup(literal) or
        !matches(unit.text, literal)) return null;
    const text_hash = digest(unit.text);
    const reading_hash = digest(literal);
    const grounding_hash = digest(unit.grounded_page_json.?);
    const receipt = Receipt{
        .version = 1,
        .reader = reader,
        .page = unit.page_number.?,
        .pdf_sha256 = unit.source_sha256.?,
        .text_sha256 = &text_hash,
        .reading_sha256 = &reading_hash,
        .grounding_sha256 = &grounding_hash,
    };
    const raw = try std.json.Stringify.valueAlloc(a, receipt, .{});
    defer a.free(raw);
    return try std.mem.concat(a, u8, &.{ base[0 .. base.len - 1], ",\"embedded_text_proof\":", raw, "}" });
}

// A digest binds the bytes of the saved frame, but not the reader or
// dimensions on the surrounding receipt and unit. Check those bindings
// independently. Skip generated content and detection arrays in place.
fn matchesFrame(unit: doc.Unit, reader: []const u8) bool {
    const Frame = struct {
        version: u8,
        width: u32,
        height: u32,
        reader: []const u8,
        recovery_reader: []const u8 = "",
        rejected_visual: bool = false,
        missing: [0][4]f64 = .{},
        ambiguous_table: [0]u16 = .{},
        candidates: [0]struct {} = .{},
    };
    var storage: [2048]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&storage);
    const frame = record_reader.parseFromSliceLeaky(Frame, bounded.allocator(), unit.grounded_page_json.?, .{ .ignore_unknown_fields = true }) catch return false;
    return frame.version == 1 and !frame.rejected_visual and frame.recovery_reader.len == 0 and
        frame.width == unit.ocr_rendered_width.? and frame.height == unit.ocr_rendered_height.? and
        std.mem.eql(u8, frame.reader, reader);
}

pub fn confirmed(unit: doc.Unit) bool {
    if (!unit.ocr_attempted or unit.ocr_used or !std.mem.eql(u8, unit.method, "pdf_text") or !intact(unit) or
        !std.mem.eql(u8, unit.extraction_status orelse "", "completed_embedded_preferred")) return false;
    const raw = unit.ocr_output_quality orelse return false;
    if (raw.len > 8192 or std.mem.indexOf(u8, raw, "\"embedded_text_proof\"") == null) return false;
    var storage: [2048]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&storage);
    const envelope = record_reader.parseFromSliceLeaky(struct { embedded_text_proof: Receipt }, bounded.allocator(), raw, .{ .ignore_unknown_fields = true }) catch return false;
    const proof = envelope.embedded_text_proof;
    return proof.version == 1 and proof.page == unit.page_number.? and readerPin(proof.reader) != null and
        std.mem.eql(u8, proof.pdf_sha256, unit.source_sha256.?) and doc.isValidSha256Hex(proof.reading_sha256) and
        std.mem.eql(u8, proof.text_sha256, &digest(unit.text)) and matchesFrame(unit, proof.reader) and
        std.mem.eql(u8, proof.grounding_sha256, &digest(unit.grounded_page_json.?));
}

test "content aware OCR corroboration keeps digits, punctuation, rows and cell boundaries" {
    try std.testing.expect(matches("Owner's \"copy\"\nSigned 21", "Owner’s “copy”\r\n\nSigned 21"));
    for ([_][2][]const u8{
        .{ "A & B", "A B" }, .{ "123", "12" },   .{ "12", "-12" }, .{ "A B", "A\nB" }, .{ "A\nB", "B\nA" }, .{ "A", "A A" },
        .{ "A  B", "A B" },  .{ "A\tB", "A B" },
        .{ "| \"x\" |", "| “x” |" },
        .{ "text", "Text" },
        .{ "A← →B", "AB" },
    }) |pair| try std.testing.expect(!matches(pair[0], pair[1]));
}

test "content aware OCR rejects ambiguous and conflicting reader identity" {
    const a = std.testing.allocator;
    const model = "org/reader@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const proof = "{\"model\":\"org/reader\",\"revision\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\",\"revision_source\":\"verified_installation\"}";
    const prefix = "{\"status\":\"complete\",\"text\":\"text\",";
    const docs = [_][]const u8{
        prefix ++ "\"reader_attribution\":" ++ proof ++ ",\"regions\":[{\"text\":\"text\",\"children\":[]}]}",
        prefix ++ "\"base_reader_attribution\":" ++ proof ++ "}",
        prefix ++ "\"regions\":[{\"validated\":true}]}",
        prefix ++ "\"regions\":[{}, {\"children\":[{}]}]}",
        prefix ++ "\"regions\":[{\"reader_attribution\":" ++ proof ++ "}]}",
        prefix ++ "\"reader_evidence\":[{}]}",
        prefix ++ "\"warning\":\"partial\"}",
        prefix ++ "\"validated\":true}",
        prefix ++ "\"children\":[{}]}",
        prefix ++ "\"response_model_mismatch\":true}",
        prefix ++ "\"regions\":[{\"response_model_mismatch\":true}]}",
        prefix ++ "\"origin\":\"interpretation\"}",
        prefix ++ "\"regions\":[{\"origin\":\"estimated\"}]}",
        prefix ++ "\"findings\":[\"partial_content\"]}",
        prefix ++ "\"model\":\"org/other\"}",
        prefix ++ "\"completion\":\"length\"}",
        prefix ++ "\"regions\":[{\"status\":\"truncated\"}]}",
        "{}",
        "invalid",
    };
    for (docs, 0..) |raw, i| {
        var envelope: std.json.ObjectMap = .empty;
        defer envelope.deinit(a);
        try envelope.put(a, "completion", .{ .string = "complete" });
        try envelope.put(a, "document_json", .{ .string = raw });
        try envelope.put(a, "response_model_mismatch", .{ .bool = true });
        try std.testing.expect(!try completeRead(a, envelope, model, "text"));
        _ = envelope.swapRemove("response_model_mismatch");
        try std.testing.expectEqual(i == 0, try completeRead(a, envelope, model, "text"));
        try std.testing.expectEqual(i == 0, try completeRead(a, envelope, "connections/vision/models/hf:" ++ model, "text"));
        try std.testing.expect(!try completeRead(a, envelope, "connections/vision/models/org/reader@bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "text"));
        try std.testing.expect(!try completeRead(a, envelope, "org/reader@bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "text"));
    }
}

test "content aware OCR refuses weak and composite standalone regions with or without a document" {
    const a = std.testing.allocator;
    const model = "org/reader@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const cases = [_][]const u8{
        "{\"confidence\":0.70,\"children\":[],\"model\":\"hf:org/reader\"}",
        "{\"model\":\"org/other\"}",
        "{\"model\":\"org/reader@bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\"}",
        "{\"origin\":\"derived\"}",
        "{\"response_model_mismatch\":true}",
        "{\"findings\":[\"not_a_transcription\"]}",
        "{\"confidence\":0.699}",
        "{\"confidence\":1.2}",
        "{\"confidence\":\"0.98\"}",
        "{\"reader_evidence\":[{}]}",
        "{\"validated\":true}",
        "{\"base_reader_attribution\":{}}",
        "{\"status\":\"truncated\"}",
        "{\"completion\":\"unresolved\"}",
        "{\"warning\":\"partial\"}",
    };
    for (cases, 0..) |item, i| {
        const raw = try std.mem.concat(a, u8, &.{ "{\"completion\":\"complete\",\"regions\":[{\"confidence\":1},", item, "]}" });
        defer a.free(raw);
        var parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(i == 0, try completeRead(a, parsed.value.object, model, "literal"));
        try parsed.value.object.put(parsed.arena.allocator(), "document_json", .{ .string = "{\"text\":\"literal\",\"status\":\"complete\",\"confidence\":1}" });
        try std.testing.expectEqual(i == 0, try completeRead(a, parsed.value.object, model, "literal"));
    }
}

test "content aware OCR checks confidence inside the serialized reader document and leaf regions" {
    const a = std.testing.allocator;
    const model = "org/reader@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const prefix = "{\"status\":\"complete\",\"text\":\"literal\",";
    var envelope: std.json.ObjectMap = .empty;
    defer envelope.deinit(a);
    try envelope.put(a, "completion", .{ .string = "complete" });
    try envelope.put(a, "confidence", .{ .float = 0.99 });
    const Case = struct { suffix: []const u8, ok: bool = false };
    for ([_]Case{
        .{ .suffix = "\"confidence\":0.7,\"regions\":[{\"confidence\":1},{\"confidence\":null}]}", .ok = true },
        .{ .suffix = "\"confidence\":null}", .ok = true },
        .{ .suffix = "\"regions\":[{\"model\":\"org/reader\"},{\"model\":\"hf:" ++ model ++ "\"}]}", .ok = true },
        .{ .suffix = "\"regions\":[{\"model\":\"org/other\"}]}" },
        .{ .suffix = "\"regions\":[{\"model\":\"org/reader\"},{\"model\":\"org/reader@bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\"}]}" },
        .{ .suffix = "\"regions\":[{\"model\":\"org/other\"},{\"model\":\"" ++ model ++ "\"}]}" },
        .{ .suffix = "\"confidence\":0.69}" },
        .{ .suffix = "\"confidence\":\"0.9\"}" },
        .{ .suffix = "\"confidence\":1.01}" },
        .{ .suffix = "\"regions\":[{\"confidence\":1},{\"confidence\":0.2}]}" },
        .{ .suffix = "\"regions\":[{\"confidence\":-1}]}" },
    }) |case| {
        const raw = try std.mem.concat(a, u8, &.{ prefix, case.suffix });
        defer a.free(raw);
        try envelope.put(a, "document_json", .{ .string = raw });
        try std.testing.expectEqual(case.ok, try completeRead(a, envelope, model, "literal"));
    }
    try envelope.put(a, "document_json", .{ .string = "{\"text\":\"literal\",\"model\":\"hf:org/reader\",\"origin\":\"transcription\",\"confidence\":0.93}" });
    try std.testing.expect(try completeRead(a, envelope, model, "literal"));
    try envelope.put(a, "document_json", .null);
    try envelope.put(a, "confidence", .{ .integer = 0 });
    try std.testing.expect(!try completeRead(a, envelope, model, "literal"));
}

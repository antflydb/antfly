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
const document_extraction = @import("document_extraction.zig");

const Allocator = std.mem.Allocator;
const Sha256 = std.crypto.hash.sha2.Sha256;

/// Persisted prefix for the canonical, injective unit-fingerprint encoding.
/// Keeping the version in the value makes payload markers self-describing and
/// lets readers distinguish them from the unversioned legacy digest.
pub const current_prefix = "duf7:";
pub const current_state_version: u8 = 7;
const current_domain = "antfly-document-unit-fingerprint-v7";

/// Ordinary units retain v7. V8 adds reader identity, v9 adds page review and
/// v10 authenticates structured reader provenance.
pub const PersistedVersion = enum { v5, v6, v7, v8, v9, v10, v11, v12 };

pub fn persistedVersion(fingerprint: []const u8) ?PersistedVersion {
    inline for (.{ PersistedVersion.v5, PersistedVersion.v6, PersistedVersion.v7, PersistedVersion.v8, PersistedVersion.v9, PersistedVersion.v10, PersistedVersion.v11, PersistedVersion.v12 }) |version| {
        const prefix = switch (version) {
            .v12 => "duf12:",
            .v11 => "duf11:",
            .v9 => "duf9:",
            .v10 => "duf10:",
            .v5 => "duf5:",
            .v6 => "duf6:",
            .v7 => current_prefix,
            .v8 => "duf8:",
        };
        if (fingerprint.len == prefix.len + Sha256.digest_length * 2 and std.mem.startsWith(u8, fingerprint, prefix) and isLowerHex(fingerprint[prefix.len..])) return version;
    }
    return null;
}

/// Read-side verification preserves the original hashed field set. A v5
/// digest cannot authenticate newly introduced rendering-policy metadata.
pub fn matchesPersistedFingerprint(alloc: Allocator, unit: document_extraction.Unit, fingerprint: []const u8) !bool {
    const version = persistedVersion(fingerprint) orelse return false;
    if (version != .v12 and version != .v11 and (version == .v10) != (unit.reader_provenance_json != null)) return false;
    if (version != .v12 and version != .v11 and version != .v10 and (version == .v9) != (unit.page_review != null)) return false;
    if ((version == .v12) != (unit.grounded_page_json != null)) return false;
    if (version != .v12 and (version == .v11) != (unit.ocr_recovery != null)) return false;
    if (version == .v5 and unit.ocr_render_policy != null) return false;
    if (version != .v8 and version != .v9 and version != .v12 and version != .v11 and version != .v10 and (unit.reader_model != null or unit.reader_revision != null)) return false;
    if ((version == .v5 or version == .v6) and unit.tables_json != null) return false;
    const computed = try fingerprintForVersionAlloc(alloc, unit, version);
    defer alloc.free(computed);
    return std.mem.eql(u8, fingerprint, computed);
}

// Adding extraction metadata is a persisted-format change: update the encoder,
// assign a new stable tag, and bump the fingerprint version deliberately.
comptime {
    if (@typeInfo(document_extraction.Unit).@"struct".field_names.len != 44) {
        @compileError("document_extraction.Unit changed; update and version document_unit_fingerprint");
    }
}

const Field = enum(u8) {
    unit_id = 1,
    unit_type = 2,
    text = 3,
    method = 4,
    source_path = 5,
    extraction_status = 6,
    source_sha256 = 7,
    byte_length = 8,
    ocr_used = 9,
    ocr_attempted = 10,
    ocr_render_dpi = 11,
    ocr_effective_render_dpi = 12,
    ocr_rendered_width = 13,
    ocr_rendered_height = 14,
    ocr_rendered_bytes = 15,
    ocr_failure_stage = 16,
    ocr_failure_retryable = 17,
    ocr_trigger_reasons = 18,
    ocr_embedded_quality = 19,
    ocr_output_quality = 20,
    ocr_confidence = 21,
    ocr_bbox = 22,
    transcript_used = 23,
    transcript_confidence = 24,
    extraction_warning = 25,
    page_number = 26,
    page_label = 27,
    page_bbox = 28,
    page_rotation = 29,
    text_regions = 30,
    char_start = 31,
    char_end = 32,
    transcript_spans = 33,
    native_text_quality = 34,
    native_text_diagnostics = 35,
    text_blocks = 36,
    ocr_render_policy = 37,
    tables = 38,
    ocr_recovery = 43,
    grounded_page = 44,
    page_review = 41,
    reader_model = 39,
    reader_revision = 40,
    reader_provenance = 42,
};

/// Computes the current document-unit fingerprint without constructing an
/// intermediate serialization. Every variable-width field is length-prefixed,
/// every optional field carries an explicit presence byte, and all scalars use
/// a fixed byte order. The result is therefore unambiguous and portable while
/// retaining one allocation for the returned persisted value.
pub fn fingerprintAlloc(alloc: Allocator, unit: document_extraction.Unit) ![]u8 {
    // Keep existing fingerprints for pages that carry no repair metadata.
    return fingerprintForVersionAlloc(alloc, unit, if (unit.grounded_page_json != null) .v12 else if (unit.ocr_recovery != null) .v11 else if (unit.reader_provenance_json != null) .v10 else if (unit.page_review != null) .v9 else if (unit.reader_model != null or unit.reader_revision != null) .v8 else .v7);
}

fn fingerprintForVersionAlloc(alloc: Allocator, unit: document_extraction.Unit, version: PersistedVersion) ![]u8 {
    var hasher = Sha256.init(.{});
    hashLengthPrefixed(&hasher, switch (version) {
        .v12 => "antfly-document-unit-fingerprint-v12",
        .v11 => "antfly-document-unit-fingerprint-v11",
        .v9 => "antfly-document-unit-fingerprint-v9",
        .v10 => "antfly-document-unit-fingerprint-v10",
        .v5 => "antfly-document-unit-fingerprint-v5",
        .v6 => "antfly-document-unit-fingerprint-v6",
        .v7 => current_domain,
        .v8 => "antfly-document-unit-fingerprint-v8",
    });
    hashTaggedBytes(&hasher, .unit_id, unit.unit_id);
    hashTaggedBytes(&hasher, .unit_type, unit.unit_type);
    hashTaggedBytes(&hasher, .text, unit.text);
    hashTaggedBytes(&hasher, .method, unit.method);
    hashTaggedOptionalBytes(&hasher, .source_path, unit.source_path);
    hashTaggedOptionalBytes(&hasher, .extraction_status, unit.extraction_status);
    hashTaggedOptionalBytes(&hasher, .source_sha256, unit.source_sha256);
    hashTaggedOptionalU64(&hasher, .byte_length, unit.byte_length);
    hashTaggedNativeTextQuality(&hasher, unit.native_text_quality);
    hashTaggedNativeTextDiagnostics(&hasher, unit.native_text_diagnostics);
    hashTaggedBool(&hasher, .ocr_used, unit.ocr_used);
    hashTaggedBool(&hasher, .ocr_attempted, unit.ocr_attempted);
    hashTaggedOptionalU16(&hasher, .ocr_render_dpi, unit.ocr_render_dpi);
    if (version != .v5) {
        hashTaggedBool(&hasher, .ocr_render_policy, unit.ocr_render_policy != null);
        if (unit.ocr_render_policy) |policy| {
            hashTaggedOptionalU16(&hasher, .ocr_render_policy, policy.version);
            hashTaggedBytes(&hasher, .ocr_render_policy, @tagName(policy.sampling));
            hashTaggedOptionalBytes(&hasher, .ocr_render_policy, if (policy.resolved_profile) |profile| @tagName(profile) else null);
            hashTaggedBytes(&hasher, .ocr_render_policy, @tagName(policy.resolution));
        }
    }
    hashTaggedOptionalU16(&hasher, .ocr_effective_render_dpi, unit.ocr_effective_render_dpi);
    hashTaggedOptionalU32(&hasher, .ocr_rendered_width, unit.ocr_rendered_width);
    hashTaggedOptionalU32(&hasher, .ocr_rendered_height, unit.ocr_rendered_height);
    hashTaggedOptionalU64(&hasher, .ocr_rendered_bytes, unit.ocr_rendered_bytes);
    hashTaggedOptionalBytes(&hasher, .ocr_failure_stage, unit.ocr_failure_stage);
    hashTaggedOptionalBool(&hasher, .ocr_failure_retryable, unit.ocr_failure_retryable);
    hashTaggedOptionalBytes(&hasher, .ocr_trigger_reasons, unit.ocr_trigger_reasons);
    hashTaggedOptionalBytes(&hasher, .ocr_embedded_quality, unit.ocr_embedded_quality);
    hashTaggedOptionalBytes(&hasher, .ocr_output_quality, unit.ocr_output_quality);
    hashTaggedOptionalF64(&hasher, .ocr_confidence, unit.ocr_confidence);
    hashTaggedOptionalBbox(&hasher, .ocr_bbox, unit.ocr_bbox);
    hashTaggedBool(&hasher, .transcript_used, unit.transcript_used);
    hashTaggedOptionalF64(&hasher, .transcript_confidence, unit.transcript_confidence);
    hashTaggedOptionalBytes(&hasher, .extraction_warning, unit.extraction_warning);
    hashTaggedOptionalU32(&hasher, .page_number, unit.page_number);
    hashTaggedOptionalBytes(&hasher, .page_label, unit.page_label);
    hashTaggedOptionalBbox(&hasher, .page_bbox, unit.page_bbox);
    hashTaggedOptionalI32(&hasher, .page_rotation, unit.page_rotation);
    hashTaggedTextRegions(&hasher, unit.text_regions);
    hashTaggedTextBlocks(&hasher, unit.text_blocks);
    if (unit.reader_model) |model| hashTaggedBytes(&hasher, .reader_model, model);
    if (unit.reader_revision) |revision| hashTaggedBytes(&hasher, .reader_revision, revision);
    if (unit.reader_provenance_json) |value| hashTaggedBytes(&hasher, .reader_provenance, value);
    if (version == .v7 or version == .v8 or version == .v9 or version == .v10 or version == .v11 or version == .v12) hashTaggedOptionalBytes(&hasher, .tables, unit.tables_json);
    if (unit.grounded_page_json) |value| hashTaggedBytes(&hasher, .grounded_page, value);
    if (unit.ocr_recovery) |pass| {
        hashTaggedBytes(&hasher, .ocr_recovery, &pass.configured_model_sha256);
        hashTaggedBytes(&hasher, .ocr_recovery, &.{pass.calls});
        hashTaggedBytes(&hasher, .ocr_recovery, @tagName(pass.route));
        hashTaggedBytes(&hasher, .ocr_recovery, @tagName(pass.outcome));
    }
    // Transcript timing retains its established tag and remains omitted when
    // absent, while the versioned domain separates this encoding from older units.
    if (unit.transcript_spans.len > 0) hashTaggedTranscriptSpans(&hasher, unit.transcript_spans);
    if (unit.page_review) |review| {
        hashTaggedBytes(&hasher, .page_review, review.reviewer);
        hashTaggedOptionalU64(&hasher, .page_review, review.source_generation);
        hashTaggedOptionalU32(&hasher, .page_review, review.base_text_bytes);
        hashTaggedOptionalU32(&hasher, .page_review, review.base_region_count);
    }
    hashTaggedOptionalU32(&hasher, .char_start, unit.char_start);
    hashTaggedOptionalU32(&hasher, .char_end, unit.char_end);

    var digest: [Sha256.digest_length]u8 = undefined;
    hasher.final(&digest);
    return try prefixedLowerHexAlloc(alloc, switch (version) {
        .v12 => "duf12:",
        .v11 => "duf11:",
        .v9 => "duf9:",
        .v10 => "duf10:",
        .v5 => "duf5:",
        .v6 => "duf6:",
        .v7 => current_prefix,
        .v8 => "duf8:",
    }, &digest);
}

/// Reproduces the unversioned fingerprint emitted before `duf2`. It is
/// intentionally available only for validating stored payloads that have no
/// fingerprint marker. New state, navigation revisions, and skip decisions
/// must use `fingerprintAlloc`.
pub fn legacyFingerprintAlloc(alloc: Allocator, unit: document_extraction.Unit) ![]u8 {
    var hasher = Sha256.init(.{});
    hasher.update(unit.unit_id);
    hasher.update(unit.unit_type);
    hasher.update(unit.text);
    hasher.update(unit.method);
    if (unit.source_path) |source_path| hasher.update(source_path);
    if (unit.extraction_status) |extraction_status| hasher.update(extraction_status);
    if (unit.source_sha256) |source_sha256| hasher.update(source_sha256);
    if (unit.byte_length) |byte_length| {
        var buf: [@sizeOf(u64)]u8 = undefined;
        std.mem.writeInt(u64, &buf, byte_length, .big);
        hasher.update(&buf);
    }
    hasher.update(if (unit.ocr_used) "ocr:1" else "ocr:0");
    hasher.update(if (unit.ocr_attempted) "ocr_attempted:1" else "ocr_attempted:0");
    if (unit.ocr_render_dpi) |dpi| {
        var buf: [@sizeOf(u16)]u8 = undefined;
        std.mem.writeInt(u16, &buf, dpi, .big);
        hasher.update(&buf);
    }
    if (unit.ocr_effective_render_dpi) |dpi| {
        var buf: [@sizeOf(u16)]u8 = undefined;
        std.mem.writeInt(u16, &buf, dpi, .big);
        hasher.update(&buf);
    }
    if (unit.ocr_rendered_width) |value| hasher.update(std.mem.asBytes(&value));
    if (unit.ocr_rendered_height) |value| hasher.update(std.mem.asBytes(&value));
    if (unit.ocr_rendered_bytes) |value| hasher.update(std.mem.asBytes(&value));
    if (unit.ocr_failure_stage) |value| hasher.update(value);
    if (unit.ocr_failure_retryable) |value| hasher.update(if (value) "ocr_failure_retryable:1" else "ocr_failure_retryable:0");
    if (unit.ocr_trigger_reasons) |value| hasher.update(value);
    if (unit.ocr_embedded_quality) |value| hasher.update(value);
    if (unit.ocr_output_quality) |value| hasher.update(value);
    if (unit.ocr_confidence) |confidence| {
        var value = confidence;
        hasher.update(std.mem.asBytes(&value));
    }
    if (unit.ocr_bbox) |bbox| for (bbox) |coord| {
        var value = coord;
        hasher.update(std.mem.asBytes(&value));
    };
    hasher.update(if (unit.transcript_used) "transcript:1" else "transcript:0");
    if (unit.transcript_confidence) |confidence| {
        var value = confidence;
        hasher.update(std.mem.asBytes(&value));
    }
    if (unit.extraction_warning) |warning| hasher.update(warning);
    if (unit.page_number) |page_number| {
        var buf: [@sizeOf(u32)]u8 = undefined;
        std.mem.writeInt(u32, &buf, page_number, .big);
        hasher.update(&buf);
    }
    if (unit.page_label) |page_label| hasher.update(page_label);
    if (unit.page_bbox) |bbox| for (bbox) |coord| {
        var value = coord;
        hasher.update(std.mem.asBytes(&value));
    };
    if (unit.page_rotation) |rotation| {
        var buf: [@sizeOf(i32)]u8 = undefined;
        std.mem.writeInt(i32, &buf, rotation, .big);
        hasher.update(&buf);
    }
    for (unit.text_regions) |region| {
        for (region.span) |span| {
            var buf: [@sizeOf(u32)]u8 = undefined;
            std.mem.writeInt(u32, &buf, span, .big);
            hasher.update(&buf);
        }
        for (region.bbox) |coord| {
            var value = coord;
            hasher.update(std.mem.asBytes(&value));
        }
    }
    if (unit.char_start) |char_start| {
        var buf: [@sizeOf(u32)]u8 = undefined;
        std.mem.writeInt(u32, &buf, char_start, .big);
        hasher.update(&buf);
    }
    if (unit.char_end) |char_end| {
        var buf: [@sizeOf(u32)]u8 = undefined;
        std.mem.writeInt(u32, &buf, char_end, .big);
        hasher.update(&buf);
    }
    var digest: [Sha256.digest_length]u8 = undefined;
    hasher.final(&digest);
    return try prefixedLowerHexAlloc(alloc, "", &digest);
}

/// Reconstructs the legacy digest from a stored unit that predates the
/// persisted `duf2:` marker. Kept in this contract module so control-side
/// projection validation does not import the physical DB implementation.
pub fn storedPayloadLegacyFingerprintAlloc(alloc: Allocator, stored: []const u8) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    var parsed = try std.json.parseFromSlice(std.json.Value, scratch, stored, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidDocumentExtractionState;
    const object = parsed.value.object;
    const provenance_value = object.get("provenance") orelse return error.InvalidDocumentExtractionState;
    if (provenance_value != .object) return error.InvalidDocumentExtractionState;
    const provenance = provenance_value.object;

    const unit = document_extraction.Unit{
        .unit_id = @constCast(try requiredString(object, "unit_id")),
        .unit_type = @constCast(try requiredString(object, "unit_type")),
        .text = @constCast(try requiredString(object, "text")),
        .method = @constCast(try requiredString(provenance, "method")),
        .source_path = if (try optionalString(object, "source_path")) |value| @constCast(value) else null,
        .extraction_status = if (try optionalString(object, "extraction_status")) |value| @constCast(value) else null,
        .source_sha256 = if (try optionalString(object, "source_sha256")) |value| @constCast(value) else null,
        .byte_length = try optionalInteger(u64, object, "byte_length"),
        .ocr_used = try requiredBool(provenance, "ocr_used"),
        .ocr_attempted = try requiredBool(object, "ocr_attempted"),
        .ocr_render_dpi = try optionalInteger(u16, object, "ocr_render_dpi"),
        .ocr_render_policy = if (object.get("ocr_render_policy")) |value| if (value == .null) null else record_reader.parseFromValueLeaky(document_extraction.RenderPolicy, scratch, value, .{}) catch return error.InvalidDocumentExtractionState else null,
        .ocr_effective_render_dpi = try optionalInteger(u16, object, "ocr_effective_render_dpi"),
        .ocr_rendered_width = try optionalInteger(u32, object, "ocr_rendered_width"),
        .ocr_rendered_height = try optionalInteger(u32, object, "ocr_rendered_height"),
        .ocr_rendered_bytes = try optionalInteger(u64, object, "ocr_rendered_bytes"),
        .reader_model = if (try optionalString(object, "reader_model")) |v| @constCast(v) else null,
        .reader_revision = if (try optionalString(object, "reader_revision")) |v| @constCast(v) else null,
        .reader_provenance_json = if (try optionalString(object, "reader_provenance_json")) |v| @constCast(v) else null,
        .ocr_failure_stage = if (try optionalString(object, "ocr_failure_stage")) |value| @constCast(value) else null,
        .ocr_failure_retryable = try optionalBool(object, "ocr_failure_retryable"),
        .ocr_trigger_reasons = if (try optionalString(object, "ocr_trigger_reasons")) |value| @constCast(value) else null,
        .ocr_embedded_quality = if (try optionalString(object, "ocr_embedded_quality")) |value| @constCast(value) else null,
        .ocr_output_quality = if (try optionalString(object, "ocr_output_quality")) |value| @constCast(value) else null,
        .ocr_confidence = try optionalFloat(object, "ocr_confidence"),
        .ocr_bbox = try optionalBbox(object, "ocr_bbox"),
        .transcript_used = try requiredBool(provenance, "transcript_used"),
        .transcript_confidence = try optionalFloat(object, "transcript_confidence"),
        .extraction_warning = if (try optionalString(object, "extraction_warning")) |value| @constCast(value) else null,
        .page_number = try optionalInteger(u32, provenance, "page_number"),
        .page_label = if (try optionalString(provenance, "page_label")) |value| @constCast(value) else null,
        .page_bbox = try optionalBbox(provenance, "page_bbox"),
        .page_rotation = try optionalInteger(i32, provenance, "page_rotation"),
        .text_regions = try textRegionsAlloc(scratch, provenance.get("text_regions")),
        .char_start = try optionalInteger(u32, provenance, "char_start"),
        .char_end = try optionalInteger(u32, provenance, "char_end"),
    };
    return try legacyFingerprintAlloc(alloc, unit);
}

fn requiredString(object: std.json.ObjectMap, name: []const u8) ![]const u8 {
    return (try optionalString(object, name)) orelse error.InvalidDocumentExtractionState;
}

fn optionalString(object: std.json.ObjectMap, name: []const u8) !?[]const u8 {
    const value = object.get(name) orelse return null;
    return switch (value) {
        .null => null,
        .string => |text| text,
        else => error.InvalidDocumentExtractionState,
    };
}

fn requiredBool(object: std.json.ObjectMap, name: []const u8) !bool {
    return (try optionalBool(object, name)) orelse error.InvalidDocumentExtractionState;
}

fn optionalBool(object: std.json.ObjectMap, name: []const u8) !?bool {
    const value = object.get(name) orelse return null;
    return switch (value) {
        .null => null,
        .bool => |boolean| boolean,
        else => error.InvalidDocumentExtractionState,
    };
}

fn optionalInteger(comptime T: type, object: std.json.ObjectMap, name: []const u8) !?T {
    const value = object.get(name) orelse return null;
    return switch (value) {
        .null => null,
        .integer => |integer| std.math.cast(T, integer) orelse error.InvalidDocumentExtractionState,
        .number_string => |text| std.fmt.parseInt(T, text, 10) catch error.InvalidDocumentExtractionState,
        else => error.InvalidDocumentExtractionState,
    };
}

fn optionalFloat(object: std.json.ObjectMap, name: []const u8) !?f64 {
    const value = object.get(name) orelse return null;
    return switch (value) {
        .null => null,
        .integer => |integer| @floatFromInt(integer),
        .float => |float| if (std.math.isFinite(float)) float else error.InvalidDocumentExtractionState,
        .number_string => |text| blk: {
            const parsed = std.fmt.parseFloat(f64, text) catch return error.InvalidDocumentExtractionState;
            if (!std.math.isFinite(parsed)) return error.InvalidDocumentExtractionState;
            break :blk parsed;
        },
        else => error.InvalidDocumentExtractionState,
    };
}

fn optionalBbox(object: std.json.ObjectMap, name: []const u8) !?[4]f64 {
    const value = object.get(name) orelse return null;
    if (value == .null) return null;
    if (value != .array or value.array.items.len != 4) return error.InvalidDocumentExtractionState;
    var bbox: [4]f64 = undefined;
    for (value.array.items, 0..) |coordinate, i| {
        bbox[i] = switch (coordinate) {
            .integer => |integer| @floatFromInt(integer),
            .float => |float| if (std.math.isFinite(float)) float else return error.InvalidDocumentExtractionState,
            .number_string => |text| std.fmt.parseFloat(f64, text) catch return error.InvalidDocumentExtractionState,
            else => return error.InvalidDocumentExtractionState,
        };
        if (!std.math.isFinite(bbox[i])) return error.InvalidDocumentExtractionState;
    }
    return bbox;
}

fn textRegionsAlloc(alloc: Allocator, value: ?std.json.Value) ![]document_extraction.TextRegion {
    const regions_value = value orelse return &.{};
    if (regions_value == .null) return &.{};
    if (regions_value != .array) return error.InvalidDocumentExtractionState;
    const regions = try alloc.alloc(document_extraction.TextRegion, regions_value.array.items.len);
    for (regions_value.array.items, 0..) |item, i| {
        if (item != .object) return error.InvalidDocumentExtractionState;
        const span_value = item.object.get("span") orelse return error.InvalidDocumentExtractionState;
        if (span_value != .array or span_value.array.items.len != 2) return error.InvalidDocumentExtractionState;
        regions[i] = .{
            .span = .{
                try integerValue(u32, span_value.array.items[0]),
                try integerValue(u32, span_value.array.items[1]),
            },
            .bbox = (try optionalBbox(item.object, "bbox")) orelse return error.InvalidDocumentExtractionState,
        };
    }
    return regions;
}

fn integerValue(comptime T: type, value: std.json.Value) !T {
    return switch (value) {
        .integer => |integer| std.math.cast(T, integer) orelse error.InvalidDocumentExtractionState,
        .number_string => |text| std.fmt.parseInt(T, text, 10) catch error.InvalidDocumentExtractionState,
        else => error.InvalidDocumentExtractionState,
    };
}

pub fn isCurrent(fingerprint: []const u8) bool {
    return switch (persistedVersion(fingerprint) orelse return false) {
        .v11, .v12 => true,
        .v7, .v8, .v9, .v10 => true,
        .v5, .v6 => false,
    };
}

/// Returns whether a stored extraction state was written with this or a newer
/// unit-fingerprint capability. Older states must be re-extracted so their
/// unit and chunk artifacts acquire an unambiguous revision marker.
pub fn stateVersionIsCurrent(value: std.json.Value) bool {
    return value == .integer and value.integer >= current_state_version;
}

fn hashField(hasher: *Sha256, field: Field) void {
    hasher.update(&.{@backingInt(field)});
}

fn hashLengthPrefixed(hasher: *Sha256, value: []const u8) void {
    var length: [@sizeOf(u64)]u8 = undefined;
    std.mem.writeInt(u64, &length, @intCast(value.len), .big);
    hasher.update(&length);
    hasher.update(value);
}

fn hashTaggedBytes(hasher: *Sha256, field: Field, value: []const u8) void {
    hashField(hasher, field);
    hashLengthPrefixed(hasher, value);
}

fn hashTaggedOptionalBytes(hasher: *Sha256, field: Field, value: ?[]const u8) void {
    hashField(hasher, field);
    hashPresence(hasher, value != null);
    if (value) |bytes| hashLengthPrefixed(hasher, bytes);
}

fn hashPresence(hasher: *Sha256, present: bool) void {
    hasher.update(&.{if (present) 1 else 0});
}

fn hashTaggedBool(hasher: *Sha256, field: Field, value: bool) void {
    hashField(hasher, field);
    hasher.update(&.{if (value) 1 else 0});
}

fn hashTaggedOptionalBool(hasher: *Sha256, field: Field, value: ?bool) void {
    hashField(hasher, field);
    hashPresence(hasher, value != null);
    if (value) |boolean| hasher.update(&.{if (boolean) 1 else 0});
}

fn hashTaggedOptionalU16(hasher: *Sha256, field: Field, value: ?u16) void {
    hashField(hasher, field);
    hashPresence(hasher, value != null);
    if (value) |integer| {
        var encoded: [@sizeOf(u16)]u8 = undefined;
        std.mem.writeInt(u16, &encoded, integer, .big);
        hasher.update(&encoded);
    }
}

fn hashTaggedOptionalU32(hasher: *Sha256, field: Field, value: ?u32) void {
    hashField(hasher, field);
    hashPresence(hasher, value != null);
    if (value) |integer| {
        var encoded: [@sizeOf(u32)]u8 = undefined;
        std.mem.writeInt(u32, &encoded, integer, .big);
        hasher.update(&encoded);
    }
}

fn hashTaggedOptionalI32(hasher: *Sha256, field: Field, value: ?i32) void {
    hashField(hasher, field);
    hashPresence(hasher, value != null);
    if (value) |integer| {
        var encoded: [@sizeOf(i32)]u8 = undefined;
        std.mem.writeInt(i32, &encoded, integer, .big);
        hasher.update(&encoded);
    }
}

fn hashTaggedOptionalU64(hasher: *Sha256, field: Field, value: ?u64) void {
    hashField(hasher, field);
    hashPresence(hasher, value != null);
    if (value) |integer| hashU64(hasher, integer);
}

fn hashTaggedOptionalF64(hasher: *Sha256, field: Field, value: ?f64) void {
    hashField(hasher, field);
    hashPresence(hasher, value != null);
    if (value) |float| hashU64(hasher, @bitCast(float));
}

fn hashTaggedOptionalBbox(hasher: *Sha256, field: Field, value: ?[4]f64) void {
    hashField(hasher, field);
    hashPresence(hasher, value != null);
    if (value) |bbox| for (bbox) |coordinate| hashU64(hasher, @bitCast(coordinate));
}

fn hashTaggedTextRegions(hasher: *Sha256, regions: []const document_extraction.TextRegion) void {
    hashField(hasher, .text_regions);
    hashU64(hasher, @intCast(regions.len));
    for (regions) |region| {
        for (region.span) |offset| {
            var encoded: [@sizeOf(u32)]u8 = undefined;
            std.mem.writeInt(u32, &encoded, offset, .big);
            hasher.update(&encoded);
        }
        for (region.bbox) |coordinate| hashU64(hasher, @bitCast(coordinate));
        hashOptionalF64(hasher, region.font_size);
        hashOptionalBool(hasher, region.bold);
        hashOptionalBool(hasher, region.italic);
    }
}

fn hashTaggedNativeTextQuality(hasher: *Sha256, quality: ?document_extraction.TextQuality) void {
    hashField(hasher, .native_text_quality);
    hashPresence(hasher, quality != null);
    if (quality) |value| {
        hasher.update(&.{
            @intFromBool(value.too_short),
            @intFromBool(value.garbled),
            @intFromBool(value.font_corrupted),
            @intFromBool(value.replacement_corrupted),
        });
        hashU64(hasher, @bitCast(value.single_char_word_ratio));
        hashU64(hasher, @bitCast(value.corrupted_line_ratio));
        hashU64(hasher, @bitCast(value.replacement_char_ratio));
        hashU64(hasher, @intCast(value.trimmed_len));
        hashU64(hasher, @intCast(value.non_whitespace_chars));
    }
}

fn hashTaggedNativeTextDiagnostics(hasher: *Sha256, diagnostics: ?document_extraction.NativeTextDiagnostics) void {
    hashField(hasher, .native_text_diagnostics);
    hashPresence(hasher, diagnostics != null);
    if (diagnostics) |value| {
        hasher.update(&.{
            @intCast(@backingInt(value.policy)),
            @intFromBool(value.extraction_complete),
            @intCast(@backingInt(value.semantic_coverage)),
        });
        // Absent observations retain the fingerprints of stored older units.
        if (value.startxref_corrected) hasher.update("startxref-corrected-v1");
        if (value.glyph_mappings) |counts| {
            hasher.update("glyph-mappings-v1");
            hashU64(hasher, counts.direct);
            hashU64(hasher, counts.fallback);
            hashU64(hasher, counts.unresolved);
        }
        hashU64(hasher, @intCast(value.actual_text_replacements));
        hashU64(hasher, @intCast(value.outside_page_runs));
        hashU64(hasher, @intCast(value.invisible_runs));
        hashU64(hasher, @intCast(value.unaligned_runs));
        hashU64(hasher, @intCast(value.unsupported_ordering_runs));
        hashU64(hasher, @intCast(value.source_run_count));
        hashU64(hasher, @intCast(value.emitted_run_count));
        hashU64(hasher, @intCast(value.outside_page_spans));
        hashU64(hasher, @intCast(value.invisible_spans));
        hashU64(hasher, @intCast(value.unpositioned_spans));
        hasher.update(&.{
            @intFromBool(value.actual_text_incomplete),
            @intFromBool(value.outline_fallback),
            @intFromBool(value.has_nontext_visual),
            @intFromBool(value.has_unrendered_annotations),
        });
    }
}

fn hashTaggedTextBlocks(hasher: *Sha256, blocks: []const document_extraction.TextBlock) void {
    hashField(hasher, .text_blocks);
    hashU64(hasher, @intCast(blocks.len));
    for (blocks) |block| {
        hashU64(hasher, block.span[0]);
        hashU64(hasher, block.span[1]);
        for (block.bbox) |coordinate| hashU64(hasher, @bitCast(coordinate));
        hashU64(hasher, block.reading_order);
        hashOptionalF64(hasher, block.font_size);
        hashOptionalBool(hasher, block.bold);
        hashOptionalBool(hasher, block.italic);
    }
}

fn hashOptionalF64(hasher: *Sha256, value: ?f64) void {
    hashPresence(hasher, value != null);
    if (value) |float| hashU64(hasher, @bitCast(float));
}

fn hashOptionalBool(hasher: *Sha256, value: ?bool) void {
    hashPresence(hasher, value != null);
    if (value) |boolean| hasher.update(&.{@intFromBool(boolean)});
}

fn hashTaggedTranscriptSpans(hasher: *Sha256, spans: []const document_extraction.TranscriptSpan) void {
    hashField(hasher, .transcript_spans);
    hashU64(hasher, @intCast(spans.len));
    for (spans) |span| {
        hashU64(hasher, span.char_start);
        hashU64(hasher, span.char_end);
        hashU64(hasher, span.start_ms);
        hashU64(hasher, span.end_ms);
        // Turning diarization on changes what the artifact says, so it has
        // to change the fingerprint too or the unit is never re-enriched.
        hashU64(hasher, if (span.speaker_index) |index| @as(u64, index) + 1 else 0);
        hashU64(hasher, span.speakers);
        if (span.extra_speakers) |words| {
            hashU64(hasher, std.math.maxInt(u64));
            for (words) |word| hashU64(hasher, word);
        }
    }
}

fn hashU64(hasher: *Sha256, value: u64) void {
    var encoded: [@sizeOf(u64)]u8 = undefined;
    std.mem.writeInt(u64, &encoded, value, .big);
    hasher.update(&encoded);
}

fn prefixedLowerHexAlloc(alloc: Allocator, prefix: []const u8, bytes: []const u8) ![]u8 {
    const out = try alloc.alloc(u8, prefix.len + bytes.len * 2);
    @memcpy(out[0..prefix.len], prefix);
    for (bytes, 0..) |byte, index| {
        out[prefix.len + index * 2] = std.fmt.digitToChar(byte >> 4, .lower);
        out[prefix.len + index * 2 + 1] = std.fmt.digitToChar(byte & 0x0f, .lower);
    }
    return out;
}

fn isLowerHex(value: []const u8) bool {
    if (value.len == 0) return false;
    for (value) |byte| {
        if (!((byte >= '0' and byte <= '9') or (byte >= 'a' and byte <= 'f'))) return false;
    }
    return true;
}

test "document unit fingerprint canonically separates variable field boundaries" {
    const alloc = std.testing.allocator;
    const left = document_extraction.Unit{
        .unit_id = @constCast("archive:entry:000001"),
        .unit_type = @constCast("archive_entry"),
        .text = @constCast("X"),
        .method = @constCast("zip_html"),
        .source_path = @constCast("zip_textfoo.txt"),
    };
    const right = document_extraction.Unit{
        .unit_id = @constCast("archive:entry:000001"),
        .unit_type = @constCast("archive_entry"),
        .text = @constCast("Xzip_html"),
        .method = @constCast("zip_text"),
        .source_path = @constCast("foo.txt"),
    };

    const legacy_left = try legacyFingerprintAlloc(alloc, left);
    defer alloc.free(legacy_left);
    const legacy_right = try legacyFingerprintAlloc(alloc, right);
    defer alloc.free(legacy_right);
    try std.testing.expectEqualStrings(legacy_left, legacy_right);

    const current_left = try fingerprintAlloc(alloc, left);
    defer alloc.free(current_left);
    const current_right = try fingerprintAlloc(alloc, right);
    defer alloc.free(current_right);
    try std.testing.expect(isCurrent(current_left));
    try std.testing.expect(isCurrent(current_right));
    try std.testing.expect(!std.mem.eql(u8, current_left, current_right));
}

test "document unit fingerprint distinguishes absent and empty optional fields" {
    const alloc = std.testing.allocator;
    const absent = document_extraction.Unit{
        .unit_id = @constCast("document:000001"),
        .unit_type = @constCast("document"),
        .text = @constCast("text"),
        .method = @constCast("text"),
    };
    var empty = absent;
    empty.source_path = @constCast("");

    const absent_fingerprint = try fingerprintAlloc(alloc, absent);
    defer alloc.free(absent_fingerprint);
    const empty_fingerprint = try fingerprintAlloc(alloc, empty);
    defer alloc.free(empty_fingerprint);
    try std.testing.expect(!std.mem.eql(u8, absent_fingerprint, empty_fingerprint));
}

test "document unit fingerprint state version rejects legacy encodings" {
    try std.testing.expect(!stateVersionIsCurrent(.{ .integer = 1 }));
    try std.testing.expect(!stateVersionIsCurrent(.{ .integer = current_state_version - 1 }));
    try std.testing.expect(stateVersionIsCurrent(.{ .integer = current_state_version }));
    try std.testing.expect(!stateVersionIsCurrent(.{ .string = "2" }));
}

test "document unit fingerprint folds transcript spans in only when present" {
    const alloc = std.testing.allocator;
    const base = document_extraction.Unit{
        .unit_id = @constCast("audio:000001"),
        .unit_type = @constCast("audio"),
        .text = @constCast("hello there"),
        .method = @constCast("transcription"),
        .transcript_used = true,
    };
    var spans = [_]document_extraction.TranscriptSpan{
        .{ .char_start = 0, .char_end = 11, .start_ms = 0, .end_ms = 800 },
    };
    var timed = base;
    timed.transcript_spans = &spans;

    // A unit without spans keeps the digest it had before timing existed,
    // so previously materialized audio is not rebuilt on upgrade.
    const untimed_fingerprint = try fingerprintAlloc(alloc, base);
    defer alloc.free(untimed_fingerprint);
    const timed_fingerprint = try fingerprintAlloc(alloc, timed);
    defer alloc.free(timed_fingerprint);
    try std.testing.expect(!std.mem.eql(u8, untimed_fingerprint, timed_fingerprint));

    spans[0].end_ms = 900;
    const moved_fingerprint = try fingerprintAlloc(alloc, timed);
    defer alloc.free(moved_fingerprint);
    try std.testing.expect(!std.mem.eql(u8, timed_fingerprint, moved_fingerprint));
}

test "document unit fingerprint includes native quality diagnostics region style and blocks" {
    const alloc = std.testing.allocator;
    const base = document_extraction.Unit{
        .unit_id = @constCast("page:000001"),
        .unit_type = @constCast("page"),
        .text = @constCast("Heading"),
        .method = @constCast("pdf_text"),
    };
    const baseline = try fingerprintAlloc(alloc, base);
    defer alloc.free(baseline);

    var enriched = base;
    enriched.native_text_quality = .{ .trimmed_len = 7, .non_whitespace_chars = 7 };
    enriched.native_text_diagnostics = .{ .policy = .page, .source_run_count = 1, .emitted_run_count = 1 };
    const metadata = try fingerprintAlloc(alloc, enriched);
    defer alloc.free(metadata);
    try std.testing.expect(!std.mem.eql(u8, baseline, metadata));

    inline for (.{ "outside_page_spans", "invisible_spans", "unpositioned_spans" }) |field| {
        var changed = enriched;
        @field(changed.native_text_diagnostics.?, field) = 1;
        const fingerprint = try fingerprintAlloc(alloc, changed);
        defer alloc.free(fingerprint);
        try std.testing.expect(!std.mem.eql(u8, metadata, fingerprint));
    }

    var corrected = enriched;
    corrected.native_text_diagnostics.?.startxref_corrected = true;
    const corrected_fingerprint = try fingerprintAlloc(alloc, corrected);
    defer alloc.free(corrected_fingerprint);
    try std.testing.expect(!std.mem.eql(u8, metadata, corrected_fingerprint));

    var measured = enriched;
    measured.native_text_diagnostics.?.glyph_mappings = .{};
    const measured_fingerprint = try fingerprintAlloc(alloc, measured);
    defer alloc.free(measured_fingerprint);
    try std.testing.expect(!std.mem.eql(u8, metadata, measured_fingerprint));
    inline for (.{ "direct", "fallback", "unresolved" }) |field| {
        var loss = measured;
        @field(loss.native_text_diagnostics.?.glyph_mappings.?, field) = 1;
        const fingerprint = try fingerprintAlloc(alloc, loss);
        defer alloc.free(fingerprint);
        try std.testing.expect(!std.mem.eql(u8, measured_fingerprint, fingerprint));
    }
    var partial_structure = enriched;
    partial_structure.native_text_diagnostics.?.actual_text_incomplete = true;
    const partial_fingerprint = try fingerprintAlloc(alloc, partial_structure);
    defer alloc.free(partial_fingerprint);
    try std.testing.expect(!std.mem.eql(u8, metadata, partial_fingerprint));

    var regions = [_]document_extraction.TextRegion{.{ .span = .{ 0, 7 }, .bbox = .{ 1, 2, 3, 4 }, .font_size = 12, .bold = true }};
    var blocks = [_]document_extraction.TextBlock{.{ .span = .{ 0, 7 }, .bbox = .{ 1, 2, 3, 4 }, .reading_order = 0, .font_size = 12, .bold = true }};
    enriched.text_regions = &regions;
    enriched.text_blocks = &blocks;
    const structured = try fingerprintAlloc(alloc, enriched);
    defer alloc.free(structured);
    try std.testing.expect(!std.mem.eql(u8, metadata, structured));

    enriched.native_text_diagnostics.?.policy = .visible;
    const visible = try fingerprintAlloc(alloc, enriched);
    defer alloc.free(visible);
    try std.testing.expect(!std.mem.eql(u8, structured, visible));
}

test "OCR sampling provenance participates in unit fingerprints" {
    const a = std.testing.allocator;
    const base = document_extraction.Unit{ .unit_id = @constCast("page:1"), .unit_type = @constCast("page"), .text = @constCast("text"), .method = @constCast("ocr_text"), .ocr_render_policy = .{} };
    const baseline = try fingerprintAlloc(a, base);
    defer a.free(baseline);
    inline for (.{ "version", "sampling", "resolved_profile", "resolution" }) |field| {
        var changed = base;
        if (comptime std.mem.eql(u8, field, "version")) changed.ocr_render_policy.?.version += 1;
        if (comptime std.mem.eql(u8, field, "sampling")) changed.ocr_render_policy.?.sampling = .pdf;
        if (comptime std.mem.eql(u8, field, "resolved_profile")) changed.ocr_render_policy.?.resolved_profile = .exact;
        if (comptime std.mem.eql(u8, field, "resolution")) changed.ocr_render_policy.?.resolution = .model_input;
        const hash = try fingerprintAlloc(a, changed);
        defer a.free(hash);
        try std.testing.expect(!std.mem.eql(u8, baseline, hash));
    }
}

test "document table publication backfills authenticated v6 page markup without source bytes" {
    const a = std.testing.allocator;
    const page = @import("antfly_documents").fixtures.get("inventory-ocr.md");
    const payload = @import("document_unit_payload.zig");
    const unit: document_extraction.Unit = .{
        .unit_id = @constCast("page:000001"),
        .unit_type = @constCast("page"),
        .method = @constCast("ocr"),
        .text = @constCast(page),
        .ocr_used = true,
    };
    const legacy_hash = try fingerprintForVersionAlloc(a, unit, .v6);
    defer a.free(legacy_hash);
    const wire = try payload.encodeAlloc(a, "doc", "units", unit, legacy_hash, "scan.pdf", "application/pdf", .{ .range_id = "r" });
    defer a.free(wire);
    var original = try std.json.parseFromSlice(std.json.Value, a, wire, .{});
    defer original.deinit();
    for ([_][]const u8{ "blocks", "tables", "findings" }) |field| _ = original.value.object.orderedRemove(field);
    const old_wire = try std.json.Stringify.valueAlloc(a, original.value, .{});
    defer a.free(old_wire);
    var saved = try payload.decodeAlloc(a, old_wire, .{ .document = "doc", .producer = "units", .unit = unit.unit_id, .fingerprint = legacy_hash });
    defer saved.deinit();
    const new_hash = try fingerprintAlloc(a, saved.unit);
    defer a.free(new_hash);
    const updated = try payload.encodeAlloc(a, "doc", "units", saved.unit, new_hash, "scan.pdf", "application/pdf", .{ .range_id = "r" });
    defer a.free(updated);
    const published = try std.json.parseFromSlice(std.json.Value, a, updated, .{});
    defer published.deinit();
    try std.testing.expectEqualStrings(page, published.value.object.get("text").?.string);
    try std.testing.expectEqual(@as(usize, 2), published.value.object.get("tables").?.array.items.len);
}

test "content aware OCR replays authenticated v0.3 PDF pages before optional diagnostics" {
    const payload = @import("document_unit_payload.zig");
    const a = std.testing.allocator;
    const id: payload.Identity = .{ .document = "doc", .producer = "units", .unit = "page:000001" };
    const unit: document_extraction.Unit = .{
        .unit_id = @constCast(id.unit),
        .unit_type = @constCast("page"),
        .text = @constCast("Stored page"),
        .method = @constCast("ocr_text"),
        .ocr_used = true,
        .native_text_diagnostics = .{ .invisible_runs = 1, .has_nontext_visual = true },
    };
    const fp = try fingerprintForVersionAlloc(a, unit, .v6);
    defer a.free(fp);
    const raw = try payload.encodeAlloc(a, id.document, id.producer, unit, fp, "input.pdf", "application/pdf", .{ .range_id = "r" });
    defer a.free(raw);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
    defer parsed.deinit();
    const root = &parsed.value.object;
    const provenance = &root.getPtr("provenance").?.object;
    const format = &provenance.getPtr("format_provenance").?.object;
    for ([_]*std.json.ObjectMap{ root, provenance, format }) |mirror| {
        const diagnostics = &mirror.getPtr("native_text_diagnostics").?.object;
        try std.testing.expect(diagnostics.orderedRemove("glyph_mappings"));
        try std.testing.expect(diagnostics.orderedRemove("startxref_corrected"));
    }
    const legacy = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
    defer a.free(legacy);
    var page = try payload.decodeAlloc(a, legacy, id);
    defer page.deinit();
    try std.testing.expectEqualDeep(unit.native_text_diagnostics, page.unit.native_text_diagnostics);

    // Missing observations and missing required counters are distinct.
    const diagnostics = &format.getPtr("native_text_diagnostics").?.object;
    try std.testing.expect(diagnostics.orderedRemove("outside_page_runs"));
    const changed = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
    defer a.free(changed);
    try std.testing.expectError(error.InvalidDocumentExtractionManifest, payload.decodeAlloc(a, changed, id));
}

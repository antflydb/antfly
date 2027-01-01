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

//! Typed persisted extraction units. Ordered consumers parse once, bind the
//! envelope identity, and verify the logical fingerprint before provider work.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const extraction = @import("document_extraction.zig");
const fingerprints = @import("document_unit_fingerprint.zig");
const repair_transition_field = @import("../../hierarchy_navigation.zig").repair_transition_field;
const Allocator = std.mem.Allocator;
const chunk_artifact_mod = @import("../../../chunking/chunk.zig");
const documents = @import("antfly_documents");

/// Only the new structure omits absent fields. Existing metadata still emits
/// the explicit nulls that older unit readers authenticate.
fn Compact(comptime T: type) type {
    return struct {
        value: T,
        pub fn jsonStringify(self: @This(), jw: *std.json.Stringify) !void {
            const previous = jw.options.emit_null_optional_fields;
            jw.options.emit_null_optional_fields = false;
            defer jw.options.emit_null_optional_fields = previous;
            try jw.write(self.value);
        }
    };
}

const PublishedTables = union(enum) {
    native: []const u8,
    transcription: []const documents.types.Table,
    absent,

    pub fn jsonStringify(self: @This(), jw: *std.json.Stringify) !void {
        switch (self) {
            .native => |value| {
                try jw.beginWriteRaw();
                try jw.writer.writeAll(value);
                jw.endWriteRaw();
            },
            .transcription => |value| try jw.write(Compact([]const documents.types.Table){ .value = value }),
            .absent => try jw.write(null),
        }
    }
};

pub const Route = struct {
    range_id: []const u8,
    route_status: []const u8 = "local_committed",
    owner_group_id: u64 = 0,

    pub fn validate(self: Route) !void {
        if (self.range_id.len == 0 or self.owner_group_id > std.math.maxInt(i64)) return error.InvalidDocumentExtractionManifest;
        if (std.mem.eql(u8, self.route_status, "local_committed")) {
            if (self.owner_group_id != 0) return error.InvalidDocumentExtractionManifest;
        } else if (std.mem.eql(u8, self.route_status, "remote_committed")) {
            if (self.owner_group_id == 0) return error.InvalidDocumentExtractionManifest;
        } else return error.InvalidDocumentExtractionManifest;
    }
};
/// Publication promotes bounded windows before the manifest. A retry may
/// therefore encounter a successor of a descriptor from the observed state.
/// Bind that transition to both fingerprints and the exact source generation.
pub const RepairPublication = struct {
    generation: u64,
    source_fingerprint: []const u8,

    fn transition(self: @This(), parent: []const u8, successor: []const u8) [64]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        var generation: [8]u8 = undefined;
        std.mem.writeInt(u64, &generation, self.generation, .little);
        hash.update(&generation);
        hash.update(self.source_fingerprint);
        hash.update("\x00");
        hash.update(parent);
        hash.update("\x00");
        hash.update(successor);
        return std.fmt.bytesToHex(hash.finalResult(), .lower);
    }
};

pub const RepairTransition = struct { publication: RepairPublication, parent: []const u8 };

pub const Identity = struct {
    document: []const u8,
    producer: []const u8,
    unit: []const u8,
    fingerprint: ?[]const u8 = null,
    source_url: ?[]const u8 = null,
    repair_publication: ?RepairPublication = null,
};
pub const Owned = struct {
    arena: std.heap.ArenaAllocator,
    unit: extraction.Unit,
    fingerprint: []const u8,
    route: Route,
    pub fn deinit(self: *Owned) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

fn string(object: std.json.ObjectMap, name: []const u8) ![]const u8 {
    const value = object.get(name) orelse return error.InvalidDocumentExtractionManifest;
    if (value != .string) return error.InvalidDocumentExtractionManifest;
    return value.string;
}
fn decodeField(comptime T: type, alloc: Allocator, value: std.json.Value) !T {
    return record_reader.parseFromValueLeaky(T, alloc, value, .{ .ignore_unknown_fields = false }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidDocumentExtractionManifest,
    };
}
/// Compare public metadata mirrors without allocating another typed value.
/// The payload JSON is parsed once, including potentially large region arrays.
fn matches(comptime T: type, expected: T, actual: std.json.Value) bool {
    return switch (@typeInfo(T)) {
        .optional => |optional| if (expected) |value| actual != .null and matches(optional.child, value, actual) else actual == .null,
        .bool => actual == .bool and expected == actual.bool,
        .int => switch (actual) {
            .integer => |value| expected == (std.math.cast(T, value) orelse return false),
            .number_string => |value| expected == (std.fmt.parseInt(T, value, 10) catch return false),
            else => false,
        },
        .float => switch (actual) {
            .integer => |value| expected == @as(T, @floatFromInt(value)),
            .float => |value| expected == value,
            .number_string => |value| expected == (std.fmt.parseFloat(T, value) catch return false),
            else => false,
        },
        .@"enum" => actual == .string and std.mem.eql(u8, @tagName(expected), actual.string),
        .pointer => |pointer| blk: {
            if (pointer.size != .slice) @compileError("unit field must be a slice");
            if (pointer.child == u8) break :blk actual == .string and std.mem.eql(u8, expected, actual.string);
            if (actual != .array or expected.len != actual.array.items.len) break :blk false;
            for (expected, actual.array.items) |value, other| if (!matches(pointer.child, value, other)) break :blk false;
            break :blk true;
        },
        .array => |array| blk: {
            if (array.child == u8 and actual == .string) break :blk std.mem.eql(u8, &expected, actual.string);
            if (actual != .array or array.len != actual.array.items.len) break :blk false;
            for (expected, actual.array.items) |value, other| if (!matches(array.child, value, other)) break :blk false;
            break :blk true;
        },
        .@"struct" => |info| blk: {
            if (actual != .object) break :blk false;
            inline for (info.field_names, info.field_types) |reflected_name, field_type| {
                // Older v0.3 pages omit these observations in every mirror.
                // Their absence has exactly the same fingerprint as the default.
                const item: std.json.Value = actual.object.get(reflected_name) orelse
                    if (comptime T == extraction.NativeTextDiagnostics and std.mem.eql(u8, reflected_name, "glyph_mappings"))
                        .null
                    else if (comptime T == extraction.NativeTextDiagnostics and std.mem.eql(u8, reflected_name, "startxref_corrected"))
                        .{ .bool = false }
                    else
                        break :blk false;
                if (!matches(field_type, @field(expected, reflected_name), item)) break :blk false;
            }
            break :blk true;
        },
        else => @compileError("unsupported unit metadata field"),
    };
}

pub fn decodeAlloc(alloc: Allocator, raw: []const u8, expected: Identity) !Owned {
    if (raw.len > @import("../artifact_publication.zig").max_payload_bytes) return error.ResourceBudgetExceeded;
    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const owned = arena.allocator();
    const value = std.json.parseFromSliceLeaky(std.json.Value, owned, raw, .{ .allocate = .alloc_always, .parse_numbers = false }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidDocumentExtractionManifest,
    };
    if (value != .object) return error.InvalidDocumentExtractionManifest;
    const object = value.object;
    const fingerprint = try string(object, "_artifact_unit_fingerprint");
    const version = fingerprints.persistedVersion(fingerprint) orelse return error.InvalidDocumentExtractionManifest;
    if (!std.mem.eql(u8, try string(object, "_parent_doc_key"), expected.document) or
        !std.mem.eql(u8, try string(object, "_artifact_name"), expected.producer) or
        !std.mem.eql(u8, try string(object, "unit_id"), expected.unit) or expected.unit.len == 0 or
        !std.mem.eql(u8, try string(object, "_artifact_range_kind"), "unit") or
        !std.mem.eql(u8, try string(object, "content_type"), "text/plain")) return error.InvalidDocumentExtractionManifest;
    const provenance_value = object.get("provenance") orelse return error.InvalidDocumentExtractionManifest;
    if (provenance_value != .object) return error.InvalidDocumentExtractionManifest;
    const provenance = provenance_value.object;
    if (expected.source_url) |url| if (!std.mem.eql(u8, try string(provenance, "source_url"), url)) return error.InvalidDocumentExtractionManifest;
    if (version == .v5 and (object.contains("ocr_render_policy") or provenance.contains("ocr_render_policy"))) return error.InvalidDocumentExtractionManifest;
    var unit: extraction.Unit = .{ .unit_id = undefined, .unit_type = undefined, .text = undefined, .method = undefined };
    inline for (@typeInfo(extraction.Unit).@"struct".field_names, @typeInfo(extraction.Unit).@"struct".field_types, @typeInfo(extraction.Unit).@"struct".field_attrs) |reflected_name, field_type, field_attrs| {
        if (comptime std.mem.eql(u8, reflected_name, "tables_json")) {
            if (!unitFromOcr(provenance)) {
                if (object.get("tables")) |tables| if (tables != .null) {
                    if (tables != .array) return error.InvalidDocumentExtractionManifest;
                    unit.tables_json = try std.json.Stringify.valueAlloc(owned, tables, .{});
                };
            }
            continue;
        }
        const root = comptime std.mem.eql(u8, reflected_name, "unit_id") or std.mem.eql(u8, reflected_name, "unit_type") or std.mem.eql(u8, reflected_name, "text");
        if (root and provenance.contains(reflected_name)) return error.InvalidDocumentExtractionManifest;
        const selected = (if (root) object else provenance).get(reflected_name);
        if (selected) |entry| {
            if (comptime std.mem.eql(u8, reflected_name, "transcript_spans")) {
                // The persisted empty representation is null; Unit uses [].
                if (entry != .null) unit.transcript_spans = try decodeField(field_type, owned, entry);
            } else @field(unit, reflected_name) = try decodeField(field_type, owned, entry);
        } else if (comptime field_attrs.default_value_ptr == null) return error.InvalidDocumentExtractionManifest;
        if (!root) if (object.get(reflected_name)) |mirror| {
            if (!matches(field_type, @field(unit, reflected_name), mirror)) return error.InvalidDocumentExtractionManifest;
        };
    }
    if (unit.unit_type.len == 0 or unit.method.len == 0) return error.InvalidDocumentExtractionManifest;
    try validateCoordinates(unit);
    try validateFormatMirrors(object, provenance, unit, version);
    if (!try fingerprints.matchesPersistedFingerprint(owned, unit, fingerprint)) return error.InvalidDocumentExtractionManifest;
    if (expected.fingerprint) |declared| if (!std.mem.eql(u8, fingerprint, declared)) {
        const repair = expected.repair_publication orelse return error.InvalidDocumentExtractionManifest;
        const stamp = try string(object, repair_transition_field);
        if (!std.mem.eql(u8, stamp, &repair.transition(declared, fingerprint))) return error.InvalidDocumentExtractionManifest;
    };
    const route: Route = .{
        .range_id = try string(object, "_artifact_range_id"),
        .route_status = try string(object, "_artifact_route_status"),
        .owner_group_id = try decodeField(u64, owned, object.get("_artifact_owner_group_id") orelse return error.InvalidDocumentExtractionManifest),
    };
    try route.validate();
    return .{ .arena = arena, .unit = unit, .fingerprint = fingerprint, .route = route };
}

fn unitFromOcr(provenance: std.json.ObjectMap) bool {
    const used = provenance.get("ocr_used") orelse return false;
    return used == .bool and used.bool;
}

fn validateFormatMirrors(object: std.json.ObjectMap, provenance: std.json.ObjectMap, unit: extraction.Unit, version: fingerprints.PersistedVersion) !void {
    const format_value = provenance.get("format_provenance") orelse return error.InvalidDocumentExtractionManifest;
    if (format_value != .object) return error.InvalidDocumentExtractionManifest;
    const format = format_value.object;
    if (version == .v5 and format.contains("ocr_render_policy")) return error.InvalidDocumentExtractionManifest;
    if (!std.mem.eql(u8, try string(format, "schema"), "antfly.document_format_provenance.v1") or
        !std.mem.eql(u8, try string(format, "coordinate_system"), "source_page_points") or
        !std.mem.eql(u8, try string(format, "extraction_method"), unit.method) or
        !std.mem.eql(u8, try string(format, "source_content_type"), try string(provenance, "source_content_type"))) return error.InvalidDocumentExtractionManifest;
    _ = try string(provenance, "source_url");
    const confidence = unit.ocr_confidence orelse unit.transcript_confidence;
    for ([_]std.json.ObjectMap{ object, provenance, format }) |mirror| {
        if (!matches(?f64, confidence, mirror.get("confidence") orelse return error.InvalidDocumentExtractionManifest)) return error.InvalidDocumentExtractionManifest;
    }
    inline for (@typeInfo(extraction.Unit).@"struct".field_names, @typeInfo(extraction.Unit).@"struct".field_types) |reflected_name, field_type| {
        const excluded = comptime std.mem.eql(u8, reflected_name, "unit_id") or std.mem.eql(u8, reflected_name, "unit_type") or
            std.mem.eql(u8, reflected_name, "tables_json") or std.mem.eql(u8, reflected_name, "text") or std.mem.eql(u8, reflected_name, "method") or
            std.mem.eql(u8, reflected_name, "char_start") or std.mem.eql(u8, reflected_name, "char_end") or std.mem.eql(u8, reflected_name, "transcript_spans");
        if (!excluded) {
            if (comptime std.mem.eql(u8, reflected_name, "grounded_page_json")) {
                if (format.get(reflected_name)) |item| {
                    if (!matches(field_type, unit.grounded_page_json, item)) return error.InvalidDocumentExtractionManifest;
                } else if (unit.grounded_page_json != null) return error.InvalidDocumentExtractionManifest;
                continue;
            }
            if (comptime std.mem.eql(u8, reflected_name, "ocr_recovery")) {
                if (format.get(reflected_name)) |item| {
                    if (!matches(field_type, unit.ocr_recovery, item)) return error.InvalidDocumentExtractionManifest;
                } else if (unit.ocr_recovery != null) return error.InvalidDocumentExtractionManifest;
                continue;
            }
            if (comptime std.mem.eql(u8, reflected_name, "page_review")) {
                if (format.get(reflected_name)) |item| {
                    if (!matches(field_type, unit.page_review, item)) return error.InvalidDocumentExtractionManifest;
                } else if (unit.page_review != null) return error.InvalidDocumentExtractionManifest;
            } else if (comptime std.mem.eql(u8, reflected_name, "reader_model") or std.mem.eql(u8, reflected_name, "reader_revision")) {
                if (format.get(reflected_name)) |item| {
                    if (!matches(field_type, @field(unit, reflected_name), item)) return error.InvalidDocumentExtractionManifest;
                } else if (version == .v8 or version == .v9 or version == .v10 or ((version == .v11 or version == .v12) and @field(unit, reflected_name) != null)) return error.InvalidDocumentExtractionManifest;
            } else if (comptime std.mem.eql(u8, reflected_name, "reader_provenance_json")) {
                if (format.get(reflected_name)) |item| {
                    if (!matches(field_type, unit.reader_provenance_json, item)) return error.InvalidDocumentExtractionManifest;
                } else if (version == .v10 or ((version == .v11 or version == .v12) and unit.reader_provenance_json != null)) return error.InvalidDocumentExtractionManifest;
            } else if (comptime std.mem.eql(u8, reflected_name, "ocr_render_policy")) {
                if (version != .v5 and !matches(field_type, unit.ocr_render_policy, format.get(reflected_name) orelse return error.InvalidDocumentExtractionManifest)) return error.InvalidDocumentExtractionManifest;
            } else if (!matches(field_type, @field(unit, reflected_name), format.get(reflected_name) orelse return error.InvalidDocumentExtractionManifest)) return error.InvalidDocumentExtractionManifest;
        }
    }
}

fn finiteBox(box: [4]f64) !void {
    for (box) |coordinate| if (!std.math.isFinite(coordinate)) return error.InvalidDocumentExtractionManifest;
}
fn validateCoordinates(unit: extraction.Unit) !void {
    if ((unit.char_start == null) != (unit.char_end == null)) return error.InvalidDocumentExtractionManifest;
    if (unit.char_start) |start| if (unit.char_end.? < start or unit.char_end.? - start != unit.text.len) return error.InvalidDocumentExtractionManifest;
    for (unit.transcript_spans) |span| {
        if (span.char_end < span.char_start or span.char_end > unit.text.len or span.end_ms < span.start_ms) return error.InvalidDocumentExtractionManifest;
    }
    for (unit.text_regions) |region| {
        if (region.span[1] < region.span[0] or region.span[1] > unit.text.len) return error.InvalidDocumentExtractionManifest;
        try finiteBox(region.bbox);
        if (region.font_size) |font_size| if (!std.math.isFinite(font_size) or font_size <= 0) return error.InvalidDocumentExtractionManifest;
    }
    for (unit.text_blocks, 0..) |block, index| {
        const reading_order = std.math.cast(u32, index) orelse return error.InvalidDocumentExtractionManifest;
        if (block.span[1] < block.span[0] or block.span[1] > unit.text.len or block.reading_order != reading_order) return error.InvalidDocumentExtractionManifest;
        try finiteBox(block.bbox);
        if (block.font_size) |font_size| if (!std.math.isFinite(font_size) or font_size <= 0) return error.InvalidDocumentExtractionManifest;
    }
    if (unit.ocr_bbox) |box| try finiteBox(box);
    if (unit.page_bbox) |box| try finiteBox(box);
    if (unit.ocr_confidence) |value| if (!std.math.isFinite(value)) return error.InvalidDocumentExtractionManifest;
    if (unit.transcript_confidence) |value| if (!std.math.isFinite(value)) return error.InvalidDocumentExtractionManifest;
}

/// The caller resets its scratch arena after staging the encoded row.
/// All envelope fields are borrowed for this one serialization.
pub fn encodeChunkAlloc(
    alloc: Allocator,
    doc_key: []const u8,
    unit_key: []const u8,
    unit_fingerprint: []const u8,
    artifact_name: []const u8,
    source_artifact_name: []const u8,
    source_field: []const u8,
    unit: extraction.Unit,
    chunk: chunk_artifact_mod.Chunk,
    include_payload: bool,
    route: Route,
) ![]u8 {
    const owner_group_id = std.math.cast(i64, route.owner_group_id) orelse return error.InvalidDocumentExtractionManifest;
    var obj = std.json.ObjectMap.empty;
    try obj.ensureTotalCapacity(alloc, 18);
    obj.putAssumeCapacityNoClobber("_parent_doc_key", .{ .string = doc_key });
    obj.putAssumeCapacityNoClobber("_parent_unit_key", .{ .string = unit_key });
    obj.putAssumeCapacityNoClobber(@import("../../hierarchy_navigation.zig").unit_fingerprint_field, .{ .string = unit_fingerprint });
    obj.putAssumeCapacityNoClobber("_parent_unit_id", .{ .string = unit.unit_id });
    obj.putAssumeCapacityNoClobber("_artifact_name", .{ .string = artifact_name });
    obj.putAssumeCapacityNoClobber("_source_artifact_name", .{ .string = source_artifact_name });
    obj.putAssumeCapacityNoClobber("_source_field", .{ .string = source_field });
    obj.putAssumeCapacityNoClobber("_artifact_range_id", .{ .string = route.range_id });
    obj.putAssumeCapacityNoClobber("_artifact_range_kind", .{ .string = "chunk" });
    obj.putAssumeCapacityNoClobber("_artifact_route_status", .{ .string = route.route_status });
    obj.putAssumeCapacityNoClobber("_artifact_owner_group_id", .{ .integer = owner_group_id });
    try chunk_artifact_mod.appendArtifactFieldsWithProvenance(alloc, &obj, source_field, chunk, include_payload, .{
        .scope = .unit,
        .parent_doc_key = doc_key,
        .parent_unit_key = unit_key,
        .parent_unit_id = unit.unit_id,
        .source_artifact_name = source_artifact_name,
        .document_char_base = unit.char_start,
        .page_number = unit.page_number,
        .page_label = unit.page_label,
        .page_bbox = unit.page_bbox,
        .page_rotation = unit.page_rotation,
        .extraction_method = unit.method,
        .extraction_status = unit.extraction_status,
        .confidence = unit.ocr_confidence orelse unit.transcript_confidence,
        .native_text_quality = if (unit.native_text_quality) |quality| .{
            .too_short = quality.too_short,
            .garbled = quality.garbled,
            .font_corrupted = quality.font_corrupted,
            .replacement_corrupted = quality.replacement_corrupted,
            .single_char_word_ratio = quality.single_char_word_ratio,
            .corrupted_line_ratio = quality.corrupted_line_ratio,
            .replacement_char_ratio = quality.replacement_char_ratio,
            .trimmed_len = quality.trimmed_len,
            .non_whitespace_chars = quality.non_whitespace_chars,
        } else null,
        .native_text_diagnostics = chunk_artifact_mod.NativeTextDiagnosticsProvenance.from(unit.native_text_diagnostics),
        .ocr_used = unit.ocr_used,
        .ocr_attempted = unit.ocr_attempted,
        .ocr_render_dpi = unit.ocr_render_dpi,
        .ocr_render_policy = chunk_artifact_mod.RenderPolicyProvenance.from(unit.ocr_render_policy),
        .ocr_effective_render_dpi = unit.ocr_effective_render_dpi,
        .ocr_rendered_width = unit.ocr_rendered_width,
        .ocr_rendered_height = unit.ocr_rendered_height,
        .ocr_rendered_bytes = unit.ocr_rendered_bytes,
        .ocr_failure_stage = unit.ocr_failure_stage,
        .ocr_failure_retryable = unit.ocr_failure_retryable,
        .ocr_trigger_reasons = unit.ocr_trigger_reasons,
        .ocr_embedded_quality = unit.ocr_embedded_quality,
        .ocr_output_quality = unit.ocr_output_quality,
        .ocr_confidence = unit.ocr_confidence,
        .ocr_bbox = unit.ocr_bbox,
        .transcript_used = unit.transcript_used,
        .transcript_confidence = unit.transcript_confidence,
        .extraction_warning = unit.extraction_warning,
    });
    try chunk_artifact_mod.appendTranscriptSpans(alloc, &obj, unit.transcript_spans, chunk);
    return try std.json.Stringify.valueAlloc(alloc, std.json.Value{ .object = obj }, .{});
}

pub fn encodeAlloc(alloc: Allocator, doc_key: []const u8, artifact_name: []const u8, unit: extraction.Unit, unit_fingerprint: []const u8, source_url: []const u8, content_type: []const u8, route: Route) ![]u8 {
    return encodeWithTransitionAlloc(alloc, doc_key, artifact_name, unit, unit_fingerprint, source_url, content_type, route, null);
}

pub fn encodeWithTransitionAlloc(alloc: Allocator, doc_key: []const u8, artifact_name: []const u8, unit: extraction.Unit, unit_fingerprint: []const u8, source_url: []const u8, content_type: []const u8, route: Route, transition: ?RepairTransition) ![]u8 {
    try route.validate();
    const quality = extraction.pageQuality(unit);
    const owner_group_id = std.math.cast(i64, route.owner_group_id) orelse return error.InvalidDocumentExtractionManifest;
    const confidence = unit.ocr_confidence orelse unit.transcript_confidence;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    const transcription = unit.ocr_used and !std.mem.startsWith(u8, unit.method, "visual_");
    const format: documents.tabular.TextFormat = if (transcription) .ocr_markup else .plain;
    var structure = try format.structure(scratch, unit.text);
    if (unit.tables_json != null) {
        if (unit.extraction_warning) |warnings| {
            var native_findings: std.ArrayList([]const u8) = .empty;
            var codes = std.mem.splitSequence(u8, warnings, ", ");
            while (codes.next()) |code| try native_findings.append(scratch, code);
            structure.findings = native_findings.items;
        }
    }
    const tables: PublishedTables = if (unit.tables_json) |raw| native: {
        // Validate external compute results without retaining a JSON object for every cell.
        const bytes = std.mem.trim(u8, raw, " \r\n\t");
        if (bytes.len == 0 or bytes[0] != '[' or !try std.json.validate(scratch, bytes)) return error.InvalidDocumentExtractionManifest;
        break :native .{ .native = bytes };
    } else if (transcription)
        .{ .transcription = structure.tables }
    else
        .absent;
    const payload = .{
        ._parent_doc_key = doc_key,
        ._artifact_name = artifact_name,
        ._artifact_range_id = route.range_id,
        ._artifact_range_kind = "unit",
        ._artifact_route_status = route.route_status,
        ._artifact_owner_group_id = owner_group_id,
        ._artifact_unit_fingerprint = unit_fingerprint,
        .unit_id = unit.unit_id,
        .unit_type = unit.unit_type,
        .text = unit.text,
        .content_type = "text/plain",
        .language = "",
        .tables = tables,
        .blocks = Compact([]const documents.tabular.Block){ .value = structure.blocks },
        .findings = structure.findings,
        .source_path = unit.source_path,
        .extraction_status = unit.extraction_status,
        .source_sha256 = unit.source_sha256,
        .byte_length = unit.byte_length,
        .confidence = confidence,
        .native_text_quality = unit.native_text_quality,
        .native_text_diagnostics = unit.native_text_diagnostics,
        .ocr_attempted = unit.ocr_attempted,
        .ocr_render_dpi = unit.ocr_render_dpi,
        .ocr_render_policy = unit.ocr_render_policy,
        .ocr_effective_render_dpi = unit.ocr_effective_render_dpi,
        .ocr_rendered_width = unit.ocr_rendered_width,
        .ocr_rendered_height = unit.ocr_rendered_height,
        .ocr_rendered_bytes = unit.ocr_rendered_bytes,
        .page_review = unit.page_review,
        .ocr_failure_stage = unit.ocr_failure_stage,
        .reader_model = unit.reader_model,
        .reader_revision = unit.reader_revision,
        .reader_provenance_json = unit.reader_provenance_json,
        .ocr_failure_retryable = unit.ocr_failure_retryable,
        .ocr_trigger_reasons = unit.ocr_trigger_reasons,
        .ocr_embedded_quality = unit.ocr_embedded_quality,
        .quality = quality,
        .ocr_output_quality = unit.ocr_output_quality,
        .grounded_page_json = unit.grounded_page_json,
        .ocr_recovery = unit.ocr_recovery,
        .ocr_confidence = unit.ocr_confidence,
        .ocr_bbox = unit.ocr_bbox,
        .transcript_confidence = unit.transcript_confidence,
        .extraction_warning = unit.extraction_warning,
        .text_blocks = unit.text_blocks,
        .provenance = .{
            .source_url = source_url,
            .source_path = unit.source_path,
            .method = unit.method,
            .extraction_status = unit.extraction_status,
            .source_sha256 = unit.source_sha256,
            .byte_length = unit.byte_length,
            .confidence = confidence,
            .native_text_quality = unit.native_text_quality,
            .native_text_diagnostics = unit.native_text_diagnostics,
            .ocr_used = unit.ocr_used,
            .ocr_attempted = unit.ocr_attempted,
            .ocr_render_dpi = unit.ocr_render_dpi,
            .ocr_render_policy = unit.ocr_render_policy,
            .ocr_effective_render_dpi = unit.ocr_effective_render_dpi,
            .ocr_rendered_width = unit.ocr_rendered_width,
            .ocr_rendered_height = unit.ocr_rendered_height,
            .ocr_rendered_bytes = unit.ocr_rendered_bytes,
            .page_review = unit.page_review,
            .ocr_failure_stage = unit.ocr_failure_stage,
            .reader_model = unit.reader_model,
            .reader_revision = unit.reader_revision,
            .reader_provenance_json = unit.reader_provenance_json,
            .ocr_failure_retryable = unit.ocr_failure_retryable,
            .ocr_trigger_reasons = unit.ocr_trigger_reasons,
            .ocr_embedded_quality = unit.ocr_embedded_quality,
            .quality = quality,
            .tasks = extraction.pageTasks(unit),
            .ocr_output_quality = unit.ocr_output_quality,
            .grounded_page_json = unit.grounded_page_json,
            .ocr_recovery = unit.ocr_recovery,
            .ocr_confidence = unit.ocr_confidence,
            .ocr_bbox = unit.ocr_bbox,
            .transcript_used = unit.transcript_used,
            .transcript_confidence = unit.transcript_confidence,
            .transcript_spans = if (unit.transcript_spans.len > 0) unit.transcript_spans else null,
            .extraction_warning = unit.extraction_warning,
            .page_number = unit.page_number,
            .page_label = unit.page_label,
            .page_bbox = unit.page_bbox,
            .page_rotation = unit.page_rotation,
            .text_regions = unit.text_regions,
            .text_blocks = unit.text_blocks,
            .char_start = unit.char_start,
            .char_end = unit.char_end,
            .source_content_type = content_type,
            .format_provenance = .{
                .schema = "antfly.document_format_provenance.v1",
                .source_content_type = content_type,
                .source_path = unit.source_path,
                .coordinate_system = "source_page_points",
                .extraction_method = unit.method,
                .extraction_status = unit.extraction_status,
                .source_sha256 = unit.source_sha256,
                .byte_length = unit.byte_length,
                .confidence = confidence,
                .native_text_quality = unit.native_text_quality,
                .native_text_diagnostics = unit.native_text_diagnostics,
                .ocr_used = unit.ocr_used,
                .ocr_attempted = unit.ocr_attempted,
                .ocr_render_dpi = unit.ocr_render_dpi,
                .ocr_render_policy = unit.ocr_render_policy,
                .ocr_effective_render_dpi = unit.ocr_effective_render_dpi,
                .ocr_rendered_width = unit.ocr_rendered_width,
                .ocr_rendered_height = unit.ocr_rendered_height,
                .ocr_rendered_bytes = unit.ocr_rendered_bytes,
                .page_review = unit.page_review,
                .ocr_failure_stage = unit.ocr_failure_stage,
                .reader_model = unit.reader_model,
                .reader_revision = unit.reader_revision,
                .reader_provenance_json = unit.reader_provenance_json,
                .ocr_failure_retryable = unit.ocr_failure_retryable,
                .ocr_trigger_reasons = unit.ocr_trigger_reasons,
                .ocr_embedded_quality = unit.ocr_embedded_quality,
                .ocr_output_quality = unit.ocr_output_quality,
                .grounded_page_json = unit.grounded_page_json,
                .ocr_recovery = unit.ocr_recovery,
                .ocr_confidence = unit.ocr_confidence,
                .ocr_bbox = unit.ocr_bbox,
                .transcript_used = unit.transcript_used,
                .transcript_confidence = unit.transcript_confidence,
                .extraction_warning = unit.extraction_warning,
                .page_number = unit.page_number,
                .page_label = unit.page_label,
                .page_bbox = unit.page_bbox,
                .page_rotation = unit.page_rotation,
                .text_regions = unit.text_regions,
                .text_blocks = unit.text_blocks,
            },
        },
    };
    const repair = transition orelse return std.json.Stringify.valueAlloc(alloc, payload, .{});
    var out: std.Io.Writer.Allocating = .init(alloc);
    defer out.deinit();
    var json: std.json.Stringify = .{ .writer = &out.writer };
    json.beginObject() catch return error.OutOfMemory;
    json.objectField(repair_transition_field) catch return error.OutOfMemory;
    json.write(&repair.publication.transition(repair.parent, unit_fingerprint)) catch return error.OutOfMemory;
    inline for (@typeInfo(@TypeOf(payload)).@"struct".field_names) |name| {
        json.objectField(name) catch return error.OutOfMemory;
        json.write(@field(payload, name)) catch return error.OutOfMemory;
    }
    json.endObject() catch return error.OutOfMemory;
    return out.toOwnedSlice();
}

test "ordered artifact inventory typed unit payload owns fields and authenticates identity metadata and fingerprint" {
    const alloc = std.testing.allocator;
    var spans = [_]extraction.TranscriptSpan{.{ .char_start = 0, .char_end = 5, .start_ms = 10, .end_ms = 20, .speaker_index = 2 }};
    var regions = [_]extraction.TextRegion{.{ .span = .{ 0, 5 }, .bbox = .{ 1, 2, 3, 4 }, .font_size = 11, .bold = true, .italic = false }};
    var blocks = [_]extraction.TextBlock{.{ .span = .{ 0, 5 }, .bbox = .{ 1, 2, 3, 4 }, .reading_order = 0, .font_size = 11, .bold = true, .italic = false }};
    const unit: extraction.Unit = .{
        .unit_id = @constCast("unit\x00x"),
        .unit_type = @constCast("page"),
        .text = @constCast("hello"),
        .method = @constCast("text"),
        .source_path = @constCast("page/1"),
        .byte_length = 512,
        .native_text_quality = .{ .too_short = true, .trimmed_len = 5, .non_whitespace_chars = 5 },
        .native_text_diagnostics = .{
            .policy = .page,
            .semantic_coverage = .partial,
            .actual_text_replacements = 1,
            .unaligned_runs = 1,
            .source_run_count = 2,
            .emitted_run_count = 1,
            .outside_page_spans = 2,
            .invisible_spans = 3,
            .unpositioned_spans = 4,
            .has_nontext_visual = true,
        },
        .page_number = 7,
        .page_rotation = 90,
        .ocr_attempted = true,
        .ocr_used = true,
        .ocr_render_dpi = 150,
        .ocr_render_policy = .{ .sampling = .smooth, .resolved_profile = .smooth },
        .ocr_confidence = 0.75,
        .ocr_bbox = .{ 0, 1, 4, 8 },
        .transcript_used = true,
        .transcript_confidence = 0.5,
        .transcript_spans = &spans,
        .page_bbox = .{ 0, 0, 4, 8 },
        .text_regions = &regions,
        .text_blocks = &blocks,
        .char_start = 30,
        .char_end = 35,
    };
    const identity: Identity = .{ .document = "doc", .producer = "units", .unit = unit.unit_id };
    const fingerprint = try fingerprints.fingerprintAlloc(alloc, unit);
    defer alloc.free(fingerprint);
    const raw = try encodeAlloc(alloc, identity.document, identity.producer, unit, fingerprint, "input", "text/plain", .{ .range_id = "range:0", .route_status = "remote_committed", .owner_group_id = 9 });
    defer alloc.free(raw);
    var parsed = try decodeAlloc(alloc, raw, identity);
    defer parsed.deinit();
    try std.testing.expectEqualDeep(unit, parsed.unit);
    try std.testing.expectEqualStrings(fingerprint, parsed.fingerprint);
    try std.testing.expectEqual(@as(u64, 9), parsed.route.owner_group_id);
    const Check = struct {
        fn run(a: Allocator, original: extraction.Unit, expected: Identity) !void {
            var result = parse: {
                const fp = try fingerprints.fingerprintAlloc(a, original);
                defer a.free(fp);
                const bytes = try encodeAlloc(a, expected.document, expected.producer, original, fp, "input", "text/plain", .{ .range_id = "range:0" });
                defer a.free(bytes);
                break :parse try decodeAlloc(a, bytes, expected);
            };
            defer result.deinit();
            // Every typed slice survives releasing the raw JSON and digest.
            try std.testing.expectEqualDeep(original, result.unit);
        }
    };
    try std.testing.checkAllAllocationFailures(alloc, Check.run, .{ unit, identity });
    var wrong = identity;
    wrong.document = "other";
    try std.testing.expectError(error.InvalidDocumentExtractionManifest, decodeAlloc(alloc, raw, wrong));
    wrong = identity;
    wrong.producer = "other";
    try std.testing.expectError(error.InvalidDocumentExtractionManifest, decodeAlloc(alloc, raw, wrong));
    wrong = identity;
    wrong.unit = "other";
    try std.testing.expectError(error.InvalidDocumentExtractionManifest, decodeAlloc(alloc, raw, wrong));
    wrong = identity;
    wrong.fingerprint = "other";
    try std.testing.expectError(error.InvalidDocumentExtractionManifest, decodeAlloc(alloc, raw, wrong));
    for (0..12) |variant| {
        var json = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{ .allocate = .alloc_always });
        defer json.deinit();
        const owned = json.arena.allocator();
        switch (variant) {
            0 => try json.value.object.put(owned, "text", .{ .string = "jello" }),
            1 => try json.value.object.getPtr("provenance").?.object.put(owned, "text", .{ .string = "hello" }),
            2 => try json.value.object.put(owned, "byte_length", .{ .integer = 7 }),
            3 => try json.value.object.getPtr("provenance").?.object.put(owned, "method", .{ .string = "changed" }),
            4 => try json.value.object.put(owned, "_artifact_owner_group_id", .{ .integer = -1 }),
            5 => try json.value.object.put(owned, "_artifact_range_kind", .{ .string = "chunk" }),
            6 => try json.value.object.put(owned, "_artifact_unit_fingerprint", .{ .string = "unversioned" }),
            7 => try json.value.object.getPtr("provenance").?.object.getPtr("format_provenance").?.object.put(owned, "page_number", .{ .integer = 8 }),
            8 => try json.value.object.put(owned, "confidence", .{ .float = 0.1 }),
            9 => try json.value.object.put(owned, "_artifact_owner_group_id", .{ .integer = 0 }),
            10 => try json.value.object.put(owned, "_artifact_route_status", .{ .string = "local_committed" }),
            11 => try json.value.object.put(owned, "_artifact_route_status", .{ .string = "transferring" }),
            else => unreachable,
        }
        const invalid = try std.json.Stringify.valueAlloc(alloc, json.value, .{});
        defer alloc.free(invalid);
        try std.testing.expectError(error.InvalidDocumentExtractionManifest, decodeAlloc(alloc, invalid, identity));
    }
    try std.testing.expectError(error.InvalidDocumentExtractionManifest, encodeAlloc(alloc, identity.document, identity.producer, unit, fingerprint, "input", "text/plain", .{ .range_id = "range:0", .owner_group_id = 9 }));
    try std.testing.expectError(error.InvalidDocumentExtractionManifest, encodeAlloc(alloc, identity.document, identity.producer, unit, fingerprint, "input", "text/plain", .{ .range_id = "range:0", .route_status = "remote_committed" }));
}

test "ordered artifact inventory typed unit payload validates offsets before accepting a matching fingerprint" {
    const alloc = std.testing.allocator;
    const good: extraction.Unit = .{ .unit_id = @constCast("unit"), .unit_type = @constCast("text"), .text = @constCast("hello"), .method = @constCast("text") };
    const identity: Identity = .{ .document = "doc", .producer = "units", .unit = "unit" };
    const good_fp = try fingerprints.fingerprintAlloc(alloc, good);
    defer alloc.free(good_fp);
    const raw = try encodeAlloc(alloc, "doc", "units", good, good_fp, "input", "text/plain", .{ .range_id = "range" });
    defer alloc.free(raw);
    var parsed = try decodeAlloc(alloc, raw, identity);
    defer parsed.deinit();
    try std.testing.expectEqual(@as(usize, 0), parsed.unit.transcript_spans.len);
    for (0..4) |variant| {
        var invalid = good;
        var spans = [_]extraction.TranscriptSpan{.{ .char_start = 0, .char_end = 6, .start_ms = 20, .end_ms = 10 }};
        var regions = [_]extraction.TextRegion{.{ .span = .{ 0, 6 }, .bbox = .{ 0, 0, 1, 1 } }};
        switch (variant) {
            0 => invalid.char_start = 1,
            1 => {
                invalid.char_start = 1;
                invalid.char_end = 9;
            },
            2 => invalid.transcript_spans = &spans,
            3 => invalid.text_regions = &regions,
            else => unreachable,
        }
        const fp = try fingerprints.fingerprintAlloc(alloc, invalid);
        defer alloc.free(fp);
        const encoded = try encodeAlloc(alloc, "doc", "units", invalid, fp, "input", "text/plain", .{ .range_id = "range" });
        defer alloc.free(encoded);
        try std.testing.expectError(error.InvalidDocumentExtractionManifest, decodeAlloc(alloc, encoded, identity));
    }
}

test "content aware OCR fingerprints generated blocks separately from literal text" {
    const a = std.testing.allocator;
    var unit = extraction.Unit{ .unit_id = @constCast("page:1"), .unit_type = @constCast("page"), .text = @constCast("literal"), .method = @constCast("ocr_text"), .grounded_page_json = @constCast("{}") };
    const fp = try fingerprints.fingerprintAlloc(a, unit);
    defer a.free(fp);
    const raw = try encodeAlloc(a, "doc", "units", unit, fp, "input", "application/pdf", .{ .range_id = "range:0" });
    defer a.free(raw);
    var saved = try decodeAlloc(a, raw, .{ .document = "doc", .producer = "units", .unit = unit.unit_id });
    defer saved.deinit();
    try std.testing.expectEqualStrings("{}", saved.unit.grounded_page_json.?);
    unit.grounded_page_json = null;
    try std.testing.expect(!try fingerprints.matchesPersistedFingerprint(a, unit, fp));
}

test "OCR resume recovery diagnostics survive storage and detect tampering" {
    const a = std.testing.allocator;
    var unit = extraction.Unit{ .unit_id = @constCast("page:1"), .unit_type = @constCast("page"), .method = @constCast("ocr_text"), .text = @constCast("a"), .ocr_recovery = extraction.Recovery.init("test/reader", 2, .regions, .failed) };
    const fp = try fingerprints.fingerprintAlloc(a, unit);
    defer a.free(fp);
    const raw = try encodeAlloc(a, "doc", "units", unit, fp, "input", "application/pdf", .{ .range_id = "range:0" });
    defer a.free(raw);
    var saved = try decodeAlloc(a, raw, .{ .document = "doc", .producer = "units", .unit = unit.unit_id });
    defer saved.deinit();
    try std.testing.expectEqualDeep(unit.ocr_recovery, saved.unit.ocr_recovery);
    unit.ocr_recovery.?.calls = 1;
    try std.testing.expect(!try fingerprints.matchesPersistedFingerprint(a, unit, fp));
    unit.ocr_recovery = null;
    try std.testing.expect(!try fingerprints.matchesPersistedFingerprint(a, unit, fp));
}

test "OCR sampling unit payload roundtrip authenticates rendering policy" {
    const a = std.testing.allocator;
    const unit = extraction.Unit{ .unit_id = @constCast("page:1"), .unit_type = @constCast("page"), .text = @constCast("text"), .method = @constCast("ocr_text"), .ocr_render_policy = .{ .sampling = .smooth, .resolved_profile = .smooth } };
    const id = Identity{ .document = "doc", .producer = "units", .unit = unit.unit_id };
    const fingerprint = try fingerprints.fingerprintAlloc(a, unit);
    defer a.free(fingerprint);
    const bytes = try encodeAlloc(a, id.document, id.producer, unit, fingerprint, "input", "application/pdf", .{ .range_id = "range:0" });
    defer a.free(bytes);
    var decoded = try decodeAlloc(a, bytes, id);
    defer decoded.deinit();
    try std.testing.expectEqualDeep(unit.ocr_render_policy, decoded.unit.ocr_render_policy);
    var changed = try std.json.parseFromSlice(std.json.Value, a, bytes, .{});
    defer changed.deinit();
    try changed.value.object.getPtr("ocr_render_policy").?.object.put(changed.arena.allocator(), "sampling", .{ .string = "pdf" });
    const altered = try std.json.Stringify.valueAlloc(a, changed.value, .{});
    defer a.free(altered);
    try std.testing.expectError(error.InvalidDocumentExtractionManifest, decodeAlloc(a, altered, id));
}

test "OCR sampling persisted v5 units authenticate before child work during migration" {
    const a = std.testing.allocator;
    const raw = @embedFile("testdata/unit_v5.json");
    const identity: Identity = .{ .document = "doc", .producer = "units", .unit = "page-1" };
    var decoded = try decodeAlloc(a, raw, identity);
    defer decoded.deinit();
    try std.testing.expectEqualStrings("duf5:acda8ad8765b4ad978ed1792837bb279b11ea01f7a3509605320b8b26d1c7122", decoded.fingerprint);
    try std.testing.expectEqualStrings("hello world", decoded.unit.text);
    try std.testing.expect(decoded.unit.ocr_render_policy == null);
    try std.testing.expect(!fingerprints.isCurrent(decoded.fingerprint));
    try std.testing.expect(!fingerprints.stateVersionIsCurrent(.{ .integer = 5 }));
    const fingerprint = try fingerprints.fingerprintAlloc(a, decoded.unit);
    defer a.free(fingerprint);
    const updated = try encodeAlloc(a, "doc", "units", decoded.unit, fingerprint, "input", "text/plain", decoded.route);
    defer a.free(updated);
    var current = try decodeAlloc(a, updated, identity);
    defer current.deinit();
    try std.testing.expect(fingerprints.isCurrent(current.fingerprint));
}

test "OCR sampling persisted v5 refuses tampering unknown versions and unhashed policy" {
    const a = std.testing.allocator;
    const raw = @embedFile("testdata/unit_v5.json");
    const identity: Identity = .{ .document = "doc", .producer = "units", .unit = "page-1" };
    for (0..7) |variant| {
        var parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{ .allocate = .alloc_always });
        defer parsed.deinit();
        const owned = parsed.arena.allocator();
        const object = &parsed.value.object;
        const provenance = &object.getPtr("provenance").?.object;
        const format = &provenance.getPtr("format_provenance").?.object;
        switch (variant) {
            0 => try object.put(owned, "text", .{ .string = "jello world" }),
            1 => try object.put(owned, "_artifact_unit_fingerprint", .{ .string = "duf7:acda8ad8765b4ad978ed1792837bb279b11ea01f7a3509605320b8b26d1c7122" }),
            2 => try object.put(owned, "ocr_render_policy", .null),
            3 => try provenance.put(owned, "ocr_render_policy", .null),
            4 => try format.put(owned, "ocr_render_policy", .null),
            5 => {
                try object.put(owned, "method", .{ .string = "different" });
                try provenance.put(owned, "method", .{ .string = "different" });
                try format.put(owned, "extraction_method", .{ .string = "different" });
            },
            6 => try object.put(owned, "_artifact_unit_fingerprint", .{ .string = "duf5:bcda8ad8765b4ad978ed1792837bb279b11ea01f7a3509605320b8b26d1c7122" }),
            else => unreachable,
        }
        const changed = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
        defer a.free(changed);
        try std.testing.expectError(error.InvalidDocumentExtractionManifest, decodeAlloc(a, changed, identity));
    }
    const Check = struct {
        fn run(allocator: Allocator) !void {
            var decoded = try decodeAlloc(allocator, raw, identity);
            defer decoded.deinit();
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Check.run, .{});
}

test "page repair retries authenticate a partially promoted unit against the observed generation" {
    const a = std.testing.allocator;
    const unit: extraction.Unit = .{ .unit_id = @constCast("page:000001"), .unit_type = @constCast("page"), .text = @constCast("changed"), .method = @constCast("ocr_repair"), .reader_model = @constCast("model"), .reader_revision = @constCast("revision") };
    const publication: RepairPublication = .{ .generation = 4, .source_fingerprint = "source" };
    const fingerprint = try fingerprints.fingerprintAlloc(a, unit);
    defer a.free(fingerprint);
    const raw = try encodeWithTransitionAlloc(a, "doc", "pages", unit, fingerprint, "pdf", "application/pdf", .{ .range_id = "r" }, .{ .publication = publication, .parent = "original" });
    defer a.free(raw);
    var expected: Identity = .{ .document = "doc", .producer = "pages", .unit = unit.unit_id, .fingerprint = "original", .repair_publication = publication };
    var accepted = try decodeAlloc(a, raw, expected);
    accepted.deinit();
    expected.repair_publication.?.generation += 1;
    try std.testing.expectError(error.InvalidDocumentExtractionManifest, decodeAlloc(a, raw, expected));
    expected.repair_publication = publication;
    expected.fingerprint = "different parent";
    try std.testing.expectError(error.InvalidDocumentExtractionManifest, decodeAlloc(a, raw, expected));
    expected.fingerprint = "original";
    expected.repair_publication = null;
    try std.testing.expectError(error.InvalidDocumentExtractionManifest, decodeAlloc(a, raw, expected));
}

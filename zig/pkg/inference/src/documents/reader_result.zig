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

//! Decode ordinary reader reports into the document representation. Structured
//! reports are authoritative; legacy text/region reports use the same path.
const std = @import("std");
const platform = @import("antfly_platform");
const c = @import("contract.zig");
const ir = @import("representation.zig");
const readers = @import("antfly_readers");
const executor = @import("executor.zig");
const output = @import("antfly_documents").output;
const A = std.mem.Allocator;
const V = std.json.Value;

fn field(value: V, key: []const u8) ?V {
    return if (value == .object) value.object.get(key) else null;
}
fn present(value: ?V) ?V {
    const item = value orelse return null;
    return if (item == .null) null else item;
}
fn text(value: V) error{InvalidDocumentModelResult}![]const u8 {
    return if (value == .string) value.string else error.InvalidDocumentModelResult;
}
fn optionalText(value: ?V) error{InvalidDocumentModelResult}!?[]const u8 {
    return if (present(value)) |item| try text(item) else null;
}
fn parse(a: A, bytes: []const u8) !V {
    return std.json.parseFromSliceLeaky(V, a, bytes, .{ .duplicate_field_behavior = .@"error", .parse_numbers = false }) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.InvalidDocumentModelResult,
    };
}
fn typed(comptime T: type, a: A, value: V) !T {
    return std.json.parseFromValueLeaky(T, a, value, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.InvalidDocumentModelResult,
    };
}
fn origin(a: A, value: V, parent: c.Origin) !c.Origin {
    const declared = if (present(field(value, "origin"))) |item| try typed(c.Origin, a, item) else null;
    return ir.inheritOrigin(declared, parent);
}

const documents = @import("antfly_documents").types;

fn validAttribution(proof: documents.ReaderAttribution) bool {
    if (proof.model.len == 0 or proof.model.len > 512 or (proof.revision.len != 40 and proof.revision.len != 64)) return false;
    for (proof.model) |byte| if (byte <= ' ' or byte == 0x7f or byte == '@') return false;
    for (proof.revision) |byte| if (!std.ascii.isHex(byte)) return false;
    return true;
}

fn attribution(a: A, value: ?V) error{OutOfMemory}!?documents.ReaderAttribution {
    const item = present(value) orelse return null;
    const proof = typed(documents.ReaderAttribution, a, item) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.InvalidDocumentModelResult => return null,
    };
    return if (validAttribution(proof)) proof else null;
}

fn readerEvidence(a: A, value: ?V) error{OutOfMemory}![]const documents.ReaderEvidence {
    const items = present(value) orelse return &.{};
    if (items != .array or items.array.items.len > 16) return &.{};
    const evidence = typed([]const documents.ReaderEvidence, a, items) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.InvalidDocumentModelResult => return &.{},
    };
    for (evidence) |proof| {
        if (proof.kind == .native_text) {
            if (proof.reader_alias != null or proof.reader_attribution != null) return &.{};
        } else {
            const name = proof.reader_alias orelse return &.{};
            if (name.len == 0 or name.len > 512) return &.{};
            for (name) |byte| if (byte <= ' ' or byte == 0x7f) return &.{};
            if (proof.reader_attribution) |reader| if (!validAttribution(reader)) return &.{};
        }
    }
    return evidence;
}

fn hasReaderOverrides(regions: []const c.Region) bool {
    for (regions) |region| {
        if (region.reader_attribution != null or region.reader_evidence.len != 0 or region.validated or hasReaderOverrides(region.children)) return true;
    }
    return false;
}

/// A pin can identify a leaf response that supplies no model metadata. A
/// composed response owns its contributor map, including unknown ranges.
pub fn applyConfiguredAttribution(candidate: *executor.Candidate, configured: ?documents.ReaderAttribution) void {
    if (candidate.base_reader_attribution != null or hasReaderOverrides(candidate.regions)) {
        candidate.base_reader_attribution = candidate.base_reader_attribution orelse candidate.reader_attribution;
        candidate.reader_attribution = null;
        return;
    }
    candidate.reader_attribution = candidate.reader_attribution orelse configured;
}

pub fn decode(a: A, result: readers.Result, binding: c.Binding, limit: usize, byte_limit: usize, transform: c.Transform, offset: [2]f64) !executor.Candidate {
    var root = if (result.document_json) |json| try parse(a, json) else V{ .object = .{} };
    if (root != .object) return error.InvalidDocumentModelResult;
    // The ordinary boundary already owns these buffers in the item arena. Do
    // not serialize or deep-copy them again before the executor accepts them.
    if (!root.object.contains("text")) try root.object.put(a, "text", .{ .string = result.text });
    if (!root.object.contains("regions") and result.regions.len != 0) {
        if (result.regions.len > limit) return error.DocumentRegionLimitExceeded;
        var regions = std.json.Array.init(a);
        for (result.regions) |region| {
            var obj: std.json.ObjectMap = .empty;
            try obj.put(a, "text", .{ .string = region.text });
            if (region.id) |id| try obj.put(a, "id", .{ .integer = id });
            if (region.label) |label| try obj.put(a, "label", .{ .string = label });
            if (region.coordinate_space) |space| try obj.put(a, "coordinate_space", .{ .string = space });
            if (region.confidence) |score| try obj.put(a, "confidence", .{ .float = score });
            if (region.bbox) |box| {
                var bbox = std.json.Array.init(a);
                for (box) |v| try bbox.append(.{ .float = v });
                try obj.put(a, "bbox", .{ .array = bbox });
            }
            try regions.append(.{ .object = obj });
        }
        try root.object.put(a, "regions", .{ .array = regions });
    }
    if (!root.object.contains("fields")) if (result.fields_json) |json| try root.object.put(a, "fields", try parse(a, json));
    _ = try output.measure(root, byte_limit);
    try validateStructures(root, limit);
    const content = try text(field(root, "text").?);
    if (!std.mem.eql(u8, content, result.text)) return error.InvalidDocumentModelResult;
    const parent_origin = try origin(a, root, binding.output_origin);
    const regions = try decodeRegions(a, present(field(root, "regions")), parent_origin, binding.model);
    const tables = try decodeTables(a, present(field(root, "tables")), parent_origin);
    try ir.transformRegions(regions, transform, offset, false);
    try ir.transformTables(tables, transform, offset, false);
    const status = if (present(field(root, "status"))) |value| try typed(c.Status, a, value) else null;
    return .{
        .text = content,
        .model = binding.model,
        .reader_attribution = try attribution(a, field(root, "reader_attribution")),
        .base_reader_attribution = try attribution(a, field(root, "base_reader_attribution")),
        .reader_evidence = try readerEvidence(a, field(root, "reader_evidence")),
        .origin = parent_origin,
        .regions = regions,
        .tables = tables,
        .blocks = if (present(field(root, "blocks"))) |items| try typed([]const @import("antfly_documents").tabular.Block, a, items) else &.{},
        .findings = if (present(field(root, "findings"))) |items| try typed([]const []const u8, a, items) else &.{},
        .fields = present(field(root, "fields")),
        // Neither a flattened completion nor a structured status may upgrade
        // an incomplete report supplied by the other representation.
        .truncated = result.completion == .length or status == .truncated,
        .status = if (result.completion == .unresolved) .unresolved else status,
    };
}

/// Bound retained structured pages before building a typed table view.
pub fn validateStructures(root: V, limit: usize) !void {
    var budget = Budget{ .regions = limit, .tables = limit, .cells = limit };
    try budget.checkRegions(present(field(root, "regions")), 0);
    try budget.checkTables(present(field(root, "tables")));
    for ([_][]const u8{ "blocks", "findings" }) |key| if (present(field(root, key))) |items| {
        if (items != .array) return error.InvalidDocumentModelResult;
        if (items.array.items.len > limit) return error.DocumentRegionLimitExceeded;
    };
}

const Budget = struct {
    regions: usize,
    tables: usize,
    cells: usize,
    fn array(value: V) ![]const V {
        if (value != .array) return error.InvalidDocumentModelResult;
        return value.array.items;
    }
    fn checkRegions(self: *Budget, value: ?V, depth: usize) error{ InvalidDocumentModelResult, DocumentRegionLimitExceeded }!void {
        const items = try array(value orelse return);
        if (depth > 16 or items.len > self.regions) return error.DocumentRegionLimitExceeded;
        self.regions -= items.len;
        for (items) |region| {
            if (region != .object) return error.InvalidDocumentModelResult;
            try self.checkTables(present(field(region, "tables")));
            try self.checkRegions(present(field(region, "children")), depth + 1);
        }
    }
    fn checkTables(self: *Budget, value: ?V) error{ InvalidDocumentModelResult, DocumentRegionLimitExceeded }!void {
        const items = try array(value orelse return);
        if (items.len > self.tables) return error.DocumentRegionLimitExceeded;
        self.tables -= items.len;
        for (items) |table| {
            const cells = try array(field(table, "cells") orelse return error.InvalidDocumentModelResult);
            if (cells.len > self.cells) return error.DocumentRegionLimitExceeded;
            self.cells -= cells.len;
        }
    }
};

fn decodeRegions(a: A, value: ?V, parent_origin: c.Origin, model: []const u8) error{ OutOfMemory, InvalidDocumentModelResult }![]c.Region {
    const items = (value orelse return &.{}).array.items;
    const out = try a.alloc(c.Region, items.len);
    // Decode shallow fields once; children/tables share the preflight's single
    // page-wide allowances and strings/JSON fields borrow the parsed arena.
    const Shallow = struct {
        id: ?usize = null,
        bbox: ?[4]f64 = null,
        confidence: ?f64 = null,
        validated: bool = false,
        text_start: ?usize = null,
        text_end: ?usize = null,
    };
    for (items, out, 0..) |item, *region, index| {
        const decoded = try typed(Shallow, a, item);
        const effective_origin = try origin(a, item, parent_origin);
        region.* = .{
            .id = decoded.id orelse index,
            .text = try text(field(item, "text") orelse return error.InvalidDocumentModelResult),
            .bbox = decoded.bbox,
            .confidence = decoded.confidence,
            .label = try optionalText(field(item, "label")),
            .model = (try optionalText(field(item, "model"))) orelse model,
            .reader_attribution = try attribution(a, field(item, "reader_attribution")),
            .reader_evidence = try readerEvidence(a, field(item, "reader_evidence")),
            .validated = decoded.validated,
            .text_start = decoded.text_start,
            .text_end = decoded.text_end,
            .fields = present(field(item, "fields")),
            .origin = effective_origin,
            .children = try decodeRegions(a, present(field(item, "children")), effective_origin, model),
            .tables = try decodeTables(a, present(field(item, "tables")), effective_origin),
        };
    }
    return out;
}
fn decodeTables(a: A, value: ?V, parent_origin: c.Origin) error{ OutOfMemory, InvalidDocumentModelResult }![]c.Table {
    const items = (value orelse return &.{}).array.items;
    const tables = try a.alloc(c.Table, items.len);
    const Shape = struct { id: usize, region_id: ?usize = null, projection: bool = false, rows: usize, columns: usize };
    const CellShape = struct { row: usize, column: usize, row_span: usize = 1, column_span: usize = 1, bbox: ?[4]f64 = null, header: ?bool = null, shared_formula_id: ?u32 = null };
    for (items, tables) |item, *table| {
        const shape = try typed(Shape, a, item);
        const raw_cells = field(item, "cells").?.array.items;
        const cells = try a.alloc(c.Cell, raw_cells.len);
        for (raw_cells, cells) |raw, *cell| {
            const geometry = try typed(CellShape, a, raw);
            cell.* = .{
                .row = geometry.row,
                .column = geometry.column,
                .row_span = geometry.row_span,
                .column_span = geometry.column_span,
                .bbox = geometry.bbox,
                .header = geometry.header,
                .text = try text(field(raw, "text") orelse return error.InvalidDocumentModelResult),
                .shared_formula_id = geometry.shared_formula_id,
                .formula = try optionalText(field(raw, "formula")),
                .value = present(field(raw, "value")),
            };
        }
        table.* = .{ .id = shape.id, .region_id = shape.region_id, .projection = shape.projection, .rows = shape.rows, .columns = shape.columns, .cells = cells, .origin = try origin(a, item, parent_origin) };
        try table.validate();
    }
    return tables;
}

test "document reader reports preserve nested provenance fields tables and nullable geometry" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const work = arena.allocator();
    const json =
        \\{"text":"caption","origin":"interpretation","status":"complete","fields":{"amount":9007199254740993.01},"regions":[{"id":42,"text":"caption","bbox":null,"origin":"native","children":[{"id":7,"text":"caption","bbox":[0,0,1,1],"origin":"transcription","validated":true,"fields":{"amount":9007199254740993.01},"tables":[{"id":9,"region_id":7,"rows":1,"columns":1,"cells":[{"row":0,"column":0,"text":"caption","bbox":[0,0,1,1]}]}]}]}],"tables":[{"id":3,"rows":1,"columns":1,"cells":[{"row":0,"column":0,"text":"caption","bbox":null}]}]}
    ;
    const report = try decode(work, .{ .text = "caption", .document_json = json }, .{ .name = "leaf", .model = "hosted", .operation = .read }, 4, 8192, .{ .matrix = .{ 2, 0, 0, 0, 3, 0, 0, 0, 1 } }, .{ 10, 20 });
    try std.testing.expectEqual(c.Origin.interpretation, report.origin);
    try std.testing.expectEqual(c.Origin.interpretation, report.regions[0].origin);
    try std.testing.expectEqual(@as(usize, 42), report.regions[0].id);
    try std.testing.expect(report.regions[0].bbox == null);
    const child = report.regions[0].children[0];
    try std.testing.expectEqual(c.Origin.interpretation, child.origin);
    try std.testing.expect(child.validated);
    try std.testing.expectEqual(@as(usize, 7), child.id);
    try std.testing.expectEqual([4]f64{ 20, 60, 22, 63 }, child.bbox.?);
    try std.testing.expectEqual([4]f64{ 20, 60, 22, 63 }, child.tables[0].cells[0].bbox.?);
    try std.testing.expectEqual(c.Origin.interpretation, child.tables[0].origin);
    try std.testing.expectEqual(c.Origin.interpretation, report.tables[0].origin);
    try std.testing.expect(report.tables[0].cells[0].bbox == null);
    try std.testing.expectEqualStrings("9007199254740993.01", report.fields.?.object.get("amount").?.number_string);
    try std.testing.expectEqualStrings("9007199254740993.01", child.fields.?.object.get("amount").?.number_string);
    // Evidence policy must still reject interpreted text as a literal source.
    var item = try parse(work,
        \\{"structures":{"record":[{"value":{"value":"caption","start":0,"end":7}}]}}
    );
    const metadata = try parse(work, try std.json.Stringify.valueAlloc(work, .{ .source_id = "receipt", .segments = .{.{ .number = 1, .start = 0, .end = 7, .origin = report.origin, .regions = report.regions }} }, .{}));
    try std.testing.expect(!try @import("evidence.zig").attach(work, &item, "caption", metadata, true, false));
}

test "document reader reports keep nonliteral provenance through binding overrides and nested transforms" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const json =
        \\{"text":"caption","origin":"derived","regions":[{"id":42,"text":"caption","origin":"estimated","children":[{"id":7,"text":"caption","origin":"native"}]}]}
    ;
    const report = try decode(a, .{ .text = "caption", .document_json = json }, .{ .name = "leaf", .model = "hosted", .operation = .read, .output_origin = .interpretation }, 4, 8192, .{}, .{ 0, 0 });
    try std.testing.expectEqual(c.Origin.derived, report.origin);
    try std.testing.expectEqual(c.Origin.estimated, report.regions[0].origin);
    try std.testing.expectEqual(c.Origin.estimated, report.regions[0].children[0].origin);
    try ir.transformRegions(@constCast(report.regions), .{}, .{ 0, 0 }, true);
    try std.testing.expectEqual(c.Origin.estimated, report.regions[0].children[0].origin);
}

test "document legacy reader reports accept missing geometry and preserve completion" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const binding = c.Binding{ .name = "leaf", .model = "legacy", .operation = .read };
    const report = try decode(a, .{ .text = "caption", .completion = .length, .regions = &.{ .{ .text = "caption" }, .{ .text = "caption" } } }, binding, 4, 8192, .{}, .{ 0, 0 });
    try std.testing.expect(report.truncated);
    try std.testing.expectEqual(c.Origin.transcription, report.origin);
    try std.testing.expectEqual(@as(usize, 1), report.regions[1].id);
    try std.testing.expect(report.regions[0].bbox == null and report.regions[1].bbox == null);
    const incomplete = try decode(a, .{ .text = "caption", .completion = .unresolved, .document_json = "{\"text\":\"caption\",\"status\":\"complete\"}" }, binding, 4, 8192, .{}, .{ 0, 0 });
    try std.testing.expectEqual(c.Status.unresolved, incomplete.status.?);
    try std.testing.expectError(error.InvalidDocumentRegion, decode(a, .{ .text = "caption", .regions = &.{.{ .text = "caption", .bbox = .{ 0, 0, 0, 1 } }} }, binding, 4, 8192, .{}, .{ 0, 0 }));
}

test "document reader reports bound structures before typed allocation" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try parse(a,
        \\{"regions":[{"text":"x","tables":[{"cells":[{}]}],"children":[{"text":"x","tables":[{"cells":[{}]}]}]}],"tables":[{"cells":[{}]}]}
    );
    var regions = Budget{ .regions = 1, .tables = 8, .cells = 8 };
    try std.testing.expectError(error.DocumentRegionLimitExceeded, regions.checkRegions(field(root, "regions"), 0));
    var tables = Budget{ .regions = 8, .tables = 1, .cells = 8 };
    try std.testing.expectError(error.DocumentRegionLimitExceeded, tables.checkRegions(field(root, "regions"), 0));
    var cells = Budget{ .regions = 8, .tables = 8, .cells = 1 };
    try std.testing.expectError(error.DocumentRegionLimitExceeded, cells.checkRegions(field(root, "regions"), 0));
    var shared = Budget{ .regions = 2, .tables = 2, .cells = 2 };
    try shared.checkRegions(field(root, "regions"), 0);
    try std.testing.expectError(error.DocumentRegionLimitExceeded, shared.checkTables(field(root, "tables")));
    const binding = c.Binding{ .name = "leaf", .model = "legacy", .operation = .read };
    try std.testing.expectError(error.DocumentOutputTooLarge, decode(a, .{ .text = "caption", .document_json = "{\"text\":\"caption\"}" }, binding, 4, 1, .{}, .{ 0, 0 }));
}

test "document reader typed structures borrow parsed text and fields" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const value = try parse(a,
        \\[{"id":1,"text":"caption","label":"table","model":"leaf","fields":{"amount":9007199254740993.01},"tables":[{"id":2,"rows":1,"columns":1,"cells":[{"row":0,"column":0,"text":"caption"}]}]}]
    );
    const regions = try decodeRegions(a, value, .transcription, "default");
    const raw = value.array.items[0];
    try std.testing.expect(regions[0].text.ptr == raw.object.get("text").?.string.ptr);
    try std.testing.expect(regions[0].label.?.ptr == raw.object.get("label").?.string.ptr);
    try std.testing.expect(regions[0].fields.?.object.values().ptr == raw.object.get("fields").?.object.values().ptr);
    const cell_text = raw.object.get("tables").?.array.items[0].object.get("cells").?.array.items[0].object.get("text").?.string;
    try std.testing.expect(regions[0].tables[0].cells[0].text.ptr == cell_text.ptr);
}

test "document reader allocation failures release partial structured decoding" {
    const Runner = struct {
        fn run(backing: A) !void {
            var arena = std.heap.ArenaAllocator.init(backing);
            defer arena.deinit();
            _ = try decode(arena.allocator(), .{ .text = "caption", .document_json =
                \\{"text":"caption","origin":"interpretation","regions":[{"id":7,"text":"caption","bbox":null,"children":[{"id":9,"text":"caption"}]}],"tables":[{"id":2,"rows":1,"columns":1,"cells":[{"row":0,"column":0,"text":"caption"}]}]}
            }, .{ .name = "leaf", .model = "hosted", .operation = .read }, 4, 8192, .{}, .{ 0, 0 });
        }
    };
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

test "reader reports preserve mixed contributors across the native adapter boundary" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const binding: c.Binding = .{ .name = "reader", .model = "router", .operation = .read };
    const configured: documents.ReaderAttribution = .{ .model = "router", .revision = "0123456789abcdef0123456789abcdef01234567", .revision_source = .configured };
    const json =
        \\{"text":"A B","status":"complete","base_reader_attribution":{"model":"acme/initial:safetensors","revision":"0123456789abcdef0123456789abcdef01234567","revision_source":"configured"},"regions":[{"text":"B","text_start":2,"text_end":3,"validated":true,"reader_attribution":{"model":"acme/replacement:safetensors","revision":"1123456789abcdef0123456789abcdef01234567","revision_source":"configured"},"reader_evidence":[{"kind":"native_text"}]}]}
    ;
    var composed = try decode(a, .{ .text = "A B", .document_json = json }, binding, 16, 16384, .{}, .{ 0, 0 });
    applyConfiguredAttribution(&composed, configured);
    try std.testing.expect(composed.reader_attribution == null);
    try std.testing.expectEqualStrings("acme/initial:safetensors", composed.base_reader_attribution.?.model);
    try std.testing.expectEqualStrings("acme/replacement:safetensors", composed.regions[0].reader_attribution.?.model);
    try std.testing.expectEqual(.native_text, composed.regions[0].reader_evidence[0].kind);
    var plain = try decode(a, .{ .text = "A B" }, binding, 16, 16384, .{}, .{ 0, 0 });
    applyConfiguredAttribution(&plain, configured);
    try std.testing.expectEqualStrings("router", plain.reader_attribution.?.model);
}

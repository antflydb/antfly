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

test {
    _ = @import("storage/db/enrichment/document_extraction_completion.zig");
    _ = @import("storage/db/enrichment/document_extraction.zig");
    _ = @import("storage/db/enrichment/document_unit_payload.zig");
    _ = @import("storage/db/artifact_seed_chunks.zig");
    _ = @import("storage/db/artifact_seeds.zig");
    _ = @import("storage/db/enrichment/pdf_page_review.zig");
    _ = @import("storage/db/enrichment/ocr_region_recovery.zig");
    _ = @import("storage/db/enrichment/ocr_routing.zig");
}

test "document table publication round trips native cells and the shared OCR fixture" {
    const std = @import("std");
    const docs = @import("antfly_documents");
    const extraction = @import("storage/db/enrichment/document_extraction.zig");
    const payload = @import("storage/db/enrichment/document_unit_payload.zig");
    const hashes = @import("storage/db/enrichment/document_unit_fingerprint.zig");
    const a = std.testing.allocator;
    inline for (.{ "inventory.csv", "inventory.xlsx", "inventory-ocr.md" }) |filename| {
        const ocr = std.mem.endsWith(u8, filename, ".md");
        const source = docs.fixtures.get(filename);
        const mime = if (ocr) "text/plain" else if (std.mem.endsWith(u8, filename, ".csv")) "text/csv; header=present" else "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";
        var result = try extraction.extractDownloadedAlloc(a, .{ .content_type = mime, .data = source }, filename, .{});
        defer result.deinit(a);
        if (std.mem.endsWith(u8, filename, ".xlsx")) {
            try std.testing.expectEqual(@as(usize, 2), result.units.len);
            try std.testing.expectEqualStrings("Line Items", result.units[0].source_path.?);
            try std.testing.expectEqualStrings("Notes", result.units[1].source_path.?);
        }
        const unit = &result.units[0];
        unit.ocr_used = ocr;
        const digest = try hashes.fingerprintAlloc(a, unit.*);
        defer a.free(digest);
        const wire = try payload.encodeAlloc(a, "inventory", "units", unit.*, digest, filename, mime, .{ .range_id = "r0" });
        defer a.free(wire);
        var saved = try payload.decodeAlloc(a, wire, .{ .document = "inventory", .producer = "units", .unit = unit.unit_id, .fingerprint = digest });
        defer saved.deinit();
        var parsed = try std.json.parseFromSlice(std.json.Value, a, wire, .{});
        defer parsed.deinit();
        const tables = parsed.value.object.get("tables").?.array.items;
        try std.testing.expectEqualStrings(if (ocr) "transcription" else "native", tables[0].object.get("origin").?.string);
        if (ocr) {
            const report = try docs.tabular.reportAlloc(a, source, 0);
            defer a.free(report);
            var read = try std.json.parseFromSlice(std.json.Value, a, report, .{});
            defer read.deinit();
            for ([_][]const u8{ "tables", "blocks", "findings" }) |field| {
                const actual = try std.json.Stringify.valueAlloc(a, parsed.value.object.get(field).?, .{});
                defer a.free(actual);
                const expected = try std.json.Stringify.valueAlloc(a, read.value.object.get(field).?, .{});
                defer a.free(expected);
                try std.testing.expectEqualStrings(expected, actual);
            }
            try std.testing.expectEqualStrings("interpretation", tables[1].object.get("origin").?.string);
            try std.testing.expectEqualStrings(source, saved.unit.text);
        } else try std.testing.expectEqualStrings(unit.tables_json.?, saved.unit.tables_json.?);
    }
}

test "document table publication retains searchable CSV after the grid limit" {
    const std = @import("std");
    const extraction = @import("storage/db/enrichment/document_extraction.zig");
    const payload = @import("storage/db/enrichment/document_unit_payload.zig");
    const a = std.testing.allocator;
    const line = "x,x,x,x,x,x,x,x,x,x,x,x,x,x,x,x,x,x,x,x\n";
    const bytes = try a.alloc(u8, line.len * 50001);
    defer a.free(bytes);
    for (0..50001) |i| @memcpy(bytes[i * line.len ..][0..line.len], line);
    var result = try extraction.extractDownloadedAlloc(a, .{ .content_type = "text/csv", .data = bytes }, "large.csv", .{});
    defer result.deinit(a);
    const wire = try payload.encodeAlloc(a, "large", "units", result.units[0], "hash", "large.csv", "text/csv", .{ .range_id = "r0" });
    defer a.free(wire);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, wire, .{});
    defer parsed.deinit();
    const record = parsed.value.object;
    try std.testing.expectEqualStrings(bytes, record.get("text").?.string);
    try std.testing.expectEqual(@as(usize, 0), record.get("tables").?.array.items.len);
    try std.testing.expectEqualStrings("csv_cell_limit_exceeded", record.get("findings").?.array.items[0].string);
}

test "document table publication declared CSV cells take precedence over HTML and PDF sniffing" {
    const std = @import("std");
    const extraction = @import("storage/db/enrichment/document_extraction.zig");
    const a = std.testing.allocator;
    for ([_][]const u8{ "<html>,Value\r\nexample,1", "%PDF-,Value\r\nexample,1" }) |bytes| {
        const mime = "text/csv; header=present";
        try std.testing.expect(!extraction.resolvesToPdf(.{}, "upload", mime, bytes));
        var result = try extraction.extractDownloadedAlloc(a, .{ .content_type = mime, .data = bytes }, "upload", .{});
        defer result.deinit(a);
        try std.testing.expectEqualStrings("csv", result.route_type);
        try std.testing.expect(result.units[0].tables_json != null);
        try std.testing.expectEqualStrings(bytes, result.units[0].text);
    }
}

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
const Value = std.json.Value;

fn child(parent: *Value, name: []const u8) ?*Value {
    if (parent.* != .object) return null;
    return parent.object.getPtr(name);
}
fn ocrConfig(root: *Value) ?*Value {
    const kind = child(root, "type") orelse return null;
    if (kind.* != .string or !std.mem.eql(u8, kind.string, "document_extraction")) return null;
    const ocr = child(child(root, "config") orelse return null, "ocr") orelse return null;
    return if (ocr.* == .object) ocr else null;
}

/// Only normalize newly supplied typed producers. Catalog reads and
/// execution-only updates must never reinterpret a stored recipe.
pub fn newProducer(a: std.mem.Allocator, raw: []const u8) !?[]u8 {
    if (std.mem.indexOf(u8, raw, "\"ocr\"") == null) return null;
    var parsed = try std.json.parseFromSlice(Value, a, raw, .{ .parse_numbers = false });
    defer parsed.deinit();
    const ocr = ocrConfig(&parsed.value) orelse return null;
    const scratch = parsed.arena.allocator();
    if (!ocr.object.contains("render")) try ocr.object.put(scratch, "render", .{ .object = .{} });
    const render = ocr.object.getPtr("render").?;
    if (render.* != .object or render.object.contains("resolution")) return null;
    try render.object.put(scratch, "resolution", .{ .string = "model_input" });
    return try std.json.Stringify.valueAlloc(a, parsed.value, .{});
}

/// Only return known policy values. Never copy provider configuration,
/// arbitrary strings, headers, prompts, paths or credential references.
pub fn describe(arena: std.mem.Allocator, raw: []const u8) !?Value {
    if (raw.len == 0) return null;
    var root = std.json.parseFromSliceLeaky(Value, arena, raw, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return null,
    };
    const ocr = ocrConfig(&root) orelse return null;
    const render = child(ocr, "render");
    var result = Value{ .object = .{} };
    const resolution = if (render) |r| child(r, "resolution") else null;
    const adaptive = if (resolution) |v| v.* == .string and std.mem.eql(u8, v.string, "model_input") else false;
    try result.object.put(arena, "resolution", .{ .string = if (adaptive) "model_input" else "requested_dpi" });
    if (render) |r| for ([_][]const u8{ "dpi", "max_pixels", "max_dimension" }) |key| {
        if (child(r, key)) |v| if (v.* == .integer and v.integer > 0) try result.object.put(arena, key, v.*);
    };
    if (child(ocr, "reader")) |reader| {
        if (child(reader, "model")) |v| if (v.* == .string) {
            const digest = std.crypto.hash.sha2.Sha256;
            var hash: [32]u8 = undefined;
            digest.hash(v.string, &hash, .{});
            try result.object.put(arena, "model_sha256", .{ .string = try std.fmt.allocPrint(arena, "{x}", .{&hash}) });
        };
        if (child(reader, "max_tokens")) |v| if (v.* == .integer and v.integer > 0) try result.object.put(arena, "reader_max_tokens", v.*);
    }
    return result;
}

test "adaptive OCR is persisted on creation only and diagnostics omit private fields" {
    const a = std.testing.allocator;
    const raw =
        \\{"type":"document_extraction","config":{"ocr":{"reader":{"model":"private","api_key":"private","parameter":9007199254740993.01},"render":{"dpi":150}}}}
    ;
    const normalized = (try newProducer(a, raw)).?;
    defer a.free(normalized);
    try std.testing.expect(std.mem.indexOf(u8, normalized, "9007199254740993.01") != null);
    try std.testing.expect(try newProducer(a, normalized) == null);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const b = arena.allocator();
    const before = (try describe(b, raw)).?;
    try std.testing.expectEqualStrings("requested_dpi", before.object.get("resolution").?.string);
    const after = (try describe(b, normalized)).?;
    try std.testing.expectEqualStrings("model_input", after.object.get("resolution").?.string);
    try std.testing.expectEqual(@as(i64, 150), after.object.get("dpi").?.integer);
    try std.testing.expect(std.mem.indexOf(u8, try std.json.Stringify.valueAlloc(b, after, .{}), "private") == null);
    const explicit =
        \\{"type":"document_extraction","config":{"ocr":{"render":{"resolution":"requested_dpi"}}}}
    ;
    try std.testing.expect(try newProducer(a, explicit) == null);
}

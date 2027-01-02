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

// This is a fingerprint of the public routing policy, not the entire
// provider configuration. In particular never hash credentials, private
// endpoints, custom prompts or arbitrary provider options into diagnostics.
fn routingDigest(arena: std.mem.Allocator, ocr: *Value) ![]const u8 {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("ocr-routing-v1");
    for ([_][]const u8{ "", "reader", "generator", "detector", "recovery_generator", "render", "recovery_render" }) |section| {
        const obj = if (section.len == 0) ocr else child(ocr, section) orelse continue;
        const fields: []const []const u8 = if (section.len == 0)
            &.{ "mode", "content_aware", "prompt", "recovery_model", "caption_format", "caption_revision" }
        else if (std.mem.endsWith(u8, section, "render"))
            &.{ "dpi", "resolution", "sampling", "max_dimension", "max_pixels" }
        else
            &.{ "provider", "model", "max_tokens" };
        for (fields) |key| {
            const v = child(obj, key) orelse continue;
            const scalar: Value = switch (v.*) {
                .string => |str| if (std.mem.eql(u8, key, "prompt") and !std.mem.eql(u8, str, "grounding")) .{ .string = "custom" } else v.*,
                .integer, .bool => v.*,
                else => continue,
            };
            // Fixed order and typed JSON framing distinguish missing fields,
            // different roles and concatenations of variable-length names.
            hash.update(try std.json.Stringify.valueAlloc(arena, .{ section, key, scalar }, .{}));
        }
    }
    var digest: [32]u8 = undefined;
    hash.final(&digest);
    return std.fmt.allocPrint(arena, "{x}", .{&digest});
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
    try result.object.put(arena, "routing_sha256", .{ .string = try routingDigest(arena, ocr) });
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

test "OCR routing identity covers model roles without depending on provider secrets or field order" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var base = try std.json.parseFromSliceLeaky(Value, a,
        \\{"reader":{"model":"a","api_key":"one"},"detector":{"model":"d"},"recovery_model":"b","prompt":"grounding","recovery_render":{"dpi":300}}
    , .{});
    var same = try std.json.parseFromSliceLeaky(Value, a,
        \\{"recovery_render":{"dpi":300},"reader":{"api_key":"two","model":"a"},"detector":{"model":"d"},"prompt":"grounding","recovery_model":"b"}
    , .{});
    const digest = try routingDigest(a, &base);
    try std.testing.expectEqualStrings(digest, try routingDigest(a, &same));
    for ([_][]const u8{ "reader", "detector", "recovery_model", "prompt", "recovery_render" }) |key| {
        const saved = base.object.get(key).?;
        _ = base.object.orderedRemove(key);
        try std.testing.expect(!std.mem.eql(u8, digest, try routingDigest(a, &base)));
        try base.object.put(a, key, saved);
    }
}

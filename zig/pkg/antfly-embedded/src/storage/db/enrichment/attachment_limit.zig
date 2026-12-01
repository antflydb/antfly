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

//! Validate materialized media bytes before wire framing. Locators, text and
//! borrowed pixel planes have separate budgets.
const std = @import("std");
const work = @import("antfly_inference_work");
const asset = @import("asset_producer.zig");

pub fn check(size: usize, limit: usize) !void {
    if (size > limit) return error.EncodedAttachmentTooLarge;
}

pub fn locator(url: []const u8, limit: usize) !void {
    if (url.len <= limit) return;
    if (try work.parseInlineDataUri(url)) |inline_data| try check(inline_data.decoded_size, limit);
}

fn string(object: std.json.Value, field: []const u8) ?[]const u8 {
    if (object != .object) return null;
    const value = object.object.get(field) orelse return null;
    return if (value == .string) value.string else null;
}

fn validateContentPart(part: std.json.Value, extractor: bool, limit: usize) !void {
    const kind = string(part, "type") orelse return;
    if (std.mem.eql(u8, kind, "image_url")) {
        const image = part.object.get("image_url") orelse return;
        const url = if (extractor and image == .string) image.string else string(image, "url") orelse return;
        try locator(url, limit);
        return;
    }
    if (!std.mem.eql(u8, kind, "media")) return;
    if (string(part, "url")) |url| {
        try locator(url, limit);
        return;
    }
    if (!extractor and string(part, "mime_type") == null) return;
    const data = string(part, "data") orelse return;
    if (data.len <= limit) return;
    if (work.hasDataUriScheme(data)) return locator(data, limit);
    try check(try work.validateCanonicalStandardBase64(data), limit);
}

fn validateContentParts(a: std.mem.Allocator, request: asset.Request, limit: usize) !void {
    const raw = request.source_parts_json orelse return;
    if (raw.len <= limit) return;
    const trimmed = std.mem.trimStart(u8, raw, &std.ascii.whitespace);
    if (trimmed.len == 0 or trimmed[0] != '[') return;
    const parts = try std.json.parseFromSlice(std.json.Value, a, trimmed, .{});
    defer parts.deinit();
    for (parts.value.array.items) |part| try validateContentPart(part, request.producer_type == .extractor, limit);
}

pub fn validateAsset(a: std.mem.Allocator, request: asset.Request, limit: usize) !void {
    for (request.media) |media| try check(media.bytes.len, limit);
    // A reader with binary attachments uses its source only for metadata.
    if (request.media.len > 0 and request.producer_type != .generator and request.producer_type != .extractor) return;
    const source = std.mem.trim(u8, request.source_text, &std.ascii.whitespace);
    if (source.len <= limit and (if (request.source_parts_json) |parts| parts.len else 0) <= limit) return;
    switch (request.producer_type) {
        .reader => {
            if (request.source_parts_json == null and source.len > 0 and source[0] != '[' and source[0] != '"') return locator(source, limit);
            var selected = try @import("../../../reader_source.zig").parse(a, source, request.source_parts_json, false);
            defer selected.deinit(a);
            for (selected.images) |url| try locator(url, limit);
        },
        .generator => try validateContentParts(a, request, limit),
        .transcriber => try locator(source, limit),
        .extractor => if (try asset.extractionDocumentInput(a, request)) |input| switch (input) {
            .locator => |document| try locator(document.url, limit),
            .documents_json => |json| {
                const parsed = try std.json.parseFromSlice(std.json.Value, a, json, .{});
                defer parsed.deinit();
                if (parsed.value == .array) for (parsed.value.array.items) |document| {
                    if (string(document, "url")) |url| try locator(url, limit);
                };
            },
        } else try validateContentParts(a, request, limit),
        else => {},
    }
}

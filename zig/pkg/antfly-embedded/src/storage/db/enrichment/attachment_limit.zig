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

fn mediaPart(part: std.json.Value, limit: usize) !bool {
    const kind = string(part, "type") orelse return false;
    if (std.mem.eql(u8, kind, "image_url")) {
        const image = part.object.get("image_url") orelse return false;
        try locator(string(image, "url") orelse return false, limit);
        return true;
    }
    if (!std.mem.eql(u8, kind, "media")) return false;
    if (string(part, "url")) |url| {
        try locator(url, limit);
    } else if (string(part, "data")) |data| {
        if (data.len > limit) {
            if (work.hasDataUriScheme(data)) try locator(data, limit) else try check(try work.validateCanonicalStandardBase64(data), limit);
        }
    } else return false;
    return true;
}

pub fn validateAsset(a: std.mem.Allocator, request: asset.Request, limit: usize) !void {
    for (request.media) |media| try check(media.bytes.len, limit);
    // A reader with binary attachments uses its source only for metadata.
    if (request.media.len > 0) return;
    if (request.source_parts_json) |parts| {
        if (parts.len > limit or (request.producer_type == .reader and request.source_text.len > limit)) {
            const parsed = try std.json.parseFromSlice(std.json.Value, a, parts, .{});
            defer parsed.deinit();
            var has_media = false;
            if (parsed.value == .array) for (parsed.value.array.items) |part| {
                has_media = try mediaPart(part, limit) or has_media;
            };
            if (has_media and request.producer_type == .reader) return;
        }
    }
    const source = std.mem.trim(u8, request.source_text, &std.ascii.whitespace);
    if (source.len <= limit) return;
    switch (request.producer_type) {
        .reader => {
            if (source[0] == '[' or source[0] == '"') {
                // Use the same list/quoted-locator semantics as the reader.
                var selected = try @import("../../../reader_source.zig").parseText(a, source);
                defer selected.deinit(a);
                for (selected.images) |url| try locator(url, limit);
            } else try locator(source, limit);
        },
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
        },
        else => {},
    }
}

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

//! Resolve media transport metadata before model selection. The selected
//! runtime or provider owns codec validation, decoding, and rendering.
const std = @import("std");
const data_uri = @import("antfly_scraping").data_uri;
const envelope = @import("httpx").attachment_envelope;
const audio = @import("inference_audio");
const image = @import("antfly_image");
const container = @import("antfly_media").container_mime;
const payloads = @import("inference_payload.zig");
const Value = std.json.Value;
const Allocator = std.mem.Allocator;

pub const Surface = enum { content, read, extract, dictate };
const Kind = enum { any, audio, image, document };
const generic_type = "application/octet-stream";

pub fn normalize(a: Allocator, inline_allocator: Allocator, value: *Value, attachments: ?[]const envelope.Attachment, surface: Surface) !?[]const envelope.Attachment {
    if (value.* != .object) return attachments;
    var media = Media{ .a = a, .inline_allocator = inline_allocator, .attachments = attachments orelse &.{} };
    switch (surface) {
        .content => try media.content(value, 0),
        .read, .extract => {
            if (value.object.getPtr("documents")) |documents| if (documents.* == .array) {
                for (documents.array.items) |*doc| {
                    if (doc.* != .object) continue;
                    if (doc.object.getPtr("url")) |url|
                        try media.typedSource(&doc.object, "media_type", url, .document);
                }
            };
            if (surface == .extract) {
                if (value.object.getPtr("inputs")) |inputs| try media.content(inputs, 0);
            } else {
                if (value.object.getPtr("images")) |images| if (images.* == .array) {
                    for (images.array.items) |*item| try media.imageUrl(item);
                };
                if (value.object.getPtr("audio")) |clip| _ = try media.source(clip, null, .audio, true);
            }
        },
        .dictate => if (value.object.getPtr("audio")) |clip| {
            // The transcriber adapter detects the format for inline base64.
            if (clip.* == .string and std.mem.startsWith(u8, clip.string, "attachment:"))
                _ = try media.source(clip, null, .audio, false);
        },
    }
    if (media.updated) |updated| return updated;
    return attachments;
}

const Media = struct {
    a: Allocator,
    inline_allocator: Allocator,
    attachments: []const envelope.Attachment,
    updated: ?[]envelope.Attachment = null,

    fn content(self: *Media, value: *Value, depth: usize) anyerror!void {
        if (depth >= 240) return error.InferenceRequestTooLarge;
        switch (value.*) {
            .array => |array| for (array.items) |*item| try self.content(item, depth + 1),
            .object => |*object| {
                const typ = object.get("type");
                if (typ != null and typ.? == .string) {
                    if (std.mem.eql(u8, typ.?.string, "media")) {
                        if (object.getPtr("data")) |data|
                            try self.typedSource(object, "mime_type", data, .any)
                        else if (object.getPtr("url")) |url|
                            try self.typedSource(object, "mime_type", url, .any);
                        return;
                    }
                    if (std.mem.eql(u8, typ.?.string, "image_url") or std.mem.eql(u8, typ.?.string, "input_image")) {
                        if (object.getPtr("image_url")) |url| try self.imageUrl(url);
                        return;
                    }
                }
                // Only inspect content fields, keeping tool schemas and
                // user-supplied metadata opaque.
                inline for (.{ "messages", "content", "input", "inputs", "documents", "query", "prompts" }) |key|
                    if (object.getPtr(key)) |child| try self.content(child, depth + 1);
            },
            else => {},
        }
    }

    fn imageUrl(self: *Media, value: *Value) !void {
        const url = if (value.* == .object) value.object.getPtr("url") orelse return else value;
        _ = try self.source(url, null, .image, false);
    }

    fn typedSource(self: *Media, object: *std.json.ObjectMap, key: []const u8, data: *Value, kind: Kind) !void {
        const metadata = object.get(key);
        if (metadata != null and metadata.? != .string) return;
        const declared = if (metadata) |mime| explicit(mime.string) else null;
        const resolved = try self.source(data, declared, kind, kind == .any);
        if (declared == null) if (resolved) |mime|
            try object.put(self.a, key, .{ .string = mime });
    }

    fn source(self: *Media, value: *Value, declared: ?[]const u8, kind: Kind, bare: bool) !?[]const u8 {
        if (value.* != .string) return null;
        const raw = value.string;
        if (payloads.attachmentIndex(raw) catch return null) |index| {
            const items: []const envelope.Attachment = if (self.updated) |updated| updated else self.attachments;
            if (index >= items.len) return null;
            const attachment = items[index];
            if (explicit(attachment.mime_type)) |mime| return mime;
            const mime = declared orelse sniff(attachment.data, kind) orelse return null;
            _ = data_uri.parseMediaType(mime) catch return null;
            if (self.updated == null) self.updated = try self.a.dupe(envelope.Attachment, self.attachments);
            self.updated.?[index].mime_type = mime;
            return mime;
        }

        if (data_uri.parse(raw) catch return null) |uri| {
            if (uri.has_explicit_media_type) if (explicit(uri.media_type)) |mime| return mime;
            const mime = declared orelse sniffPrefix(uri, kind) orelse return null;
            // Document loaders use the separate media_type field and take
            // the bytes directly from the source URI.
            if (kind == .document) return mime;
            const rewritten = data_uri.withEncodedPayload(self.inline_allocator, mime, uri.encoding, uri.payload) catch |err| switch (err) {
                error.InvalidDataUri => return mime,
                error.OutOfMemory => return err,
            };
            value.* = .{ .string = rewritten };
            return mime;
        }
        if (!bare or declared != null) return null;
        const mime = sniffPrefix(.{
            .media_type = "",
            .media_type_essence = "",
            .has_explicit_media_type = false,
            .payload = raw,
            .encoding = .base64,
        }, kind) orelse return null;
        if (kind == .audio) value.* = .{ .string = try data_uri.withEncodedPayload(self.inline_allocator, mime, .base64, raw) };
        return mime;
    }
};

fn explicit(mime: []const u8) ?[]const u8 {
    if (mime.len == 0) return null;
    const essence = data_uri.mediaTypeEssence(mime) catch return mime;
    return if (std.ascii.eqlIgnoreCase(essence, generic_type)) null else mime;
}

fn sniffPrefix(uri: data_uri.Parsed, kind: Kind) ?[]const u8 {
    var header: [12 * 1024]u8 = undefined;
    return sniff(uri.decodePrefix(&header) catch return null, kind);
}

fn sniff(bytes: []const u8, kind: Kind) ?[]const u8 {
    if (kind != .audio) {
        if (image.inferenceMimeEssenceForFormat(image.detectFormat(bytes))) |mime| return mime;
        if (kind == .image) return null;
        if (std.mem.startsWith(u8, bytes, "%PDF-")) return "application/pdf";
        if (container.detect(bytes)) |mime| return mime;
    }
    const format = audio.detectFormat(bytes) orelse return null;
    // A container signature alone cannot identify its tracks in a general
    // media slot. An audio-only operation already expresses that intent.
    if (kind != .audio and (format == .mp4 or format == .webm)) return null;
    return audio.mimeForBytes(bytes) catch null;
}

test "httpx inference gateway media MIME uses structured fields and preserves attachment bytes and codec parameters" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const png = "\x89PNG\r\n\x1a\n";
    const webm_video = "\x1a\x45\xdf\xa3\x87\x42\x82\x84webm" ++
        "\x18\x53\x80\x67\xff\x16\x54\xae\x6b\x85\xae\x83\x83\x81\x01";
    const opus = "\x1a\x45\xdf\xa3";
    const attachments = [_]envelope.Attachment{
        .{ .mime_type = "application/octet-stream", .data = webm_video },
        .{ .mime_type = "audio/webm;codecs=opus", .data = opus },
        .{ .mime_type = "application/octet-stream", .data = png },
    };
    var request = try std.json.parseFromSliceLeaky(Value, a,
        \\{"messages":[{"content":[{"type":"media","data":"attachment:0","mime_type":"application/octet-stream"},{"type":"media","data":"attachment:1"},{"type":"image_url","image_url":{"url":"attachment:2"}},{"type":"media","data":"iVBORw0KGgo="}]}],"tools":[{"type":"media","data":"iVBORw0KGgo="}]}
    , .{});
    const normalized = (try normalize(a, a, &request, &attachments, .content)).?;
    const parts = request.object.get("messages").?.array.items[0].object.get("content").?.array.items;
    try std.testing.expectEqualStrings("video/webm", parts[0].object.get("mime_type").?.string);
    try std.testing.expectEqualStrings("audio/webm;codecs=opus", parts[1].object.get("mime_type").?.string);
    try std.testing.expectEqualStrings("image/png", parts[3].object.get("mime_type").?.string);
    try std.testing.expectEqualStrings("iVBORw0KGgo=", parts[3].object.get("data").?.string);
    try std.testing.expect(!request.object.get("tools").?.array.items[0].object.contains("mime_type"));
    for (attachments, normalized, [_][]const u8{ "video/webm", "audio/webm;codecs=opus", "image/png" }) |original, result, mime| {
        try std.testing.expectEqualStrings(mime, result.mime_type);
        try std.testing.expectEqual(original.data.ptr, result.data.ptr);
    }
}

test "httpx inference gateway media MIME fills read and extraction document metadata from the original source" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]Surface{ .read, .extract }) |surface| {
        var request = try std.json.parseFromSliceLeaky(Value, a,
            \\{"documents":[{"id":"pdf","url":"data:application/octet-stream;base64,JVBERi0xLjc="},{"id":"image","url":"data:image/png;charset=binary;base64,iVBORw0KGgo="},{"id":"remote","url":"https://example.org/a.pdf","media_type":"application/pdf"}]}
        , .{});
        try std.testing.expectEqual(@as(?[]const envelope.Attachment, null), try normalize(a, a, &request, null, surface));
        const docs = request.object.get("documents").?.array.items;
        try std.testing.expectEqualStrings("application/pdf", docs[0].object.get("media_type").?.string);
        try std.testing.expectEqualStrings("data:application/octet-stream;base64,JVBERi0xLjc=", docs[0].object.get("url").?.string);
        try std.testing.expectEqualStrings("image/png;charset=binary", docs[1].object.get("media_type").?.string);
        try std.testing.expectEqualStrings("data:image/png;charset=binary;base64,iVBORw0KGgo=", docs[1].object.get("url").?.string);
        try std.testing.expectEqualStrings("https://example.org/a.pdf", docs[2].object.get("url").?.string);
    }
}

test "httpx inference gateway media MIME charges URI rewrites to media and preserves invalid declarations" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const expected_uri = "data:image/png;base64,iVBORw0KGgo=";
    var budget: [expected_uri.len]u8 = undefined;
    var media = std.heap.FixedBufferAllocator.init(&budget);
    var request = try std.json.parseFromSliceLeaky(Value, a,
        \\{"input":[{"type":"media","data":"data:application/octet-stream;base64,iVBORw0KGgo="},{"type":"media","mime_type":"image/png;base64,AAAA","data":"data:application/octet-stream;base64,iVBORw0KGgo="}]}
    , .{});
    _ = try normalize(a, media.allocator(), &request, null, .content);
    const items = request.object.get("input").?.array.items;
    const rewritten = items[0].object.get("data").?.string;
    try std.testing.expectEqualStrings(expected_uri, rewritten);
    try std.testing.expect(@intFromPtr(rewritten.ptr) >= @intFromPtr(&budget));
    try std.testing.expect(@intFromPtr(rewritten.ptr) < @intFromPtr(&budget) + budget.len);
    try std.testing.expectEqualStrings("data:application/octet-stream;base64,iVBORw0KGgo=", items[1].object.get("data").?.string);
    try std.testing.expectError(error.InvalidInferenceMedia, payloads.dataUri(a, .{ .mime_type = "image/png;base64,AAAA", .data = "bytes" }));
}

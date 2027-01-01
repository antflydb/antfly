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

//! Media written inline in a chat message. A token that names an existing
//! image or audio file (typed, or dragged into a terminal: quoted or with
//! backslash-escaped spaces, `~` expanded) or a media data URI becomes a
//! media part where it appears, so the chat template places the media where
//! the user put it. Anything else stays text: `use .png files` names no file.
//! A token that starts with a backslash is kept as literal text.

const std = @import("std");
const c_file = @import("util/c_file.zig");

pub const Kind = enum {
    image,
    audio,

    pub fn label(self: Kind) []const u8 {
        return @tagName(self);
    }
};

/// The media a model can take.
pub const Support = struct {
    image: bool = false,
    audio: bool = false,

    pub fn allows(self: Support, kind: Kind) bool {
        return switch (kind) {
            .image => self.image,
            .audio => self.audio,
        };
    }
};

pub const Attachment = struct {
    kind: Kind,
    bytes: []const u8,
    /// What the user wrote, for the echo.
    name: []const u8,
    mime: []const u8,
};

pub const Part = union(enum) {
    text: []const u8,
    /// Index into `Parsed.attachments`.
    media: usize,
};

pub const Parsed = struct {
    parts: []const Part,
    attachments: []const Attachment,
    /// The text parts joined, for prompt budgeting and history display.
    text: []const u8,
};

/// How tokens become files. Tests substitute their own.
pub const Resolver = struct {
    ctx: ?*anyopaque = null,
    read: *const fn (ctx: ?*anyopaque, allocator: std.mem.Allocator, path: []const u8) anyerror!?[]u8 = readFromDisk,
    home: ?[]const u8 = null,

    fn readFromDisk(_: ?*anyopaque, allocator: std.mem.Allocator, path: []const u8) anyerror!?[]u8 {
        if (!c_file.fileExists(allocator, path)) return null;
        return try c_file.readFile(allocator, path);
    }

    pub fn disk() Resolver {
        return .{ .home = @import("antfly_platform").env.getenv("HOME") };
    }
};

const MediaType = struct { kind: Kind, mime: []const u8 };

const extensions = [_]struct { ext: []const u8, media: MediaType }{
    .{ .ext = ".png", .media = .{ .kind = .image, .mime = "image/png" } },
    .{ .ext = ".jpg", .media = .{ .kind = .image, .mime = "image/jpeg" } },
    .{ .ext = ".jpeg", .media = .{ .kind = .image, .mime = "image/jpeg" } },
    .{ .ext = ".webp", .media = .{ .kind = .image, .mime = "image/webp" } },
    .{ .ext = ".gif", .media = .{ .kind = .image, .mime = "image/gif" } },
    .{ .ext = ".wav", .media = .{ .kind = .audio, .mime = "audio/wav" } },
    .{ .ext = ".mp3", .media = .{ .kind = .audio, .mime = "audio/mpeg" } },
    .{ .ext = ".m4a", .media = .{ .kind = .audio, .mime = "audio/mp4" } },
};

/// The media type a path's extension names, if any.
pub fn mediaForPath(path: []const u8) ?MediaType {
    for (extensions) |entry| {
        if (path.len > entry.ext.len and std.ascii.endsWithIgnoreCase(path, entry.ext)) return entry.media;
    }
    return null;
}

/// Kind and MIME type of a `data:` URI carrying base64 media.
fn mediaForDataUri(uri: []const u8) ?struct { media: MediaType, payload: []const u8 } {
    if (!std.ascii.startsWithIgnoreCase(uri, "data:")) return null;
    const comma = std.mem.indexOfScalar(u8, uri, ',') orelse return null;
    const header = uri[5..comma];
    if (!std.ascii.endsWithIgnoreCase(header, ";base64")) return null;
    const mime = header[0 .. header.len - ";base64".len];
    const kind: Kind = if (std.ascii.startsWithIgnoreCase(mime, "image/")) .image else if (std.ascii.startsWithIgnoreCase(mime, "audio/")) .audio else return null;
    return .{ .media = .{ .kind = kind, .mime = mime }, .payload = uri[comma + 1 ..] };
}

/// Text trailing a path that is not part of it (`see a.png?`).
fn trailingPunctuation(token: []const u8) usize {
    var n: usize = 0;
    while (n < token.len) : (n += 1) {
        switch (token[token.len - 1 - n]) {
            '?', '!', ',', '.', ';', ':', ')' => {},
            else => break,
        }
    }
    return n;
}

/// The MIME type of encoded media, from its leading bytes. The server checks
/// a declared type against the data, so a part is labelled by what it is.
pub fn sniffMime(bytes: []const u8, kind: Kind) []const u8 {
    const has = struct {
        fn at(data: []const u8, offset: usize, magic: []const u8) bool {
            return data.len >= offset + magic.len and std.mem.eql(u8, data[offset .. offset + magic.len], magic);
        }
    };
    switch (kind) {
        .image => {
            if (has.at(bytes, 0, "\x89PNG")) return "image/png";
            if (has.at(bytes, 0, "\xff\xd8\xff")) return "image/jpeg";
            if (has.at(bytes, 0, "GIF8")) return "image/gif";
            if (has.at(bytes, 0, "RIFF") and has.at(bytes, 8, "WEBP")) return "image/webp";
            return "image/png";
        },
        .audio => {
            if (has.at(bytes, 0, "RIFF") and has.at(bytes, 8, "WAVE")) return "audio/wav";
            if (has.at(bytes, 4, "ftyp")) return "audio/mp4";
            if (has.at(bytes, 0, "ID3") or has.at(bytes, 0, "\xff\xfb") or has.at(bytes, 0, "\xff\xf3")) return "audio/mpeg";
            return "audio/wav";
        },
    }
}

pub const Error = error{ UnsupportedImageInput, UnsupportedAudioInput };

/// Split `text` into ordered text and media parts. Every slice is owned by
/// `allocator` (use an arena). `support`, when given, refuses media the model
/// cannot take, as soon as it is found.
pub fn parse(allocator: std.mem.Allocator, text: []const u8, resolver: Resolver, support: ?Support) !Parsed {
    var parts: std.ArrayListUnmanaged(Part) = .empty;
    var attachments: std.ArrayListUnmanaged(Attachment) = .empty;
    var pending: std.ArrayListUnmanaged(u8) = .empty;

    var i: usize = 0;
    while (i < text.len) {
        const at_token_start = i == 0 or std.ascii.isWhitespace(text[i - 1]);
        if (!at_token_start or std.ascii.isWhitespace(text[i])) {
            try pending.append(allocator, text[i]);
            i += 1;
            continue;
        }
        // A backslash before a token keeps it as text.
        if (text[i] == '\\' and i + 1 < text.len and !std.ascii.isWhitespace(text[i + 1])) {
            const end = tokenEnd(text, i + 1);
            try pending.appendSlice(allocator, text[i + 1 .. end]);
            i = end;
            continue;
        }
        // A quoted token: the quotes delimit the path.
        if (text[i] == '\'' or text[i] == '"') {
            if (std.mem.indexOfScalarPos(u8, text, i + 1, text[i])) |close| {
                const inner = text[i + 1 .. close];
                if (try resolve(allocator, inner, resolver)) |found| {
                    try attach(allocator, &parts, &attachments, &pending, found, inner, support);
                    i = close + 1;
                    continue;
                }
            }
            try pending.append(allocator, text[i]);
            i += 1;
            continue;
        }
        const end = tokenEnd(text, i);
        const raw = text[i..end];
        // Backslash-escaped characters (`My\ Shots`) are the path's own.
        const unescaped = try unescape(allocator, raw);
        const strip = trailingPunctuation(unescaped);
        var candidates: [2][]const u8 = .{ unescaped, unescaped[0 .. unescaped.len - strip] };
        const tries: usize = if (strip == 0 or strip == unescaped.len) 1 else 2;
        var matched = false;
        for (candidates[0..tries], 0..) |candidate, n| {
            const found = (try resolve(allocator, candidate, resolver)) orelse continue;
            try attach(allocator, &parts, &attachments, &pending, found, candidate, support);
            // Punctuation that trailed the path stays text.
            if (n == 1) try pending.appendSlice(allocator, unescaped[candidate.len..]);
            matched = true;
            break;
        }
        if (!matched) try pending.appendSlice(allocator, raw);
        i = end;
    }
    try flushText(allocator, &parts, &pending);

    var joined: std.ArrayListUnmanaged(u8) = .empty;
    for (parts.items) |part| switch (part) {
        .text => |segment| try joined.appendSlice(allocator, segment),
        .media => {},
    };
    return .{
        .parts = try parts.toOwnedSlice(allocator),
        .attachments = try attachments.toOwnedSlice(allocator),
        .text = try joined.toOwnedSlice(allocator),
    };
}

/// One explicitly named file (`/image <path>`, `--image <path>`), as `parse`
/// would attach it. `kind` checks the extension against what was asked for.
pub fn load(allocator: std.mem.Allocator, path: []const u8, kind: Kind, resolver: Resolver, support: ?Support) !Attachment {
    const trimmed = std.mem.trim(u8, path, " \t'\"");
    const unescaped = try unescape(allocator, trimmed);
    const found = (try resolve(allocator, unescaped, resolver)) orelse return error.FileNotFound;
    if (found.media.kind != kind) return error.UnexpectedMediaKind;
    if (support) |s| if (!s.allows(kind)) return refusal(kind);
    return .{ .kind = kind, .bytes = found.bytes, .name = trimmed, .mime = found.media.mime };
}

const Found = struct { media: MediaType, bytes: []const u8 };

fn resolve(allocator: std.mem.Allocator, token: []const u8, resolver: Resolver) !?Found {
    if (mediaForDataUri(token)) |uri| {
        const decoder = std.base64.standard.Decoder;
        const size = decoder.calcSizeForSlice(uri.payload) catch return null;
        const bytes = try allocator.alloc(u8, size);
        decoder.decode(bytes, uri.payload) catch return null;
        return .{ .media = uri.media, .bytes = bytes };
    }
    const media = mediaForPath(token) orelse return null;
    const path = if (std.mem.startsWith(u8, token, "~/")) expanded: {
        const home = resolver.home orelse return null;
        break :expanded try std.fs.path.join(allocator, &.{ home, token[2..] });
    } else token;
    const bytes = (try resolver.read(resolver.ctx, allocator, path)) orelse return null;
    return .{ .media = media, .bytes = bytes };
}

fn refusal(kind: Kind) Error {
    return switch (kind) {
        .image => error.UnsupportedImageInput,
        .audio => error.UnsupportedAudioInput,
    };
}

fn attach(
    allocator: std.mem.Allocator,
    parts: *std.ArrayListUnmanaged(Part),
    attachments: *std.ArrayListUnmanaged(Attachment),
    pending: *std.ArrayListUnmanaged(u8),
    found: Found,
    name: []const u8,
    support: ?Support,
) !void {
    if (support) |s| if (!s.allows(found.media.kind)) return refusal(found.media.kind);
    try flushText(allocator, parts, pending);
    const display = if (std.mem.startsWith(u8, name, "data:")) "inline data" else try allocator.dupe(u8, name);
    try attachments.append(allocator, .{ .kind = found.media.kind, .bytes = found.bytes, .name = display, .mime = found.media.mime });
    try parts.append(allocator, .{ .media = attachments.items.len - 1 });
}

fn flushText(allocator: std.mem.Allocator, parts: *std.ArrayListUnmanaged(Part), pending: *std.ArrayListUnmanaged(u8)) !void {
    if (pending.items.len == 0) return;
    try parts.append(allocator, .{ .text = try pending.toOwnedSlice(allocator) });
}

/// The end of the token at `start`: the next whitespace not escaped by a
/// backslash.
fn tokenEnd(text: []const u8, start: usize) usize {
    var i = start;
    while (i < text.len) : (i += 1) {
        if (text[i] == '\\' and i + 1 < text.len) {
            i += 1;
            continue;
        }
        if (std.ascii.isWhitespace(text[i])) break;
    }
    return i;
}

fn unescape(allocator: std.mem.Allocator, token: []const u8) ![]const u8 {
    if (std.mem.indexOfScalar(u8, token, '\\') == null) return token;
    var out = try std.ArrayListUnmanaged(u8).initCapacity(allocator, token.len);
    var i: usize = 0;
    while (i < token.len) : (i += 1) {
        if (token[i] == '\\' and i + 1 < token.len) i += 1;
        out.appendAssumeCapacity(token[i]);
    }
    return out.items;
}

const FakeFiles = struct {
    names: []const []const u8,

    fn read(ctx: ?*anyopaque, allocator: std.mem.Allocator, path: []const u8) anyerror!?[]u8 {
        const self: *const FakeFiles = @ptrCast(@alignCast(ctx.?));
        for (self.names) |name| if (std.mem.eql(u8, name, path)) return try allocator.dupe(u8, "bytes");
        return null;
    }

    fn resolver(self: *const FakeFiles) Resolver {
        return .{ .ctx = @constCast(self), .read = read, .home = "/Users/me" };
    }
};

fn expectParts(parsed: Parsed, expected: []const union(enum) { text: []const u8, media: []const u8 }) !void {
    try std.testing.expectEqual(expected.len, parsed.parts.len);
    for (expected, parsed.parts) |want, got| switch (want) {
        .text => |text| try std.testing.expectEqualStrings(text, got.text),
        .media => |name| try std.testing.expectEqualStrings(name, parsed.attachments[got.media].name),
    };
}

test "inline media paths become parts where they appear" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const files = FakeFiles{ .names = &.{ "/Users/me/Desktop/receipt.png", "/Users/me/My Shots/a.png", "b.jpg", "clip.wav" } };
    const r = files.resolver();

    const tip = try parse(a, "what's in ~/Desktop/receipt.png and how much was the tip?", r, null);
    try expectParts(tip, &.{ .{ .text = "what's in " }, .{ .media = "~/Desktop/receipt.png" }, .{ .text = " and how much was the tip?" } });
    try std.testing.expectEqualStrings("what's in  and how much was the tip?", tip.text);

    const quoted = try parse(a, "look at '/Users/me/My Shots/a.png' now", r, null);
    try expectParts(quoted, &.{ .{ .text = "look at " }, .{ .media = "/Users/me/My Shots/a.png" }, .{ .text = " now" } });

    const escaped = try parse(a, "look at /Users/me/My\\ Shots/a.png now", r, null);
    try expectParts(escaped, &.{ .{ .text = "look at " }, .{ .media = "/Users/me/My Shots/a.png" }, .{ .text = " now" } });

    const two = try parse(a, "compare b.jpg with clip.wav, please", r, null);
    try expectParts(two, &.{ .{ .text = "compare " }, .{ .media = "b.jpg" }, .{ .text = " with " }, .{ .media = "clip.wav" }, .{ .text = ", please" } });
    try std.testing.expectEqual(Kind.audio, two.attachments[1].kind);
    try std.testing.expectEqualStrings("audio/wav", two.attachments[1].mime);
}

test "text that only looks like a path stays text" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const files = FakeFiles{ .names = &.{"b.jpg"} };
    const r = files.resolver();

    const plain = try parse(a, "use .png files or missing.png", r, null);
    try expectParts(plain, &.{.{ .text = "use .png files or missing.png" }});
    const literal = try parse(a, "write \\b.jpg literally", r, null);
    try expectParts(literal, &.{.{ .text = "write b.jpg literally" }});
    try std.testing.expectEqual(@as(usize, 0), literal.attachments.len);
}

test "data URIs attach and unsupported media is refused at attach time" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const files = FakeFiles{ .names = &.{"clip.wav"} };
    const r = files.resolver();

    const uri = try parse(a, "what is data:image/png;base64,aGVsbG8= here", r, null);
    try expectParts(uri, &.{ .{ .text = "what is " }, .{ .media = "inline data" }, .{ .text = " here" } });
    try std.testing.expectEqualStrings("hello", uri.attachments[0].bytes);

    try std.testing.expectError(error.UnsupportedAudioInput, parse(a, "transcribe clip.wav", r, .{ .image = true }));
    try std.testing.expectError(error.UnsupportedImageInput, load(a, "data:image/png;base64,aGVsbG8=", .image, r, .{ .audio = true }));
    const loaded = try load(a, "'clip.wav'", .audio, r, .{ .audio = true });
    try std.testing.expectEqualStrings("clip.wav", loaded.name);
    try std.testing.expectError(error.UnexpectedMediaKind, load(a, "clip.wav", .image, r, null));
}

test "media types are sniffed from their bytes" {
    try std.testing.expectEqualStrings("image/png", sniffMime("\x89PNG\r\n\x1a\n", .image));
    try std.testing.expectEqualStrings("image/jpeg", sniffMime("\xff\xd8\xff\xe0", .image));
    try std.testing.expectEqualStrings("image/webp", sniffMime("RIFF\x00\x00\x00\x00WEBPVP8 ", .image));
    try std.testing.expectEqualStrings("audio/wav", sniffMime("RIFF\x00\x00\x00\x00WAVEfmt ", .audio));
    try std.testing.expectEqualStrings("audio/mp4", sniffMime("\x00\x00\x00\x20ftypM4A ", .audio));
    try std.testing.expectEqualStrings("audio/mpeg", sniffMime("ID3\x04", .audio));
}

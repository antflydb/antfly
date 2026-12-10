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

//! Identify audio and video from container metadata without decoding samples.
const std = @import("std");
const ebml = @import("ebml.zig");
const mp4 = @import("isobmff.zig");

const Tracks = struct {
    audio: bool = false,
    video: bool = false,
};

pub fn detect(bytes: []const u8) ?[]const u8 {
    if (std.mem.startsWith(u8, bytes, "\x1a\x45\xdf\xa3")) {
        const webm = webmTracks(bytes) catch return null;
        if (webm.tracks.video) return if (webm.matroska) "video/x-matroska" else "video/webm";
        if (webm.tracks.audio) return if (webm.matroska) "audio/x-matroska" else "audio/webm";
    }
    if (bytes.len >= 12 and std.mem.eql(u8, bytes[4..8], "ftyp")) {
        const brand = bytes[8..12];
        const tracks = mp4Tracks(bytes) catch Tracks{};
        if (tracks.video) return if (std.mem.eql(u8, brand, "qt  ")) "video/quicktime" else "video/mp4";
        if (tracks.audio or std.mem.eql(u8, brand, "M4A ")) return "audio/mp4";
    }
    if (bytes.len >= 3 * 188 and bytes[0] == 0x47 and bytes[188] == 0x47 and bytes[2 * 188] == 0x47)
        return "video/mp2t";
    return null;
}

fn mp4Tracks(bytes: []const u8) !Tracks {
    var offset: usize = 0;
    // Skip data boxes by their recorded size, including when moov comes last.
    for (0..256) |_| {
        if (offset == bytes.len) break;
        const box = try mp4.readBox(bytes, offset);
        if (box.typ == mp4.fourcc("moov")) {
            var tracks: Tracks = .{};
            var child: usize = 0;
            // Inspect only bounded movie metadata and never sample tables.
            if (box.payload.len > 1 << 20) return tracks;
            while (child < box.payload.len) {
                const track = try mp4.readBox(box.payload, child);
                child = track.end;
                if (track.typ != mp4.fourcc("trak")) continue;
                const mdia = try childBox(track.payload, mp4.fourcc("mdia")) orelse continue;
                const handler = try childBox(mdia, mp4.fourcc("hdlr")) orelse continue;
                if (handler.len < 12) continue;
                tracks.video = tracks.video or std.mem.eql(u8, handler[8..12], "vide");
                tracks.audio = tracks.audio or std.mem.eql(u8, handler[8..12], "soun");
            }
            return tracks;
        }
        offset = box.end;
    }
    return .{};
}

fn childBox(bytes: []const u8, typ: u32) !?[]const u8 {
    var offset: usize = 0;
    while (offset < bytes.len) {
        const box = try mp4.readBox(bytes, offset);
        if (box.typ == typ) return box.payload;
        offset = box.end;
    }
    return null;
}

const Webm = struct { tracks: Tracks, matroska: bool };

fn webmTracks(input: []const u8) !Webm {
    const bytes = input[0..@min(input.len, 1 << 16)];
    const header = try ebml.readElementHeader(bytes, 0);
    const header_bytes = try ebml.elementPayload(bytes, header);
    const doc_type = (try ebmlChild(header_bytes, 0x4282)) orelse return error.MalformedMedia;
    const matroska = std.mem.eql(u8, doc_type, "matroska");
    if (!matroska and !std.mem.eql(u8, doc_type, "webm")) return error.MalformedMedia;
    const segment_id = try ebml.readElementId(bytes, header.data_end.?);
    if (segment_id.value != 0x18538067) return error.MalformedMedia;
    const size_offset = header.data_end.? + segment_id.len;
    const segment_size = try ebml.readVint(bytes, size_offset);
    const segment_data = size_offset + segment_size.len;
    const available = bytes.len - segment_data;
    const segment_end = segment_data + if (segment_size.is_unknown) available else @as(usize, @intCast(@min(available, segment_size.value)));
    const track_data = (try ebmlChild(bytes[segment_data..segment_end], 0x1654AE6B)) orelse return error.MalformedMedia;
    var tracks: Tracks = .{};
    var offset: usize = 0;
    while (offset < track_data.len) {
        const entry = try ebml.readElementHeader(track_data, offset);
        const payload = try ebml.elementPayload(track_data, entry);
        offset = entry.data_end.?;
        if (entry.id != 0xAE) continue;
        const typ = try ebml.readUint((try ebmlChild(payload, 0x83)) orelse continue);
        tracks.video = tracks.video or typ == 1;
        tracks.audio = tracks.audio or typ == 2;
    }
    return .{ .tracks = tracks, .matroska = matroska };
}

fn ebmlChild(bytes: []const u8, id: u32) !?[]const u8 {
    var offset: usize = 0;
    while (offset < bytes.len) {
        const elem = try ebml.readElementHeader(bytes, offset);
        const payload = try ebml.elementPayload(bytes, elem);
        if (elem.id == id) return payload;
        offset = elem.data_end.?;
    }
    return null;
}

test "WebM MIME uses track types and accepts an incomplete streaming segment" {
    const header = "\x1a\x45\xdf\xa3\x87\x42\x82\x84webm";
    const segment = "\x18\x53\x80\x67\x40\x40";
    const tracks = "\x16\x54\xae\x6b\x85\xae\x83\x83\x81";
    try std.testing.expectEqualStrings("audio/webm", detect(header ++ segment ++ tracks ++ "\x02").?);
    try std.testing.expectEqualStrings("video/webm", detect(header ++ segment ++ tracks ++ "\x01").?);
    try std.testing.expectEqual(@as(?[]const u8, null), detect(header ++ segment));
}

test "MP4 MIME distinguishes audio and video handlers" {
    const file = "\x00\x00\x00\x10ftypisom\x00\x00\x00\x00" ++
        "\x00\x00\x00\x2cmoov\x00\x00\x00\x24trak\x00\x00\x00\x1cmdia" ++
        "\x00\x00\x00\x14hdlr\x00\x00\x00\x00\x00\x00\x00\x00";
    try std.testing.expectEqualStrings("audio/mp4", detect(file ++ "soun").?);
    try std.testing.expectEqualStrings("video/mp4", detect(file ++ "vide").?);
    try std.testing.expectEqual(@as(?[]const u8, null), detect(file[0..16]));
}

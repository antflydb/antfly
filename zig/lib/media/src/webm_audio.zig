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
pub const Codec = enum {
    opus,
    vorbis,
    flac,
};

/// The audio track pulled out of a Matroska/WebM file: the codec's private
/// setup blob and the ordered list of per-track packets found in Cluster
/// blocks. `access_units` borrow directly from the caller's `audio_bytes` and
/// are only valid for as long as that buffer lives; only the slice of slices
/// itself is owned and must be freed via `deinit`.
pub const BlockPadding = struct { first: usize, end: usize, ns: i64 };

pub fn playbackGap(time_ns: u64, delay: usize, rate: u32, cursor: usize) usize {
    const wanted = sampleCount(time_ns, rate) -| delay;
    return if (wanted > cursor +| @max(1, rate / 1000)) wanted - cursor else 0;
}

pub fn sampleCount(ns: u64, rate: u32) usize {
    return std.math.cast(usize, @as(u128, ns) * rate / std.time.ns_per_s) orelse std.math.maxInt(usize);
}

pub const DemuxedAudio = struct {
    codec: Codec,
    channels: u16,
    codec_delay_ns: u64,
    seek_pre_roll_ns: u64,
    codec_private: []const u8,
    access_units: [][]const u8,
    /// Presentation time of each access unit, in nanoseconds from the start
    /// of the segment: the cluster's timestamp plus the block's relative
    /// timecode, scaled by TimestampScale. Same length as `access_units`;
    /// laced frames share their block's time.
    access_unit_times_ns: []u64,
    padding: []BlockPadding = &.{},
    allocator: std.mem.Allocator,

    pub fn deinit(self: *const DemuxedAudio) void {
        self.allocator.free(self.access_units);
        self.allocator.free(self.access_unit_times_ns);
        self.allocator.free(self.padding);
    }
};

// EBML IDs. Only the elements this demuxer needs to walk or recognize as
// "safe to skip" are listed; every other master or leaf element is skipped by
// its declared size without inspection.
pub const ebml_header_id: u32 = 0x1A45DFA3;
pub const segment_id: u32 = 0x18538067;
pub const tracks_id: u32 = 0x1654AE6B;
pub const track_entry_id: u32 = 0xAE;
pub const track_number_id: u32 = 0xD7;
pub const track_type_id: u32 = 0x83;
pub const codec_id_id: u32 = 0x86;
pub const codec_private_id: u32 = 0x63A2;
pub const codec_delay_id: u32 = 0x56AA;
pub const seek_pre_roll_id: u32 = 0x56BB;
pub const audio_settings_id: u32 = 0xE1;
pub const sampling_frequency_id: u32 = 0xB5;
pub const channels_id: u32 = 0x9F;
pub const info_id: u32 = 0x1549A966;
pub const timestamp_scale_id: u32 = 0x2AD7B1;
pub const cluster_id: u32 = 0x1F43B675;
pub const timecode_id: u32 = 0xE7;
pub const simple_block_id: u32 = 0xA3;
pub const block_group_id: u32 = 0xA0;
pub const block_id: u32 = 0xA1;
pub const discard_padding_id: u32 = 0x75A2;
pub const prev_size_id: u32 = 0xAB;
pub const position_id: u32 = 0xA7;
pub const silent_tracks_id: u32 = 0x5854;
pub const void_id: u32 = 0xEC;
pub const crc32_id: u32 = 0xBF;

pub const audio_track_type: u8 = 2;

/// Demuxes the first audio track out of a Matroska/WebM byte stream. Video
/// and subtitle tracks are recognized and skipped. Handles unknown-size
/// Segment and Cluster elements (used by live/streamed recordings such as
/// MediaRecorder output) and all three Matroska lacing modes.
pub fn demux(allocator: std.mem.Allocator, audio_bytes: []const u8) !DemuxedAudio {
    return demuxControlled(allocator, audio_bytes, .{});
}

pub fn demuxControlled(allocator: std.mem.Allocator, audio_bytes: []const u8, control: Control) !DemuxedAudio {
    const segment_payload = try segmentPayload(audio_bytes, control);
    var state = DemuxState{};
    errdefer state.access_units.deinit(allocator);
    errdefer state.access_unit_times_ns.deinit(allocator);
    errdefer state.padding.deinit(allocator);

    try parseSegmentControlled(allocator, segment_payload, &state, control);

    const track = state.track orelse return error.UnsupportedAudioFormat;
    const codec = track.codec orelse return error.UnsupportedAudioFormat;
    if (state.access_units.items.len == 0) return error.UnsupportedAudioFormat;
    if (track.codec_private.len == 0) return error.UnsupportedAudioFormat;

    const access_units = try state.access_units.toOwnedSlice(allocator);
    errdefer allocator.free(access_units);
    const access_unit_times_ns = try state.access_unit_times_ns.toOwnedSlice(allocator);
    errdefer allocator.free(access_unit_times_ns);

    return .{
        .codec = codec,
        .channels = track.channels,
        .codec_delay_ns = track.codec_delay_ns,
        .seek_pre_roll_ns = track.seek_pre_roll_ns,
        .codec_private = track.codec_private,
        .access_units = access_units,
        .access_unit_times_ns = access_unit_times_ns,
        .padding = try state.padding.toOwnedSlice(allocator),
        .allocator = allocator,
    };
}

const Control = @import("source.zig").Control;

fn segmentPayload(audio_bytes: []const u8, control: Control) ![]const u8 {
    try control.check();
    if (audio_bytes.len < 4) return error.UnsupportedAudioFormat;

    const ebml_elem = try readElementHeader(audio_bytes, 0);
    if (ebml_elem.id != ebml_header_id) return error.UnsupportedAudioFormat;
    var cursor = ebml_elem.data_end orelse return error.UnsupportedAudioFormat;

    while (cursor < audio_bytes.len) {
        try control.check();
        const elem = try readElementHeader(audio_bytes, cursor);
        if (elem.id == segment_id) return audio_bytes[elem.data_start .. elem.data_end orelse audio_bytes.len];
        cursor = elem.data_end orelse return error.UnsupportedAudioFormat;
    }
    return error.UnsupportedAudioFormat;
}

/// Inspect the first audio track exactly as the decoder selects it. The audio
/// demuxer requires Tracks before the first Cluster (including live WebM).
pub fn hasSupportedTrack(bytes: []const u8, control: Control) !bool {
    const segment = try segmentPayload(bytes, control);
    var cursor: usize = 0;
    while (cursor < segment.len) {
        try control.check();
        const elem = try readElementHeader(segment, cursor);
        if (elem.id == cluster_id) return false;
        if (elem.id == tracks_id) {
            const tracks = try elementPayload(segment, elem);
            if (tracks.len > (Webm.Limits{}).max_metadata_bytes) return error.ResourceLimitExceeded;
            var state = DemuxState{};
            try parseTracksControlled(tracks, &state, control);
            if (state.track) |track| return track.codec != null and track.codec_private.len != 0;
        }
        cursor = elem.data_end orelse return error.UnsupportedAudioFormat;
    }
    return false;
}

// --- EBML primitives ---------------------------------------------------

pub const VintResult = @import("ebml.zig").VintResult;
pub const SizeResult = @import("ebml.zig").SizeResult;
pub const Element = @import("ebml.zig").Element;
pub fn readElementId(bytes: []const u8, start: usize) !VintResult {
    return @import("ebml.zig").readElementId(bytes, start) catch return error.UnsupportedAudioFormat;
}
pub fn readVint(bytes: []const u8, start: usize) !SizeResult {
    return @import("ebml.zig").readVint(bytes, start) catch return error.UnsupportedAudioFormat;
}
pub fn readElementHeader(bytes: []const u8, start: usize) !Element {
    return @import("ebml.zig").readElementHeader(bytes, start) catch return error.UnsupportedAudioFormat;
}
pub fn elementPayload(bytes: []const u8, elem: Element) ![]const u8 {
    return @import("ebml.zig").elementPayload(bytes, elem) catch return error.UnsupportedAudioFormat;
}
pub fn readUint(bytes: []const u8) !u64 {
    return @import("ebml.zig").readUint(bytes) catch return error.UnsupportedAudioFormat;
}
pub fn readSignedInt(bytes: []const u8) !i64 {
    return @import("ebml.zig").readSignedInt(bytes) catch return error.UnsupportedAudioFormat;
}
pub fn readFloat(bytes: []const u8) !f64 {
    return @import("ebml.zig").readFloat(bytes) catch return error.UnsupportedAudioFormat;
}
pub fn vintLength(first_byte: u8) !usize {
    return @import("ebml.zig").vintLength(first_byte) catch return error.UnsupportedAudioFormat;
}

// --- Segment / Tracks / Clusters ---------------------------------------

pub const TrackInfo = struct {
    number: u64,
    codec: ?Codec,
    codec_private: []const u8 = &.{},
    channels: u16 = 1,
    codec_delay_ns: u64 = 0,
    seek_pre_roll_ns: u64 = 0,
};

/// Matroska's default TimestampScale: block timecodes count milliseconds.
pub const default_timestamp_scale_ns: u64 = 1_000_000;

pub const DemuxState = struct {
    track: ?TrackInfo = null,
    access_units: std.ArrayList([]const u8) = .empty,
    access_unit_times_ns: std.ArrayList(u64) = .empty,
    timestamp_scale_ns: u64 = default_timestamp_scale_ns,
    padding: std.ArrayList(BlockPadding) = .empty,
};

pub fn parseSegment(allocator: std.mem.Allocator, payload: []const u8, state: *DemuxState) !void {
    return parseSegmentControlled(allocator, payload, state, .{});
}

fn parseSegmentControlled(allocator: std.mem.Allocator, payload: []const u8, state: *DemuxState, control: Control) !void {
    var cursor: usize = 0;
    while (cursor < payload.len) {
        try control.check();
        const elem = try readElementHeader(payload, cursor);
        switch (elem.id) {
            info_id => try parseInfo(try elementPayload(payload, elem), state),
            tracks_id => try parseTracksControlled(try elementPayload(payload, elem), state, control),
            cluster_id => {
                const track = state.track orelse return error.UnsupportedAudioFormat;
                const cluster_bytes = payload[elem.data_start..];
                const consumed = try parseClusterControlled(
                    cluster_bytes,
                    elem.size,
                    track.number,
                    allocator,
                    &state.access_units,
                    &state.access_unit_times_ns,
                    state.timestamp_scale_ns,
                    &state.padding,
                    control,
                );
                cursor = elem.data_start + consumed;
                continue;
            },
            else => {},
        }
        cursor = elem.data_end orelse return error.UnsupportedAudioFormat;
    }
}

/// Reads the segment's TimestampScale, which turns cluster and block
/// timecodes into nanoseconds. Everything else in Info is ignored.
pub fn parseInfo(payload: []const u8, state: *DemuxState) !void {
    var cursor: usize = 0;
    while (cursor < payload.len) {
        const elem = try readElementHeader(payload, cursor);
        if (elem.id == timestamp_scale_id) {
            const scale = try readUint(try elementPayload(payload, elem));
            if (scale != 0) state.timestamp_scale_ns = scale;
        }
        cursor = elem.data_end orelse return error.UnsupportedAudioFormat;
    }
}

pub fn parseTracks(payload: []const u8, state: *DemuxState) !void {
    return parseTracksControlled(payload, state, .{});
}

fn parseTracksControlled(payload: []const u8, state: *DemuxState, control: Control) !void {
    var cursor: usize = 0;
    while (cursor < payload.len) {
        try control.check();
        const elem = try readElementHeader(payload, cursor);
        if (elem.id == track_entry_id and state.track == null) {
            if (try parseTrackEntry(try elementPayload(payload, elem))) |info| {
                state.track = info;
            }
        }
        cursor = elem.data_end orelse return error.UnsupportedAudioFormat;
    }
}

/// Parses one TrackEntry. Returns `null` for non-audio tracks (video,
/// subtitle, etc.) so the caller keeps looking for the first audio track.
pub fn parseTrackEntry(payload: []const u8) !?TrackInfo {
    var number: ?u64 = null;
    var track_type: ?u8 = null;
    var codec_id: []const u8 = &.{};
    var codec_private: []const u8 = &.{};
    var channels: u16 = 1;
    var codec_delay_ns: u64 = 0;
    var seek_pre_roll_ns: u64 = 0;

    var cursor: usize = 0;
    while (cursor < payload.len) {
        const elem = try readElementHeader(payload, cursor);
        switch (elem.id) {
            track_number_id => number = try readUint(try elementPayload(payload, elem)),
            track_type_id => track_type = std.math.cast(u8, try readUint(try elementPayload(payload, elem))) orelse
                return error.UnsupportedAudioFormat,
            codec_id_id => codec_id = try elementPayload(payload, elem),
            codec_private_id => codec_private = try elementPayload(payload, elem),
            codec_delay_id => codec_delay_ns = try readUint(try elementPayload(payload, elem)),
            seek_pre_roll_id => seek_pre_roll_ns = try readUint(try elementPayload(payload, elem)),
            audio_settings_id => channels = try parseAudioSettingsChannels(try elementPayload(payload, elem)),
            else => {},
        }
        cursor = elem.data_end orelse return error.UnsupportedAudioFormat;
    }

    const ttype = track_type orelse return error.UnsupportedAudioFormat;
    if (ttype != audio_track_type) return null;
    const track_number = number orelse return error.UnsupportedAudioFormat;

    var codec: ?Codec = null;
    if (std.mem.eql(u8, codec_id, "A_OPUS")) {
        codec = .opus;
    } else if (std.mem.eql(u8, codec_id, "A_VORBIS")) {
        codec = .vorbis;
    } else if (std.mem.eql(u8, codec_id, "A_FLAC")) {
        codec = .flac;
    }

    return TrackInfo{
        .number = track_number,
        .codec = codec,
        .codec_private = codec_private,
        .channels = channels,
        .codec_delay_ns = codec_delay_ns,
        .seek_pre_roll_ns = seek_pre_roll_ns,
    };
}

pub fn parseAudioSettingsChannels(payload: []const u8) !u16 {
    var channels: u16 = 1;
    var cursor: usize = 0;
    while (cursor < payload.len) {
        const elem = try readElementHeader(payload, cursor);
        switch (elem.id) {
            channels_id => channels = std.math.cast(u16, try readUint(try elementPayload(payload, elem))) orelse
                return error.UnsupportedAudioFormat,
            sampling_frequency_id => _ = try readFloat(try elementPayload(payload, elem)),
            else => {},
        }
        cursor = elem.data_end orelse return error.UnsupportedAudioFormat;
    }
    return channels;
}

pub fn isClusterChildId(id: u32) bool {
    return switch (id) {
        timecode_id, simple_block_id, block_group_id, prev_size_id, position_id, silent_tracks_id, void_id, crc32_id => true,
        else => false,
    };
}

/// Parses one Cluster's children starting at `remaining[0]` (the Cluster's
/// own `data_start`) and returns how many bytes belong to it. A known size
/// bounds the scan directly; an unknown size (streamed recordings) is
/// resolved by scanning element-by-element and stopping at the first ID that
/// is not a recognized Cluster child, which is exactly how a Cluster's
/// end is inferred when it isn't declared.
pub fn parseCluster(
    remaining: []const u8,
    known_size: ?u64,
    target_track: u64,
    allocator: std.mem.Allocator,
    access_units: *std.ArrayList([]const u8),
    access_unit_times_ns: *std.ArrayList(u64),
    timestamp_scale_ns: u64,
    padding: *std.ArrayList(BlockPadding),
) !usize {
    return parseClusterControlled(remaining, known_size, target_track, allocator, access_units, access_unit_times_ns, timestamp_scale_ns, padding, .{});
}

fn parseClusterControlled(
    remaining: []const u8,
    known_size: ?u64,
    target_track: u64,
    allocator: std.mem.Allocator,
    access_units: *std.ArrayList([]const u8),
    access_unit_times_ns: *std.ArrayList(u64),
    timestamp_scale_ns: u64,
    padding: *std.ArrayList(BlockPadding),
    control: Control,
) !usize {
    const limit: usize = if (known_size) |sz| blk: {
        const cast_size = std.math.cast(usize, sz) orelse return error.UnsupportedAudioFormat;
        if (cast_size > remaining.len) return error.UnsupportedAudioFormat;
        break :blk cast_size;
    } else remaining.len;

    var cursor: usize = 0;
    // Matroska requires a cluster's Timestamp to precede its blocks.
    var cluster_ticks: u64 = 0;
    while (cursor < limit) {
        try control.check();
        if (known_size == null) {
            const peek = readElementHeader(remaining, cursor) catch break;
            if (!isClusterChildId(peek.id)) break;
        }
        const elem = try readElementHeader(remaining, cursor);
        switch (elem.id) {
            timecode_id => cluster_ticks = try readUint(try elementPayload(remaining, elem)),
            simple_block_id => try parseBlockIntoAccessUnits(
                try elementPayload(remaining, elem),
                target_track,
                allocator,
                access_units,
                access_unit_times_ns,
                cluster_ticks,
                timestamp_scale_ns,
            ),
            block_group_id => try parseBlockGroupControlled(
                try elementPayload(remaining, elem),
                target_track,
                allocator,
                access_units,
                access_unit_times_ns,
                cluster_ticks,
                timestamp_scale_ns,
                padding,
                control,
            ),
            else => {},
        }
        cursor = elem.data_end orelse {
            if (known_size == null) break;
            return error.UnsupportedAudioFormat;
        };
        if (cursor > limit) return error.UnsupportedAudioFormat;
    }
    return cursor;
}

pub fn parseBlockGroup(
    payload: []const u8,
    target_track: u64,
    allocator: std.mem.Allocator,
    access_units: *std.ArrayList([]const u8),
    access_unit_times_ns: *std.ArrayList(u64),
    cluster_ticks: u64,
    timestamp_scale_ns: u64,
    padding: *std.ArrayList(BlockPadding),
) !void {
    return parseBlockGroupControlled(payload, target_track, allocator, access_units, access_unit_times_ns, cluster_ticks, timestamp_scale_ns, padding, .{});
}

fn parseBlockGroupControlled(
    payload: []const u8,
    target_track: u64,
    allocator: std.mem.Allocator,
    access_units: *std.ArrayList([]const u8),
    access_unit_times_ns: *std.ArrayList(u64),
    cluster_ticks: u64,
    timestamp_scale_ns: u64,
    padding: *std.ArrayList(BlockPadding),
    control: Control,
) !void {
    var cursor: usize = 0;
    const first = access_units.items.len;
    var pending_discard: ?[]const u8 = null;

    while (cursor < payload.len) {
        try control.check();
        const elem = try readElementHeader(payload, cursor);
        switch (elem.id) {
            block_id => {
                try parseBlockIntoAccessUnits(
                    try elementPayload(payload, elem),
                    target_track,
                    allocator,
                    access_units,
                    access_unit_times_ns,
                    cluster_ticks,
                    timestamp_scale_ns,
                );
            },
            discard_padding_id => pending_discard = try elementPayload(payload, elem),
            else => {},
        }
        cursor = elem.data_end orelse return error.UnsupportedAudioFormat;
    }

    if (access_units.items.len > first) if (pending_discard) |bytes| {
        const ns = try readSignedInt(bytes);
        if (ns != 0) try padding.append(allocator, .{ .first = first, .end = access_units.items.len, .ns = ns });
    };
}

/// Parses a Block/SimpleBlock body: a vint track number, a 2-byte signed
/// relative timecode, a flags byte, and then zero or more laced frames.
/// Frames belonging to a track other than `target_track` are ignored
/// entirely. Every frame kept records the block's presentation time, which
/// is what puts the decoded audio back on the recording's timeline; laced
/// frames share that time, so they read as one contiguous run.
pub fn parseBlockIntoAccessUnits(
    block_bytes: []const u8,
    target_track: u64,
    allocator: std.mem.Allocator,
    access_units: *std.ArrayList([]const u8),
    access_unit_times_ns: *std.ArrayList(u64),
    cluster_ticks: u64,
    timestamp_scale_ns: u64,
) !void {
    var reader = BlockCursor{ .bytes = block_bytes };
    const block = try describeBlock(&reader, block_bytes.len, target_track, cluster_ticks, timestamp_scale_ns) orelse return;
    var offset = reader.position;
    for (block.sizes[0..block.count]) |size| {
        try access_units.append(allocator, block_bytes[offset..][0..size]);
        try access_unit_times_ns.append(allocator, block.time_ns);
        offset += size;
    }
}

const BlockCursor = struct {
    bytes: []const u8,
    position: usize = 0,

    fn byte(self: *BlockCursor) !u8 {
        if (self.position == self.bytes.len) return error.UnsupportedAudioFormat;
        const value = self.bytes[self.position];
        self.position += 1;
        return value;
    }

    fn vint(self: anytype) !SizeResult {
        var bytes: [8]u8 = undefined;
        bytes[0] = try self.byte();
        const len = try vintLength(bytes[0]);
        for (bytes[1..len]) |*value| value.* = try self.byte();
        return readVint(bytes[0..len], 0);
    }
};

const BlockLayout = struct {
    sizes: [256]usize = undefined,
    count: usize,
    time_ns: u64,
};

fn blockTimeNs(ticks: u64, relative: i16, scale: u64) !u64 {
    const absolute = if (relative < 0)
        ticks -| @as(u64, @intCast(-@as(i32, relative)))
    else
        std.math.add(u64, ticks, @intCast(relative)) catch return error.UnsupportedAudioFormat;
    return std.math.mul(u64, absolute, scale) catch error.UnsupportedAudioFormat;
}

test "WebM block timestamps reject unrepresentable times as invalid audio" {
    const max = std.math.maxInt(u64);
    try std.testing.expectEqual(max, try blockTimeNs(max - 1, 1, 1));
    try std.testing.expectEqual(@as(u64, 0), try blockTimeNs(1, -2, 1_000_000));
    try std.testing.expectError(error.UnsupportedAudioFormat, blockTimeNs(max, 1, 1));
    try std.testing.expectError(error.UnsupportedAudioFormat, blockTimeNs(max / 2 + 1, 0, 2));
}

fn describeBlock(reader: anytype, length: usize, target: u64, ticks: u64, scale: u64) !?BlockLayout {
    const track = try BlockCursor.vint(reader);
    if (track.is_unknown) return error.UnsupportedAudioFormat;
    if (track.value != target) return null;
    const high = try reader.byte();
    const low = try reader.byte();
    const relative = std.mem.readInt(i16, &.{ high, low }, .big);
    const flags = try reader.byte();
    var result = BlockLayout{ .count = 1, .time_ns = try blockTimeNs(ticks, relative, scale) };
    const lacing: u2 = @truncate(flags >> 1);
    if (lacing != 0) result.count = @as(usize, try reader.byte()) + 1;
    var total: usize = 0;
    switch (lacing) {
        1 => for (result.sizes[0 .. result.count - 1]) |*size| {
            size.* = 0;
            while (true) {
                const value = try reader.byte();
                size.* = std.math.add(usize, size.*, value) catch return error.UnsupportedAudioFormat;
                if (value != 255) break;
            }
            total = std.math.add(usize, total, size.*) catch return error.UnsupportedAudioFormat;
        },
        2 => {
            const remaining = length - reader.position;
            if (remaining % result.count != 0) return error.UnsupportedAudioFormat;
            @memset(result.sizes[0..result.count], remaining / result.count);
            total = remaining - result.sizes[0];
        },
        3 => if (result.count > 1) {
            const first = try BlockCursor.vint(reader);
            if (first.is_unknown) return error.UnsupportedAudioFormat;
            var previous: i64 = @intCast(first.value);
            result.sizes[0] = std.math.cast(usize, previous) orelse return error.UnsupportedAudioFormat;
            total = result.sizes[0];
            for (result.sizes[1 .. result.count - 1]) |*size| {
                const encoded = try BlockCursor.vint(reader);
                if (encoded.is_unknown) return error.UnsupportedAudioFormat;
                const bias = (@as(i64, 1) << @intCast(7 * encoded.len - 1)) - 1;
                previous = std.math.add(i64, previous, @as(i64, @intCast(encoded.value)) - bias) catch return error.UnsupportedAudioFormat;
                size.* = std.math.cast(usize, previous) orelse return error.UnsupportedAudioFormat;
                total = std.math.add(usize, total, size.*) catch return error.UnsupportedAudioFormat;
            }
        },
        0 => {},
    }
    const remaining = length - reader.position;
    if (total > remaining) return error.UnsupportedAudioFormat;
    result.sizes[result.count - 1] = remaining - total;
    for (result.sizes[0..result.count]) |size| if (size == 0) return error.UnsupportedAudioFormat;
    return result;
}

const Source = @import("source.zig").Source;
const Webm = @import("webm.zig");
pub const Packet = struct {
    offset: u64,
    time_ns: u64,
    size: usize,
    prefix: [16]u8 = @splat(0),
};

pub const PacketSource = struct {
    source: *Source,
    packets: []const Packet,
    seek_pre_roll_ns: u64 = 0,

    pub fn read(self: PacketSource, index: usize) !@import("source.zig").Lease {
        if (index >= self.packets.len) return error.UnsupportedAudioFormat;
        const packet = self.packets[index];
        return self.source.readSparse(packet.offset, packet.size);
    }
};

/// Immutable packet geometry. The directory holds no source or payload lease.
pub const Directory = struct {
    track: TrackInfo,
    packets: []Packet,
    padding: []BlockPadding,
    allocator: std.mem.Allocator,

    pub fn init(a: std.mem.Allocator, source: *Source, limits: Webm.Limits) !Directory {
        return initWithFlacPacketLimit(a, source, limits, limits.max_packet_bytes, error.ResourceLimitExceeded);
    }

    /// FLAC packets may hold multiple frames and need not fit in one read.
    pub fn initWithFlacPacketLimit(a: std.mem.Allocator, source: *Source, limits: Webm.Limits, max_flac_packet_bytes: usize, comptime limit_error: anyerror) !Directory {
        var scan = Webm.Scan{ .input = source, .limits = limits };
        const header = try scan.rawHeader(0, source.length());
        if (header.id != ebml_header_id or header.unknown) return error.UnsupportedAudioFormat;
        var offset = header.end;
        while (offset < source.length()) {
            const element = try scan.rawHeader(offset, source.length());
            if (element.id == segment_id) return scanSegment(a, &scan, element, max_flac_packet_bytes, limit_error);
            if (element.unknown) return error.UnsupportedAudioFormat;
            offset = element.end;
        }
        return error.UnsupportedAudioFormat;
    }

    pub fn deinit(self: Directory) void {
        self.allocator.free(self.track.codec_private);
        self.allocator.free(self.packets);
        self.allocator.free(self.padding);
    }
};

/// Collect audio geometry while a video reader visits the same blocks.
pub const DirectoryBuilder = struct {
    allocator: std.mem.Allocator,
    limits: Webm.Limits,
    pool: ?*@import("admission.zig").Pool = null,
    track: ?TrackInfo = null,
    packets: std.ArrayList(Packet) = .empty,
    padding: std.ArrayList(BlockPadding) = .empty,
    failure: ?anyerror = null,
    deferred: std.ArrayList(DeferredBlock) = .empty,

    pub const DeferredBlock = struct {
        element: Webm.Element,
        discard: ?Webm.ObservedDiscard,
        prefix: [12]u8,
        prefix_len: u8,
        packet_index: usize,
        padding_index: usize,
        packet_count: u16,
        ticks: u64,
        scale: u64,
    };

    pub fn observer(self: *DirectoryBuilder) Webm.BlockObserver {
        return .{ .context = self, .tracks = tracks, .block = block };
    }

    fn tracks(context: *anyopaque, bytes: []const u8) void {
        const self: *DirectoryBuilder = @ptrCast(@alignCast(context));
        const suspended = if (self.pool) |pool| pool.swapReclaimer(null) else null;
        defer if (self.pool) |pool| pool.setReclaimer(suspended);
        if (self.failure != null) return;
        self.collectTracks(bytes) catch |err| self.fail(err);
    }

    fn collectTracks(self: *DirectoryBuilder, bytes: []const u8) !void {
        if (bytes.len > self.limits.max_metadata_bytes) return error.AudioTooLarge;
        var parsed = DemuxState{};
        try parseTracks(bytes, &parsed);
        var track = parsed.track orelse return error.UnsupportedAudioFormat;
        if (track.codec == null or track.codec_private.len == 0) return error.UnsupportedAudioFormat;
        track.codec_private = try self.allocator.dupe(u8, track.codec_private);
        self.track = track;
    }

    fn block(context: *anyopaque, input: *Source, elem: Webm.Element, discard: ?Webm.ObservedDiscard, prefix: []const u8, ticks: u64, scale: u64) void {
        const self: *DirectoryBuilder = @ptrCast(@alignCast(context));
        const suspended = if (self.pool) |pool| pool.swapReclaimer(null) else null;
        defer if (self.pool) |pool| pool.setReclaimer(suspended);
        if (self.failure != null) return;
        self.observeBlock(input, elem, discard, prefix, ticks, scale) catch |err| self.fail(err);
    }

    fn observeBlock(self: *DirectoryBuilder, input: *Source, elem: Webm.Element, discard: ?Webm.ObservedDiscard, prefix: []const u8, ticks: u64, scale: u64) !void {
        const track = self.track orelse return error.UnsupportedAudioFormat;
        const number = try @import("ebml.zig").readVint(prefix, 0);
        if (number.value != track.number) return;
        const before = self.packets.items.len;
        self.collectBlock(input, elem, discard, prefix, ticks, scale, true) catch |err| {
            if (err != error.AudioDirectoryNeedsRead) return err;
            self.packets.shrinkRetainingCapacity(before);
            // The fixed block header includes the lace count. Reserve the
            // final positions now and fill them after video preparation.
            if (prefix.len < number.len + 3) return error.UnsupportedAudioFormat;
            const flags = prefix[number.len + 2];
            const count = if (flags & 6 == 0) 1 else count: {
                if (prefix.len < number.len + 4) return error.UnsupportedAudioFormat;
                break :count @as(usize, prefix[number.len + 3]) + 1;
            };
            const limit = @min(self.limits.max_packets, self.limits.max_index_bytes / @sizeOf(Packet));
            if (count > limit -| before) return error.AudioTooLarge;
            var entry = DeferredBlock{
                .element = elem,
                .discard = discard,
                .prefix = undefined,
                .prefix_len = @intCast(prefix.len),
                .packet_index = before,
                .packet_count = @intCast(count),
                .padding_index = self.padding.items.len,
                .ticks = ticks,
                .scale = scale,
            };
            @memcpy(entry.prefix[0..prefix.len], prefix);
            if (discard != null) try self.padding.append(self.allocator, .{ .first = before, .end = before + count, .ns = 0 });
            if (before + count > self.packets.capacity)
                try self.packets.ensureTotalCapacityPrecise(self.allocator, @min(limit, @max(before + count, self.packets.capacity *| 2)));
            self.packets.items.len = before + count;
            try self.deferred.append(self.allocator, entry);
        };
    }

    pub fn resolve(self: *DirectoryBuilder, input: *Source) !void {
        if (self.failure) |err| return err;
        if (self.deferred.items.len == 0) return;
        var padding: [1]BlockPadding = undefined;
        for (self.deferred.items) |entry| {
            try input.checkControl();
            const slots = self.packets.items[entry.packet_index..][0..entry.packet_count];
            var fill = DirectoryBuilder{
                .allocator = self.allocator,
                .limits = self.limits,
                .track = self.track,
                .packets = .initBuffer(slots),
                .padding = .initBuffer(&padding),
            };
            fill.limits.max_packets = slots.len;
            try fill.collectBlock(input, entry.element, entry.discard, entry.prefix[0..entry.prefix_len], entry.ticks, entry.scale, false);
            if (fill.packets.items.len != slots.len) return error.UnsupportedAudioFormat;
            if (fill.padding.items.len != 0) self.padding.items[entry.padding_index].ns = padding[0].ns;
        }
        var count: usize = 0;
        for (self.padding.items) |entry| {
            if (entry.ns == 0) continue;
            self.padding.items[count] = entry;
            count += 1;
        }
        self.padding.shrinkRetainingCapacity(count);
        self.deferred.clearAndFree(self.allocator);
    }

    pub fn compactResolved(self: *DirectoryBuilder) void {
        std.debug.assert(self.failure == null and self.deferred.items.len == 0);
        self.packets.shrinkAndFree(self.allocator, self.packets.items.len);
        self.padding.shrinkAndFree(self.allocator, self.padding.items.len);
    }

    fn collectBlock(self: *DirectoryBuilder, input: *Source, elem: Webm.Element, discard: ?Webm.ObservedDiscard, prefix: []const u8, ticks: u64, scale: u64, resident_only: bool) !void {
        const track = self.track orelse return error.UnsupportedAudioFormat;
        var scan = Webm.Scan{ .input = input, .limits = self.limits };
        const before = self.packets.items.len;
        const limit = if (track.codec == .flac) std.math.cast(usize, input.length()) orelse std.math.maxInt(usize) else self.limits.max_packet_bytes;
        try indexBlock(self.allocator, &scan, elem, track, ticks, scale, &self.packets, limit, prefix, resident_only, error.AudioTooLarge);
        if (self.packets.items.len != before) if (discard) |field| {
            const element = field.element;
            if (element.end - element.payload > 8) return error.UnsupportedAudioFormat;
            var buffer = field.bytes;
            const bytes = buffer[0..@intCast(element.end - element.payload)];
            const ns = if (field.present) try readSignedInt(bytes) else if (resident_only) count: {
                if (try input.peek(element.payload, bytes) != bytes.len) return error.AudioDirectoryNeedsRead;
                break :count try readSignedInt(bytes);
            } else count: {
                var lease = try input.readSparse(element.payload, bytes.len);
                defer lease.deinit();
                break :count try readSignedInt(lease.bytes);
            };
            if (ns != 0) {
                if (self.padding.items.len == self.padding.capacity) try self.padding.ensureUnusedCapacity(self.allocator, 1);
                self.padding.appendAssumeCapacity(.{ .first = before, .end = self.packets.items.len, .ns = ns });
            }
        };
    }

    /// Borrow the accumulated geometry through the caller's audio index build.
    pub fn borrowDirectory(self: *DirectoryBuilder) !Directory {
        if (self.failure) |err| return err;
        const track = self.track orelse return error.UnsupportedAudioFormat;
        if (self.deferred.items.len != 0) return error.AudioDirectoryNeedsRead;
        if (self.packets.items.len == 0) return error.UnsupportedAudioFormat;
        return .{ .track = track, .packets = self.packets.items, .padding = self.padding.items, .allocator = self.allocator };
    }

    pub fn fail(self: *DirectoryBuilder, err: anyerror) void {
        self.deinit();
        self.failure = err;
    }

    pub fn deinit(self: *DirectoryBuilder) void {
        if (self.track) |track| self.allocator.free(track.codec_private);
        self.packets.clearAndFree(self.allocator);
        self.padding.clearAndFree(self.allocator);
        self.deferred.clearAndFree(self.allocator);
        self.track = null;
    }
};

const RangeBlock = struct {
    source: *Source,
    start: u64,
    length: usize,
    initial: []const u8 = &.{},
    position: usize = 0,
    lease: ?@import("source.zig").Lease = null,
    lease_start: usize = 0,
    resident_only: bool = false,
    resident: [64]u8 = undefined,
    resident_len: usize = 0,

    fn byte(self: *RangeBlock) !u8 {
        if (self.position == self.length) return error.UnsupportedAudioFormat;
        if (self.position < self.initial.len) {
            const value = self.initial[self.position];
            self.position += 1;
            return value;
        }
        if (self.resident_only) {
            if (self.position < self.lease_start or self.position - self.lease_start >= self.resident_len) {
                self.lease_start = self.position;
                self.resident_len = try self.source.peek(self.start + self.position, self.resident[0..@min(self.resident.len, self.length - self.position)]);
                if (self.resident_len == 0) return error.AudioDirectoryNeedsRead;
            }
            const value = self.resident[self.position - self.lease_start];
            self.position += 1;
            return value;
        }
        if (self.lease == null or self.position - self.lease_start >= self.lease.?.bytes.len) {
            self.close();
            self.lease_start = self.position;
            self.lease = try self.source.readSparse(self.start + self.position, @min(if (self.position == 0) @as(usize, 12) else 64, self.length - self.position));
        }
        const value = self.lease.?.bytes[self.position - self.lease_start];
        self.position += 1;
        return value;
    }

    fn close(self: *RangeBlock) void {
        if (self.lease) |*lease| lease.deinit();
        self.lease = null;
    }
};

fn scanSegment(a: std.mem.Allocator, scan: *Webm.Scan, segment: Webm.Element, max_flac_packet_bytes: usize, comptime limit_error: anyerror) !Directory {
    var state = DemuxState{};
    defer if (state.track) |track| a.free(track.codec_private);
    var packets: std.ArrayList(Packet) = .empty;
    defer packets.deinit(a);
    defer state.padding.deinit(a);
    var pos = segment.payload;
    while (pos < segment.end) {
        const elem = try scan.rawHeader(pos, segment.end);
        if (elem.id == cluster_id) {
            const track = state.track orelse return error.UnsupportedAudioFormat;
            const packet_limit = if (track.codec == .flac) max_flac_packet_bytes else scan.limits.max_packet_bytes;
            pos = try scanCluster(a, scan, elem, track, state.timestamp_scale_ns, &packets, &state.padding, packet_limit, limit_error);
            continue;
        }
        if (elem.unknown) return error.UnsupportedAudioFormat;
        const size = elem.end - elem.payload;
        if (elem.id == info_id or (elem.id == tracks_id and state.track == null)) {
            if (size > scan.limits.max_metadata_bytes) return limit_error;
            var lease = try scan.input.readSparse(elem.payload, @intCast(size));
            defer lease.deinit();
            if (elem.id == info_id) {
                try parseInfo(lease.bytes, &state);
            } else {
                var parsed = DemuxState{};
                try parseTracks(lease.bytes, &parsed);
                if (parsed.track) |track| {
                    if (track.codec == null or track.codec_private.len == 0) return error.UnsupportedAudioFormat;
                    var owned = track;
                    owned.codec_private = try a.dupe(u8, track.codec_private);
                    state.track = owned;
                }
            }
        }
        pos = elem.end;
    }
    const track = state.track orelse return error.UnsupportedAudioFormat;
    if (packets.items.len == 0) return error.UnsupportedAudioFormat;
    const owned = try packets.toOwnedSlice(a);
    errdefer a.free(owned);
    const padding = try state.padding.toOwnedSlice(a);
    state.track = null;
    return .{ .track = track, .packets = owned, .padding = padding, .allocator = a };
}

fn scanCluster(a: std.mem.Allocator, scan: *Webm.Scan, cluster: Webm.Element, track: TrackInfo, scale: u64, packets: *std.ArrayList(Packet), padding: *std.ArrayList(BlockPadding), packet_limit: usize, comptime limit_error: anyerror) !u64 {
    var ticks: u64 = 0;
    var pos = cluster.payload;
    while (pos < cluster.end) {
        const child = try scan.rawHeader(pos, cluster.end);
        if (cluster.unknown and !isClusterChildId(child.id)) break;
        if (child.unknown) return error.UnsupportedAudioFormat;
        const before = packets.items.len;
        switch (child.id) {
            timecode_id => {
                if (child.end - child.payload > 8) return error.UnsupportedAudioFormat;
                var lease = try scan.input.readSparse(child.payload, @intCast(child.end - child.payload));
                defer lease.deinit();
                ticks = try readUint(lease.bytes);
            },
            simple_block_id => try indexBlock(a, scan, child, track, ticks, scale, packets, packet_limit, &.{}, false, limit_error),
            block_group_id => {
                var discard: ?Webm.Element = null;
                var nested = child.payload;
                while (nested < child.end) {
                    const field = try scan.rawHeader(nested, child.end);
                    if (field.unknown) return error.UnsupportedAudioFormat;
                    switch (field.id) {
                        block_id => try indexBlock(a, scan, field, track, ticks, scale, packets, packet_limit, &.{}, false, limit_error),
                        discard_padding_id => discard = field,
                        else => {},
                    }
                    nested = field.end;
                }
                if (packets.items.len != before) if (discard) |field| {
                    if (field.end - field.payload > 8) return error.UnsupportedAudioFormat;
                    var lease = try scan.input.readSparse(field.payload, @intCast(field.end - field.payload));
                    defer lease.deinit();
                    const ns = try readSignedInt(lease.bytes);
                    if (ns != 0) try padding.append(a, .{ .first = before, .end = packets.items.len, .ns = ns });
                };
            },
            else => {},
        }
        pos = child.end;
    }
    return pos;
}

fn indexBlock(a: std.mem.Allocator, scan: *Webm.Scan, elem: Webm.Element, track: TrackInfo, ticks: u64, scale: u64, packets: *std.ArrayList(Packet), packet_limit: usize, prefix: []const u8, resident_only: bool, comptime limit_error: anyerror) !void {
    const length = std.math.cast(usize, elem.end - elem.payload) orelse return limit_error;
    var reader = RangeBlock{ .source = scan.input, .start = elem.payload, .length = length, .initial = prefix, .resident_only = resident_only };
    defer reader.close();
    const block = try describeBlock(&reader, length, track.number, ticks, scale) orelse return;
    const limit = @min(scan.limits.max_packets, scan.limits.max_index_bytes / @sizeOf(Packet));
    const count = packets.items.len + block.count;
    if (count > limit) return limit_error;
    if (count > packets.capacity) try packets.ensureTotalCapacityPrecise(a, @min(limit, @max(count, packets.capacity *| 2)));
    var offset = reader.position;
    for (block.sizes[0..block.count]) |size| {
        if (size > packet_limit) return limit_error;
        var packet = Packet{ .offset = elem.payload + offset, .time_ns = block.time_ns, .size = size };
        reader.position = offset;
        for (packet.prefix[0..@min(size, if (track.codec == .flac) packet.prefix.len else 2)]) |*value| value.* = try reader.byte();
        packets.appendAssumeCapacity(packet);
        offset += size;
    }
}

test "WebM sealed directory releases unused packet and padding capacity" {
    const a = std.testing.allocator;
    var builder = DirectoryBuilder{ .allocator = a, .limits = .{} };
    defer builder.deinit();
    try builder.packets.ensureTotalCapacityPrecise(a, 16);
    builder.packets.appendAssumeCapacity(.{ .offset = 1, .size = 8, .time_ns = 0 });
    try builder.padding.ensureTotalCapacityPrecise(a, 8);
    builder.compactResolved();
    try std.testing.expectEqual(@as(usize, 1), builder.packets.capacity);
    try std.testing.expectEqual(@as(usize, 0), builder.padding.capacity);
    try std.testing.expectEqual(@as(u64, 1), builder.packets.items[0].offset);
}

test "WebM borrowed and range indexes preserve signed block padding" {
    const a = std.testing.allocator;
    const track = TrackInfo{ .number = 1, .codec = .opus };
    const padded_block = [_]u8{ 0xa0, 0x8b, 0xa1, 0x85, 0x81, 0, 0, 0, 0, 0x75, 0xa2, 0x81, 1 };
    const plain_block = [_]u8{ 0xa3, 0x85, 0x81, 0, 0, 0, 0 };
    for ([_][]const u8{ &(padded_block ++ plain_block), &padded_block }) |contents| {
        var bytes: [padded_block.len + plain_block.len]u8 = undefined;
        @memcpy(bytes[0..contents.len], contents);
        const interior = contents.len != padded_block.len;
        if (!interior) bytes[padded_block.len - 1] = 0xff;

        var units: std.ArrayList([]const u8) = .empty;
        defer units.deinit(a);
        var times: std.ArrayList(u64) = .empty;
        defer times.deinit(a);
        var borrowed_padding: std.ArrayList(BlockPadding) = .empty;
        defer borrowed_padding.deinit(a);
        _ = try parseCluster(bytes[0..contents.len], contents.len, track.number, a, &units, &times, default_timestamp_scale_ns, &borrowed_padding);

        var source = Source{ .allocator = a, .identity = "block-padding", .storage = .{ .borrowed = bytes[0..contents.len] } };
        var scan = Webm.Scan{ .input = &source, .limits = .{} };
        var packets: std.ArrayList(Packet) = .empty;
        defer packets.deinit(a);
        var range_padding: std.ArrayList(BlockPadding) = .empty;
        defer range_padding.deinit(a);
        _ = try scanCluster(a, &scan, .{ .id = cluster_id, .payload = 0, .end = contents.len, .unknown = false }, track, default_timestamp_scale_ns, &packets, &range_padding, 1024, error.ResourceLimitExceeded);
        try std.testing.expectEqualSlices(BlockPadding, &.{.{ .first = 0, .end = 1, .ns = if (interior) 1 else -1 }}, borrowed_padding.items);
        try std.testing.expectEqualSlices(BlockPadding, borrowed_padding.items, range_padding.items);
    }
}

test "WebM joint video and audio index reuses the block prefix" {
    const a = std.testing.allocator;
    const video_fields = "\xd7\x81\x01\x83\x81\x01\x86\x85V_VP9\xe0\x86\xb0\x81\x10\xba\x81\x10";
    const audio_fields = "\xd7\x81\x02\x83\x81\x02\x86\x86A_OPUS\x63\xa2\x81\x01";
    const video_entry = "\xae" ++ [_]u8{0x80 | video_fields.len} ++ video_fields;
    const audio_entry = "\xae" ++ [_]u8{0x80 | audio_fields.len} ++ audio_fields;
    const track_bytes = video_entry ++ audio_entry;
    const cluster = "\xe7\x81\x00\xa3\x85\x81\x00\x00\x80\x01" ++
        "\xa0\x95\xa1\x86\x82\x00\x01\x00\xf8\xff\x75\xa2\x20\x00\x08\xff\xff\xff\xff\xff\xff\xff\xff" ++ "\xa0\x8c\xa1\x86\x82\x00\x02\x00\xf8\xff\x75\xa2\x81\x01";
    const segment = "\x16\x54\xae\x6b" ++ [_]u8{0x80 | track_bytes.len} ++ track_bytes ++
        "\x1f\x43\xb6\x75" ++ [_]u8{0x80 | cluster.len} ++ cluster;
    const bytes = "\x1a\x45\xdf\xa3\x87\x42\x82\x84webm" ++
        "\x18\x53\x80\x67" ++ [_]u8{0x80 | segment.len} ++ segment;
    try std.testing.expect(try hasSupportedTrack(bytes, .{}));
    const Cancel = struct {
        checks: usize = 0,
        stop_at: ?usize = null,

        fn check(context: ?*const anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(context.?)));
            self.checks += 1;
            if (self.checks == self.stop_at) return error.Canceled;
        }
    };
    var cancel = Cancel{};
    const control = Control{ .context = &cancel, .check_fn = Cancel.check };
    var demuxed = try demuxControlled(std.testing.allocator, bytes, control);
    demuxed.deinit();
    cancel = .{ .stop_at = cancel.checks };
    try std.testing.expectError(error.Canceled, demuxControlled(std.testing.allocator, bytes, control));
    // Track selection needs no Cluster payload, even in a live Segment.
    const live_header = "\x1a\x45\xdf\xa3\x80\x18\x53\x80\x67\xff";
    const tracks_header = "\x16\x54\xae\x6b";
    try std.testing.expect(try hasSupportedTrack(live_header ++ tracks_header ++ [_]u8{0x80 | track_bytes.len} ++ track_bytes, .{}));
    try std.testing.expect(!try hasSupportedTrack(live_header ++ tracks_header ++ [_]u8{0x80 | video_entry.len} ++ video_entry, .{}));
    // A later Opus track cannot turn an unsupported first audio track into a soundtrack.
    const unsupported = "\xae\x8e\xd7\x81\x03\x83\x81\x02\x86\x86A_NONE";
    const two_tracks = unsupported ++ audio_entry;
    try std.testing.expect(!try hasSupportedTrack(live_header ++ tracks_header ++ [_]u8{0x80 | two_tracks.len} ++ two_tracks, .{}));
    try std.testing.expectError(error.UnsupportedAudioFormat, hasSupportedTrack(live_header ++ tracks_header ++ "\x86\xae", .{}));
    const Fixture = struct {
        fn read(_: *anyopaque, offset: u64, out: []u8, _: @import("source.zig").Control) !usize {
            @memcpy(out, bytes[@intCast(offset)..][0..out.len]);
            return out.len;
        }
        fn peek(_: *anyopaque, offset: u64, out: []u8) usize {
            @memcpy(out, bytes[@intCast(offset)..][0..out.len]);
            return out.len;
        }
    };
    var marker: u8 = 0;
    const range = @import("source.zig").Range{ .context = &marker, .length = bytes.len, .read_at = Fixture.read };
    var plain = Source{ .allocator = a, .identity = "a/v", .storage = .{ .range = range } };
    var video = try Webm.Reader.init(a, &plain, .{});
    defer video.deinit();
    var joint = Source{ .allocator = a, .identity = plain.identity, .storage = .{ .range = range }, .limits = .{ .max_reads = plain.reads, .max_total_bytes = plain.total_bytes } };
    joint.storage.range.peek_at = Fixture.peek;
    var builder = DirectoryBuilder{ .allocator = a, .limits = .{} };
    defer builder.deinit();
    var reader = try Webm.Reader.initObserved(a, &joint, .{}, builder.observer());
    defer reader.deinit();
    try std.testing.expectEqual(plain.reads, joint.reads);
    try std.testing.expectEqual(plain.total_bytes, joint.total_bytes);
    try std.testing.expectEqualSlices(Webm.Packet, video.packets, reader.packets);
    const observed = try builder.borrowDirectory();
    var standalone = Source{ .allocator = a, .identity = plain.identity, .storage = .{ .range = range } };
    const baseline = try Directory.init(a, &standalone, .{});
    defer baseline.deinit();
    try std.testing.expectEqualSlices(Packet, baseline.packets, observed.packets);
    try std.testing.expectEqualSlices(BlockPadding, baseline.padding, observed.padding);

    var denied = DirectoryBuilder{ .allocator = a, .limits = .{ .max_packets = 0 } };
    defer denied.deinit();
    var video_only = try Webm.Reader.initObserved(a, &standalone, .{}, denied.observer());
    defer video_only.deinit();
    try std.testing.expectEqualSlices(Webm.Packet, video.packets, video_only.packets);
    try std.testing.expectError(error.AudioTooLarge, denied.borrowDirectory());

    var uncached = Source{ .allocator = a, .identity = plain.identity, .storage = .{ .range = range }, .limits = joint.limits };
    var directory_memory = std.testing.FailingAllocator.init(a, .{});
    var deferred = DirectoryBuilder{ .allocator = directory_memory.allocator(), .limits = .{} };
    defer deferred.deinit();
    var uncached_video = try Webm.Reader.initObserved(a, &uncached, .{}, deferred.observer());
    defer uncached_video.deinit();
    try std.testing.expectEqualSlices(Webm.Packet, video.packets, uncached_video.packets);
    try std.testing.expectEqual(plain.reads, uncached.reads);
    try std.testing.expectError(error.AudioDirectoryNeedsRead, deferred.borrowDirectory());
    try std.testing.expectEqual(@as(usize, 1), deferred.deferred.items.len);
    try std.testing.expectEqual(baseline.packets.len, deferred.packets.items.len);
    uncached.limits = .{};
    directory_memory.fail_index = directory_memory.alloc_index;
    try deferred.resolve(&uncached);
    const resolved = try deferred.borrowDirectory();
    try std.testing.expectEqualSlices(Packet, baseline.packets, resolved.packets);
    try std.testing.expectEqualSlices(BlockPadding, baseline.padding, resolved.padding);
    try std.testing.expectEqual(plain.reads + 1, uncached.reads);
}

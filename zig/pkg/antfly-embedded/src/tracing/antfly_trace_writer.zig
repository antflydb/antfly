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
const platform_sync = @import("antfly_platform").sync;

/// Event emitted by instrumented Antfly transaction code for TLA+ trace validation.
pub const AntflyTracingEvent = struct {
    name: []const u8,
    txn_id: [16]u8,
    shard_id: []const u8, // "" for coordinator-level events
    /// Key-value state snapshot. Caller must ensure slices live until writeEvent returns.
    write_keys: []const []const u8 = &.{},
    delete_keys: []const []const u8 = &.{},
    predicate_keys: []const []const u8 = &.{},
    timestamp: ?u64 = null,
    reason: ?[]const u8 = null,
};

/// Vtable interface for receiving Antfly trace events.
pub const AntflyTraceWriter = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        trace_event: *const fn (ptr: *anyopaque, event: *const AntflyTracingEvent) void,
    };

    pub fn traceEvent(self: AntflyTraceWriter, event: *const AntflyTracingEvent) void {
        self.vtable.trace_event(self.ptr, event);
    }
};

/// Writes Antfly trace events as ndjson compatible with TraceAntflyTransaction.tla.
/// Each line: {"tag":"antfly-trace","event":{"name":"...","txnId":"...","shardId":"...","state":{...}}}
pub const AntflyNdjsonTraceWriter = struct {
    mutex: std.atomic.Mutex = .unlocked,
    writer: *std.Io.Writer,
    shared_mutex: ?*std.atomic.Mutex = null,

    pub fn traceWriter(self: *AntflyNdjsonTraceWriter) AntflyTraceWriter {
        return .{
            .ptr = self,
            .vtable = &.{
                .trace_event = traceEvent,
            },
        };
    }

    fn traceEvent(ptr: *anyopaque, event: *const AntflyTracingEvent) void {
        const self: *AntflyNdjsonTraceWriter = @ptrCast(@alignCast(ptr));
        const mutex = self.shared_mutex orelse &self.mutex;
        platform_sync.lockYielding(mutex);
        defer mutex.unlock();
        self.writeEvent(event) catch {};
        self.writer.flush() catch {};
    }

    fn writeEvent(self: *AntflyNdjsonTraceWriter, event: *const AntflyTracingEvent) !void {
        const w = self.writer;

        try w.writeAll("{\"tag\":\"antfly-trace\",\"event\":{");

        // name
        try w.writeAll("\"name\":");
        try writeByteString(w, event.name);

        // txnId (hex)
        try w.writeAll(",\"txnId\":\"");
        try writeHex(w, &event.txn_id);
        try w.writeAll("\"");

        // shardId (always present, may be empty)
        try w.writeAll(",\"shardId\":");
        try writeByteString(w, event.shard_id);

        // state object — always emit for write-intent events so TLA+ spec
        // can access fields unconditionally; for other events, only when non-empty
        const is_write_intent = std.mem.eql(u8, event.name, "WriteIntentOnShard") or
            std.mem.eql(u8, event.name, "WriteIntentFails");
        const has_state = is_write_intent or
            event.timestamp != null or
            event.reason != null;

        if (has_state) {
            try w.writeAll(",\"state\":{");
            var first = true;

            if (is_write_intent or event.write_keys.len > 0) {
                try w.writeAll("\"writeKeys\":");
                try writeStringArray(w, event.write_keys);
                first = false;
            }
            if (is_write_intent or event.delete_keys.len > 0) {
                if (!first) try w.writeAll(",");
                try w.writeAll("\"deleteKeys\":");
                try writeStringArray(w, event.delete_keys);
                first = false;
            }
            if (is_write_intent or event.predicate_keys.len > 0) {
                if (!first) try w.writeAll(",");
                try w.writeAll("\"predicateKeys\":");
                try writeStringArray(w, event.predicate_keys);
                first = false;
            }
            if (event.timestamp) |ts| {
                if (!first) try w.writeAll(",");
                try w.print("\"timestamp\":{d}", .{ts});
                first = false;
            }
            if (event.reason) |reason| {
                if (!first) try w.writeAll(",");
                try w.writeAll("\"reason\":");
                try writeByteString(w, reason);
            }

            try w.writeAll("}");
        }

        try w.writeAll("}}\n");
    }
};

fn writeHex(w: *std.Io.Writer, bytes: []const u8) !void {
    for (bytes) |b| {
        try w.print("{x:0>2}", .{b});
    }
}

fn writeStringArray(w: *std.Io.Writer, items: []const []const u8) !void {
    try w.writeAll("[");
    for (items, 0..) |item, i| {
        if (i > 0) try w.writeAll(",");
        try writeByteString(w, item);
    }
    try w.writeAll("]");
}

/// Transaction keys are opaque bytes, including private keys with embedded
/// digests. Map each non-printable or non-ASCII byte to its Latin-1 JSON escape:
/// this is injective for byte strings and keeps every trace line valid UTF-8.
fn writeByteString(w: *std.Io.Writer, bytes: []const u8) !void {
    try w.writeByte('"');
    for (bytes) |byte| switch (byte) {
        '"' => try w.writeAll("\\\""),
        '\\' => try w.writeAll("\\\\"),
        0x20...0x21, 0x23...0x5b, 0x5d...0x7e => try w.writeByte(byte),
        else => try w.print("\\u00{x:0>2}", .{byte}),
    };
    try w.writeByte('"');
}

/// Protocol events for TLA+ trace conformance of derived-index replay, index
/// repair and enrichment leases (zig/specs/tla/storage/db/Trace*.tla). Only
/// the VOPR exporter (`vopr tla --domain derived`) sets `protocol_sink`, for
/// the duration of one single-threaded replay; production never sets it, so
/// `protocolEvent` is one load and branch. Emission never feeds back into the
/// emitting code.
pub var protocol_sink: ?*std.Io.Writer = null;

pub const ProtocolValue = union(enum) {
    int: u64,
    text: []const u8,
    flag: bool,
    /// A hint mask, written as the sorted list of set bit positions.
    bits: u8,
};

pub const ProtocolField = struct {
    key: []const u8,
    value: ProtocolValue,

    pub fn int(key: []const u8, value: u64) ProtocolField {
        return .{ .key = key, .value = .{ .int = value } };
    }
    pub fn text(key: []const u8, value: []const u8) ProtocolField {
        return .{ .key = key, .value = .{ .text = value } };
    }
    pub fn flag(key: []const u8, value: bool) ProtocolField {
        return .{ .key = key, .value = .{ .flag = value } };
    }
    pub fn bits(key: []const u8, value: u8) ProtocolField {
        return .{ .key = key, .value = .{ .bits = value } };
    }
};

pub inline fn protocolTracing() bool {
    return protocol_sink != null;
}

pub fn protocolEvent(name: []const u8, fields: []const ProtocolField) void {
    const w = protocol_sink orelse return;
    writeProtocolEvent(w, name, fields) catch {};
}

fn writeProtocolEvent(w: *std.Io.Writer, name: []const u8, fields: []const ProtocolField) !void {
    try w.writeAll("{\"tag\":\"antfly-trace\",\"event\":{\"name\":");
    try writeByteString(w, name);
    for (fields) |field| {
        try w.writeAll(",");
        try writeByteString(w, field.key);
        try w.writeAll(":");
        switch (field.value) {
            .int => |value| try w.print("{d}", .{value}),
            .text => |value| try writeByteString(w, value),
            .flag => |value| try w.writeAll(if (value) "true" else "false"),
            .bits => |value| {
                try w.writeAll("[");
                var first = true;
                for (0..8) |bit| {
                    if ((value >> @intCast(bit)) & 1 == 0) continue;
                    if (!first) try w.writeAll(",");
                    try w.print("{d}", .{bit});
                    first = false;
                }
                try w.writeAll("]");
            },
        }
    }
    try w.writeAll("}}\n");
}

test "antfly protocol events are single-line JSON and silent without a sink" {
    protocolEvent("replay.append", &.{ProtocolField.int("seq", 1)});
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();
    protocol_sink = &out.writer;
    defer protocol_sink = null;
    protocolEvent("replay.append", &.{ ProtocolField.int("seq", 7), ProtocolField.bits("hints", 0b101), ProtocolField.text("index", "a\"b"), ProtocolField.flag("ok", true) });
    try std.testing.expectEqualStrings(
        "{\"tag\":\"antfly-trace\",\"event\":{\"name\":\"replay.append\",\"seq\":7,\"hints\":[0,2],\"index\":\"a\\\"b\",\"ok\":true}}\n",
        out.written(),
    );
}

test "antfly trace writer emits valid ndjson" {
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();

    var trace_writer = AntflyNdjsonTraceWriter{
        .writer = &out.writer,
    };

    const keys = [_][]const u8{ "key1", "key2" };
    const event = AntflyTracingEvent{
        .name = "WriteIntentOnShard",
        .txn_id = @as([16]u8, @splat(0x55)),
        .shard_id = "42",
        .write_keys = keys[0..],
        .timestamp = 100,
    };

    trace_writer.traceWriter().traceEvent(&event);

    const output = out.written();
    try std.testing.expect(std.mem.indexOf(u8, output, "\"tag\":\"antfly-trace\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, output, "\"name\":\"WriteIntentOnShard\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, output, "\"shardId\":\"42\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, output, "\"writeKeys\":[\"key1\",\"key2\"]") != null);
}

test "antfly trace writer preserves opaque keys as valid single-line JSON" {
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();
    var trace_writer = AntflyNdjsonTraceWriter{ .writer = &out.writer };
    const binary_key = "\x00\x01\x0a\x0d\x1f\x7f\x80\xff\"\\";
    const event: AntflyTracingEvent = .{
        .name = "WriteIntentOnShard",
        .txn_id = @splat(0x47),
        .shard_id = "local",
        .write_keys = &.{ "parent", binary_key },
        .predicate_keys = &.{binary_key},
        .reason = binary_key,
    };
    trace_writer.traceWriter().traceEvent(&event);
    const output = out.written();
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, output, "\n"));
    try std.testing.expect(std.mem.indexOf(u8, output, "\\u0000\\u0001\\u000a\\u000d\\u001f\\u007f\\u0080\\u00ff\\\"\\\\") != null);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, output, .{});
    defer parsed.deinit();
    const state = parsed.value.object.get("event").?.object.get("state").?.object;
    try std.testing.expectEqualStrings("parent", state.get("writeKeys").?.array.items[0].string);
    try std.testing.expectEqualStrings(state.get("writeKeys").?.array.items[1].string, state.get("predicateKeys").?.array.items[0].string);
}

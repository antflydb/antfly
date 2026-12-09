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

//! Artifact references are authoritative: never guess shard or external-data names.
const std = @import("std");
const wire = @import("protobuf").wire;
const receipt = @import("managed_receipt.zig");

pub const Paths = struct {
    allocator: std.mem.Allocator,
    items: std.StringHashMapUnmanaged(void) = .empty,

    pub fn deinit(self: *Paths) void {
        var keys = self.items.keyIterator();
        while (keys.next()) |key| self.allocator.free(key.*);
        self.items.deinit(self.allocator);
    }

    fn add(self: *Paths, parent: []const u8, relative: []const u8) !void {
        if (!receipt.artifactPathIsSafe(relative)) return error.InvalidModelArtifactPath;
        const directory = std.fs.path.dirname(parent);
        const path = if (directory) |dir|
            try std.fmt.allocPrint(self.allocator, "{s}/{s}", .{ dir, relative })
        else
            try self.allocator.dupe(u8, relative);
        errdefer self.allocator.free(path);
        if (self.items.count() >= receipt.max_artifact_count) return error.TooManyArtifactDependencies;
        const entry = try self.items.getOrPut(self.allocator, path);
        if (entry.found_existing) self.allocator.free(path);
    }
};

/// Compatibility callers read an already-local descriptor without request controls.
pub fn safetensors(allocator: std.mem.Allocator, filename: []const u8, bytes: []const u8) !Paths {
    return safetensorsWithControl(allocator, filename, bytes, {});
}

fn Input(comptime Control: type) type {
    return struct {
        reader: std.Io.Reader,
        remaining: []const u8,
        control: Control,
        failure: ?anyerror = null,

        fn stream(r: *std.Io.Reader, _: *std.Io.Writer, _: std.Io.Limit) std.Io.Reader.StreamError!usize {
            const self: *@This() = @alignCast(@fieldParentPtr("reader", r));
            self.control.check() catch |err| {
                self.failure = err;
                return error.ReadFailed;
            };
            if (self.remaining.len == 0) return error.EndOfStream;
            const retained = r.end - r.seek;
            @memmove(r.buffer[0..retained], r.buffer[r.seek..r.end]);
            const count = @min(r.buffer.len - retained, self.remaining.len);
            @memcpy(r.buffer[retained..][0..count], self.remaining[0..count]);
            self.remaining = self.remaining[count..];
            r.seek = 0;
            r.end = retained + count;
            return 0;
        }
    };
}

pub fn safetensorsWithControl(allocator: std.mem.Allocator, filename: []const u8, bytes: []const u8, control: anytype) !Paths {
    var paths: Paths = .{ .allocator = allocator };
    errdefer paths.deinit();
    if (@TypeOf(control) != void) try control.check();
    const parsed = if (@TypeOf(control) != void and bytes.len > 16 * 1024) parsed: {
        var buffer: [16 * 1024]u8 = undefined;
        const Source = Input(@TypeOf(control));
        var source: Source = .{ .control = control, .remaining = bytes, .reader = .{ .buffer = &buffer, .seek = 0, .end = 0, .vtable = &.{ .stream = Source.stream } } };
        var tokens = std.json.Reader.init(allocator, &source.reader);
        defer tokens.deinit();
        break :parsed std.json.parseFromTokenSource(std.json.Value, allocator, &tokens, .{ .max_value_len = bytes.len }) catch |err| return source.failure orelse err;
    } else try std.json.parseFromSlice(std.json.Value, allocator, bytes, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidSafetensorsIndex;
    const weights = parsed.value.object.get("weight_map") orelse return error.InvalidSafetensorsIndex;
    if (weights != .object or weights.object.count() == 0) return error.InvalidSafetensorsIndex;
    for (weights.object.values(), 0..) |value, index| {
        if (@TypeOf(control) != void and index % 64 == 0) try control.check();
        if (value != .string or !std.mem.endsWith(u8, value.string, ".safetensors")) return error.InvalidSafetensorsIndex;
        try paths.add(filename, value.string);
    }
    if (@TypeOf(control) != void) try control.check();
    return paths;
}

// Traverse only schema-defined protobuf messages, skipping raw tensor payloads.
// Includes Constant attributes, subgraphs, sparse tensors and local functions.
// Field numbers follow onnx/onnx.proto, not heuristics over arbitrary bytes.
const Message = enum { model, graph, node, attribute, tensor, sparse, training, function };

fn childMessage(kind: Message, field: u32) ?Message {
    return switch (kind) {
        .model => switch (field) {
            7 => .graph,
            20 => .training,
            25 => .function,
            else => null,
        },
        .graph => switch (field) {
            1 => .node,
            5 => .tensor,
            15 => .sparse,
            else => null,
        },
        .node => if (field == 5) .attribute else null,
        .attribute => switch (field) {
            5, 10 => .tensor,
            6, 11 => .graph,
            22, 23 => .sparse,
            else => null,
        },
        .sparse => switch (field) {
            1, 2 => .tensor,
            else => null,
        },
        .training => switch (field) {
            1, 2 => .graph,
            else => null,
        },
        .function => switch (field) {
            7 => .node,
            11 => .attribute,
            else => null,
        },
        .tensor => null,
    };
}

// Check subtraction before slicing; corrupt lengths must not overflow usize.
fn readBytes(bytes: []const u8, pos: *usize) ![]const u8 {
    const size = std.math.cast(usize, try wire.readVarint(bytes, pos)) orelse return error.InvalidOnnxModel;
    if (size > bytes.len - pos.*) return error.InvalidOnnxModel;
    const result = bytes[pos.*..][0..size];
    pos.* += size;
    return result;
}

// Nested protobuf payloads are slices of the same descriptor and visited in
// wire order. Track distance without incrementing shared state on every tag.
inline fn checkWirePosition(bytes: []const u8, pos: usize, control: anytype, next_check: *usize) !void {
    if (@TypeOf(control) != void) {
        const position = @intFromPtr(bytes.ptr + pos);
        if (position >= next_check.*) {
            try control.check();
            next_check.* = position +| (8 * 1024);
        }
    }
}

fn externalLocation(bytes: []const u8, control: anytype, next_check: *usize) !?[]const u8 {
    var pos: usize = 0;
    var key: []const u8 = "";
    var value: []const u8 = "";
    while (pos < bytes.len) {
        try checkWirePosition(bytes, pos, control, next_check);
        const tag = try wire.readTag(bytes, &pos);
        if (tag.wire_type == .length_delimited) {
            const text = try readBytes(bytes, &pos);
            if (tag.field == 1) key = text;
            if (tag.field == 2) value = text;
        } else try wire.skipField(bytes, &pos, tag.wire_type);
    }
    return if (std.mem.eql(u8, key, "location")) value else null;
}

fn visit(paths: *Paths, filename: []const u8, bytes: []const u8, kind: Message, depth: usize, control: anytype, next_check: *usize) anyerror!void {
    if (depth > 64) return error.OnnxGraphNestingTooDeep;
    var pos: usize = 0;
    while (pos < bytes.len) {
        try checkWirePosition(bytes, pos, control, next_check);
        const tag = try wire.readTag(bytes, &pos);
        if (tag.field == 0) return error.InvalidOnnxModel;
        if (tag.wire_type != .length_delimited) {
            try wire.skipField(bytes, &pos, tag.wire_type);
            continue;
        }
        const payload = try readBytes(bytes, &pos);
        if (kind == .tensor and tag.field == 13) {
            if (try externalLocation(payload, control, next_check)) |location| try paths.add(filename, location);
        } else if (childMessage(kind, tag.field)) |child| {
            try visit(paths, filename, payload, child, depth + 1, control, next_check);
        }
    }
}

pub fn onnx(allocator: std.mem.Allocator, filename: []const u8, bytes: []const u8) !Paths {
    return onnxWithControl(allocator, filename, bytes, {});
}

pub fn onnxWithControl(allocator: std.mem.Allocator, filename: []const u8, bytes: []const u8, control: anytype) !Paths {
    var paths: Paths = .{ .allocator = allocator };
    errdefer paths.deinit();
    var next_check: usize = 0;
    try visit(&paths, filename, bytes, .model, 0, control, &next_check);
    if (@TypeOf(control) != void) try control.check();
    return paths;
}

test "safetensors index selects arbitrary shard names and deduplicates references" {
    var paths = try safetensors(std.testing.allocator, "weights/model.safetensors.index.json",
        \\{"weight_map":{"a":"custom.safetensors","b":"custom.safetensors","c":"parts/other.safetensors"}}
    );
    defer paths.deinit();
    try std.testing.expectEqual(@as(u32, 2), paths.items.count());
    try std.testing.expect(paths.items.contains("weights/custom.safetensors"));
    try std.testing.expect(paths.items.contains("weights/parts/other.safetensors"));
    try std.testing.expectError(error.InvalidModelArtifactPath, safetensors(std.testing.allocator, "model.safetensors.index.json",
        \\{"weight_map":{"a":"../escape.safetensors"}}
    ));
}

test "ONNX dependencies include external Constant attributes as well as initializers" {
    const allocator = std.testing.allocator;
    var entry: wire.Buf = .empty;
    defer entry.deinit(allocator);
    try wire.writeString(allocator, &entry, 1, "location");
    try wire.writeString(allocator, &entry, 2, "Constant_7_attr__value");
    var tensor: wire.Buf = .empty;
    defer tensor.deinit(allocator);
    try wire.writeString(allocator, &tensor, 13, entry.items);
    var attribute: wire.Buf = .empty;
    defer attribute.deinit(allocator);
    try wire.writeString(allocator, &attribute, 5, tensor.items);
    var node: wire.Buf = .empty;
    defer node.deinit(allocator);
    try wire.writeString(allocator, &node, 5, attribute.items);
    var graph: wire.Buf = .empty;
    defer graph.deinit(allocator);
    try wire.writeString(allocator, &graph, 1, node.items);
    try wire.writeString(allocator, &graph, 5, tensor.items);
    var model: wire.Buf = .empty;
    defer model.deinit(allocator);
    try wire.writeString(allocator, &model, 7, graph.items);
    var paths = try onnx(allocator, "onnx/model.onnx", model.items);
    defer paths.deinit();
    try std.testing.expectEqual(@as(u32, 1), paths.items.count());
    try std.testing.expect(paths.items.contains("onnx/Constant_7_attr__value"));
}

test "artifact references reject traversal and malformed protobuf lengths" {
    const allocator = std.testing.allocator;
    for ([_][]const u8{ "../weights.bin", "/weights.bin", "C:/weights.bin", "https://example.com/weights.bin", "sub/../weights.bin" }) |path| {
        var paths: Paths = .{ .allocator = allocator };
        defer paths.deinit();
        try std.testing.expectError(error.InvalidModelArtifactPath, paths.add("onnx/model.onnx", path));
    }
    try std.testing.expectError(error.InvalidOnnxModel, onnx(allocator, "model.onnx", &.{ 0x3a, 0xff, 0xff, 0xff, 0xff, 0x7f }));
}

test "controlled artifact dependency reads preserve long tokens and unwind canceled parses" {
    const Fixture = struct {
        remaining: usize,
        pub fn check(self: *@This()) !void {
            if (self.remaining == 0) return error.Canceled;
            self.remaining -= 1;
        }
    };
    const a = std.testing.allocator;
    var json: std.Io.Writer.Allocating = .init(a);
    defer json.deinit();
    try json.writer.writeAll("{\"weight_map\":{\"");
    try json.writer.splatByteAll('k', 48 * 1024);
    try json.writer.writeAll("\":\"data.safetensors\"}}");
    var control: Fixture = .{ .remaining = 100 };
    var paths = try safetensorsWithControl(a, "sub/model.index.json", json.written(), &control);
    defer paths.deinit();
    try std.testing.expect(paths.items.contains("sub/data.safetensors"));
    control.remaining = 2;
    try std.testing.expectError(error.Canceled, safetensorsWithControl(a, "index.json", json.written(), &control));

    const graph: [8192][4]u8 = @splat(.{ 0x3a, 2, 0x0a, 0 });
    control.remaining = 2;
    try std.testing.expectError(error.Canceled, onnxWithControl(a, "model.onnx", std.mem.asBytes(&graph), &control));
}

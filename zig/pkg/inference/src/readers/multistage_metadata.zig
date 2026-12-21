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
const PublishedArtifacts = @import("../registry/published_artifacts.zig").PublishedArtifacts;
const c_file = @import("../util/c_file.zig");

const max_metadata_bytes = 256 * 1024;
const max_stage_count = 4;
const max_asset_path_bytes = 1024;
const max_metadata_string_bytes = 128;

pub const StageMetadata = struct {
    model_file: ?[]const u8 = null,
    stage_type: ?[]const u8 = null,
    encoder_file: ?[]const u8 = null,
    decoder_file: ?[]const u8 = null,
    post_processor: ?[]const u8 = null,
    char_dict_file: ?[]const u8 = null,
    bgr: bool = false,
    threshold: f32 = 0.3,
    box_threshold: f32 = 0.5,
    unclip_ratio: f64 = 1.5,
    use_space_char: ?bool = null,
    processor_dir: ?[]const u8 = null,
};

pub const MultiStageMetadata = struct {
    allocator: std.mem.Allocator,
    model_type: ?[]const u8 = null,
    pipeline_type: ?[]const u8 = null,
    stages: std.StringHashMapUnmanaged(StageMetadata) = .{},

    pub fn deinit(self: *MultiStageMetadata) void {
        if (self.model_type) |value| self.allocator.free(value);
        if (self.pipeline_type) |value| self.allocator.free(value);

        var it = self.stages.iterator();
        while (it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            deinitStage(self.allocator, entry.value_ptr);
        }
        self.stages.deinit(self.allocator);
    }
};

pub fn isMultiStageModelDir(allocator: std.mem.Allocator, model_dir: []const u8) !bool {
    var metadata = loadFromDir(allocator, model_dir) catch |err| switch (err) {
        error.FileNotFound, error.NotDir => return false,
        else => return err,
    };
    defer metadata.deinit();
    return isMultiStage(&metadata);
}

pub fn loadFromDir(allocator: std.mem.Allocator, model_dir: []const u8) !MultiStageMetadata {
    var artifacts = try PublishedArtifacts.init(allocator, std.Options.debug_io, model_dir, null);
    defer artifacts.deinit();
    return loadMetadata(allocator, &artifacts);
}

/// Inventory checks only resolve published members. The loader verifies their
/// contents and initializes the graphs when a reader is acquired.
pub fn probeModelDir(allocator: std.mem.Allocator, model_dir: []const u8) !bool {
    var artifacts = try PublishedArtifacts.init(allocator, std.Options.debug_io, model_dir, null);
    defer artifacts.deinit();
    var metadata = loadMetadata(allocator, &artifacts) catch |err| switch (err) {
        error.FileNotFound, error.NotDir => return false,
        else => return err,
    };
    defer metadata.deinit();
    if (!isMultiStage(&metadata)) return false;
    const detector = metadata.stages.get("detection") orelse return error.InvalidMetadata;
    const processor = detector.post_processor orelse return error.InvalidMetadata;
    if (!std.mem.eql(u8, processor, "db") and !std.mem.eql(u8, processor, "heatmap")) return error.InvalidMetadata;
    try requireMember(&artifacts, detector.model_file);
    for ([_][]const u8{ "layout", "order" }) |name| {
        if (metadata.stages.get(name)) |stage| try requireMember(&artifacts, stage.model_file);
    }
    if (metadata.stages.get("recognition")) |rec| {
        const kind = rec.stage_type orelse return error.InvalidMetadata;
        if (std.mem.eql(u8, kind, "ctc")) {
            try requireMember(&artifacts, rec.model_file);
            try requireMember(&artifacts, rec.char_dict_file);
        } else if (std.mem.eql(u8, kind, "vision2seq")) {
            try requireMember(&artifacts, rec.encoder_file);
            try requireMember(&artifacts, rec.decoder_file);
            try requireMember(&artifacts, "tokenizer.json");
        } else return error.InvalidMetadata;
    }
    return true;
}

fn requireMember(artifacts: *const PublishedArtifacts, relative: ?[]const u8) !void {
    const path = try artifacts.resolve(relative orelse return error.InvalidMetadata) orelse return error.InvalidMetadata;
    artifacts.allocator.free(path);
}

fn loadMetadata(allocator: std.mem.Allocator, artifacts: *const PublishedArtifacts) !MultiStageMetadata {
    const bytes = try artifacts.read("antfly_metadata.json", max_metadata_bytes);
    defer allocator.free(bytes);

    const parsed = std.json.parseFromSlice(std.json.Value, allocator, bytes, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidMetadata,
    };
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidMetadata;

    var metadata = MultiStageMetadata{ .allocator = allocator };
    errdefer metadata.deinit();

    const obj = parsed.value.object;
    if (obj.get("model_type")) |value| {
        if (value != .string or !validMetadataString(value.string))
            return error.InvalidMetadata;
        metadata.model_type = try allocator.dupe(u8, value.string);
    }
    if (obj.get("pipeline_type")) |value| {
        if (value != .string or !validMetadataString(value.string))
            return error.InvalidMetadata;
        metadata.pipeline_type = try allocator.dupe(u8, value.string);
    }
    if (obj.get("stages")) |value| {
        if (value != .object) return error.InvalidMetadata;
        if (value.object.count() > max_stage_count) return error.InvalidMetadata;

        var it = value.object.iterator();
        while (it.next()) |entry| {
            if (!supportedStageName(entry.key_ptr.*) or entry.value_ptr.* != .object)
                return error.InvalidMetadata;
            var stage = try parseStage(allocator, entry.value_ptr.object);
            errdefer deinitStage(allocator, &stage);
            const owned_name = try allocator.dupe(u8, entry.key_ptr.*);
            errdefer allocator.free(owned_name);
            try metadata.stages.putNoClobber(allocator, owned_name, stage);
        }
    }

    if (isMultiStage(&metadata)) if (obj.get("reader_tasks")) |tasks| {
        try validateTasks(&metadata, tasks);
    };
    return metadata;
}

// Older packages infer these tasks from their stages. An explicit list
// describes the same executable pipeline and cannot add a missing stage.
fn validateTasks(metadata: *const MultiStageMetadata, tasks: std.json.Value) !void {
    if (tasks != .array or tasks.array.items.len == 0 or tasks.array.items.len > 2) return error.InvalidMetadata;
    var detect = false;
    var read = false;
    for (tasks.array.items) |item| {
        if (item != .string) return error.InvalidMetadata;
        if (std.mem.eql(u8, item.string, "detect") and !detect) {
            detect = true;
        } else if (std.mem.eql(u8, item.string, "read") and !read) {
            read = true;
        } else return error.InvalidMetadata;
    }
    if (!detect or !metadata.stages.contains("detection") or read != (metadata.stages.contains("recognition") or metadata.stages.contains("layout"))) return error.InvalidMetadata;
}

pub fn isMultiStage(metadata: *const MultiStageMetadata) bool {
    return metadata.pipeline_type != null and std.mem.eql(u8, metadata.pipeline_type.?, "multistage_ocr");
}

fn parseStage(allocator: std.mem.Allocator, obj: std.json.ObjectMap) !StageMetadata {
    var stage = StageMetadata{};
    errdefer deinitStage(allocator, &stage);

    stage.model_file = try parseAssetPath(allocator, obj, "model_file");
    stage.encoder_file = try parseAssetPath(allocator, obj, "encoder_file");
    stage.decoder_file = try parseAssetPath(allocator, obj, "decoder_file");
    stage.char_dict_file = try parseAssetPath(allocator, obj, "char_dict_file");
    stage.processor_dir = try parseAssetPath(allocator, obj, "processor_dir");
    stage.stage_type = try parseMetadataString(allocator, obj, "type");
    stage.post_processor = try parseMetadataString(allocator, obj, "post_processor");
    inline for (.{ "threshold", "box_threshold", "unclip_ratio" }) |key| {
        if (obj.get(key)) |value| {
            const number: f64 = switch (value) {
                .float => value.float,
                .integer => @floatFromInt(value.integer),
                else => return error.InvalidMetadata,
            };
            if (!(number >= 0 and number <= (if (comptime std.mem.eql(u8, key, "unclip_ratio")) @as(f64, 10) else 1))) return error.InvalidMetadata;
            @field(stage, key) = @floatCast(number);
        }
    }
    if (obj.get("bgr")) |value| {
        if (value != .bool) return error.InvalidMetadata;
        stage.bgr = value.bool;
    }
    if (obj.get("use_space_char")) |value| {
        if (value != .bool) return error.InvalidMetadata;
        stage.use_space_char = value.bool;
    }

    return stage;
}

fn parseAssetPath(
    allocator: std.mem.Allocator,
    obj: std.json.ObjectMap,
    field: []const u8,
) !?[]const u8 {
    const value = obj.get(field) orelse return null;
    if (value != .string or !isSafeRelativeAssetPath(value.string))
        return error.InvalidMetadata;
    return try allocator.dupe(u8, value.string);
}

fn parseMetadataString(
    allocator: std.mem.Allocator,
    obj: std.json.ObjectMap,
    field: []const u8,
) !?[]const u8 {
    const value = obj.get(field) orelse return null;
    if (value != .string or !validMetadataString(value.string))
        return error.InvalidMetadata;
    return try allocator.dupe(u8, value.string);
}

fn validMetadataString(value: []const u8) bool {
    return value.len > 0 and
        value.len <= max_metadata_string_bytes and
        std.mem.indexOfScalar(u8, value, 0) == null;
}

fn supportedStageName(name: []const u8) bool {
    return std.mem.eql(u8, name, "detection") or
        std.mem.eql(u8, name, "recognition") or
        std.mem.eql(u8, name, "layout") or
        std.mem.eql(u8, name, "order");
}

/// Metadata paths are a serialized, untrusted model contract. Require one
/// canonical relative spelling so later containment checks cannot be bypassed
/// with aliases such as `a/../b`, empty components, or platform separators.
pub fn isSafeRelativeAssetPath(path: []const u8) bool {
    if (path.len == 0 or
        path.len > max_asset_path_bytes or
        std.fs.path.isAbsolute(path) or
        std.mem.indexOfScalar(u8, path, 0) != null or
        std.mem.indexOfScalar(u8, path, '\\') != null)
    {
        return false;
    }
    var components = std.mem.splitScalar(u8, path, '/');
    while (components.next()) |component| {
        if (component.len == 0 or
            std.mem.eql(u8, component, ".") or
            std.mem.eql(u8, component, ".."))
        {
            return false;
        }
    }
    return true;
}

fn deinitStage(allocator: std.mem.Allocator, stage: *StageMetadata) void {
    if (stage.model_file) |value| allocator.free(value);
    if (stage.stage_type) |value| allocator.free(value);
    if (stage.encoder_file) |value| allocator.free(value);
    if (stage.decoder_file) |value| allocator.free(value);
    if (stage.post_processor) |value| allocator.free(value);
    if (stage.char_dict_file) |value| allocator.free(value);
    if (stage.processor_dir) |value| allocator.free(value);
}

test "rejects unsafe multistage asset paths" {
    try std.testing.expect(isSafeRelativeAssetPath("onnx/detector.onnx"));
    try std.testing.expect(!isSafeRelativeAssetPath("../detector.onnx"));
    try std.testing.expect(!isSafeRelativeAssetPath("onnx/../detector.onnx"));
    try std.testing.expect(!isSafeRelativeAssetPath("/tmp/detector.onnx"));
    try std.testing.expect(!isSafeRelativeAssetPath("onnx//detector.onnx"));
    try std.testing.expect(!isSafeRelativeAssetPath("onnx\\detector.onnx"));

    const allocator = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{
        .sub_path = "antfly_metadata.json",
        .data =
        \\{
        \\  "pipeline_type": "multistage_ocr",
        \\  "stages": {
        \\    "detection": {"model_file": "../../outside.onnx"}
        \\  }
        \\}
        ,
    });
    const path = try std.fs.path.join(
        allocator,
        &.{ ".zig-cache", "tmp", dir.sub_path[0..] },
    );
    defer allocator.free(path);
    try std.testing.expectError(error.InvalidMetadata, loadFromDir(allocator, path));
}

test "bounds multistage metadata before parsing" {
    const allocator = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const oversized = try allocator.alloc(u8, max_metadata_bytes + 1);
    defer allocator.free(oversized);
    @memset(oversized, ' ');
    try dir.dir.writeFile(std.testing.io, .{
        .sub_path = "antfly_metadata.json",
        .data = oversized,
    });
    const path = try std.fs.path.join(
        allocator,
        &.{ ".zig-cache", "tmp", dir.sub_path[0..] },
    );
    defer allocator.free(path);
    try std.testing.expectError(error.FileTooLarge, loadFromDir(allocator, path));
}

test "parses multistage reader metadata" {
    const allocator = std.testing.allocator;

    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();

    try dir.dir.writeFile(std.testing.io, .{
        .sub_path = "antfly_metadata.json",
        .data =
        \\{
        \\  "model_type": "paddleocr",
        \\  "pipeline_type": "multistage_ocr",
        \\  "stages": {
        \\    "detection": {
        \\      "model_file": "det.onnx",
        \\      "post_processor": "db"
        \\    },
        \\    "recognition": {
        \\      "type": "ctc",
        \\      "model_file": "rec.onnx",
        \\      "char_dict_file": "dict.txt"
        \\    }
        \\  }
        \\}
        ,
    });

    const path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", dir.sub_path[0..] });
    defer allocator.free(path);

    var metadata = try loadFromDir(allocator, path);
    defer metadata.deinit();

    try std.testing.expect(isMultiStage(&metadata));
    try std.testing.expectEqualStrings("paddleocr", metadata.model_type.?);
    try std.testing.expectEqualStrings("multistage_ocr", metadata.pipeline_type.?);
    try std.testing.expect(metadata.stages.contains("detection"));
    try std.testing.expect(metadata.stages.contains("recognition"));
    try std.testing.expectEqualStrings("db", metadata.stages.get("detection").?.post_processor.?);
    try std.testing.expectEqualStrings("ctc", metadata.stages.get("recognition").?.stage_type.?);
}

test "parses vision2seq recognition stage metadata" {
    const allocator = std.testing.allocator;

    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();

    try dir.dir.writeFile(std.testing.io, .{
        .sub_path = "antfly_metadata.json",
        .data =
        \\{
        \\  "model_type": "surya",
        \\  "pipeline_type": "multistage_ocr",
        \\  "stages": {
        \\    "detection": {
        \\      "model_file": "det.onnx",
        \\      "post_processor": "heatmap"
        \\    },
        \\    "recognition": {
        \\      "type": "vision2seq",
        \\      "encoder_file": "rec_encoder.onnx",
        \\      "decoder_file": "rec_decoder.onnx"
        \\    },
        \\    "layout": {
        \\      "model_file": "layout.onnx"
        \\    },
        \\    "order": {
        \\      "model_file": "order.onnx"
        \\    }
        \\  }
        \\}
        ,
    });

    const path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", dir.sub_path[0..] });
    defer allocator.free(path);

    var metadata = try loadFromDir(allocator, path);
    defer metadata.deinit();

    const recognition = metadata.stages.get("recognition").?;
    try std.testing.expectEqualStrings("surya", metadata.model_type.?);
    try std.testing.expectEqualStrings("vision2seq", recognition.stage_type.?);
    try std.testing.expectEqualStrings("rec_encoder.onnx", recognition.encoder_file.?);
    try std.testing.expectEqualStrings("rec_decoder.onnx", recognition.decoder_file.?);
    try std.testing.expectEqualStrings("layout.onnx", metadata.stages.get("layout").?.model_file.?);
    try std.testing.expectEqualStrings("order.onnx", metadata.stages.get("order").?.model_file.?);
}

test "reader task detection checks executable stages and legacy inference" {
    const a = std.testing.allocator;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const path = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", dir.sub_path[0..] });
    defer a.free(path);
    for ([_][]const u8{ "", "\"reader_tasks\":[\"detect\"],", "\"reader_tasks\":[\"detect\",\"read\"],", "\"reader_tasks\":[\"detect\",\"detect\"],", "\"reader_tasks\":[\"layout\"]," }, 0..) |field, index| {
        const raw = try std.mem.concat(a, u8, &.{
            "{", field,
            \\ "pipeline_type":"multistage_ocr","stages":{"detection":{"model_file":"det.onnx","post_processor":"db"}}}
        });
        defer a.free(raw);
        try dir.dir.writeFile(std.testing.io, .{ .sub_path = "antfly_metadata.json", .data = raw });
        if (index < 2) {
            var meta = try loadFromDir(a, path);
            defer meta.deinit();
        } else try std.testing.expectError(error.InvalidMetadata, loadFromDir(a, path));
    }
}

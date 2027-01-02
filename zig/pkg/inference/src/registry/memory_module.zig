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

//! A checkpoint describes its input and output spaces. The caller selects
//! the actual installed models. No tensor path comes from the request.
const std = @import("std");

pub const manifest = "{\"type\":\"memory_module\"}\n";
pub const ReaderTuning = enum {
    projection,
    full,

    pub fn path(self: ReaderTuning) []const u8 {
        return switch (self) {
            .projection => "module/reader.projection",
            .full => "module/reader.safetensors",
        };
    }
};

pub const Config = struct {
    memory_module_version: u32,
    architecture: enum { memorilla, memorilla_copy, memorilla_hybrid, gemmarilla },
    embedder: []const u8,
    generator: []const u8,
    task: ?[]const u8 = null,
    span_head: bool = false,
    reader_tuning: ?ReaderTuning = null,

    pub fn checkPair(self: Config, embedder: []const u8, generator: []const u8) !void {
        if (!std.mem.eql(u8, self.embedder, embedder) or !std.mem.eql(u8, self.generator, generator))
            return error.IncompatibleMemoryModule;
    }
};

/// A small, fixed layout lets the downloader select the complete checkpoint
/// before starting a transaction. Hub repository names are unrestricted.
pub fn artifact(path: []const u8) bool {
    if (std.mem.eql(u8, path, "config.json")) return true;
    for (std.enums.values(ReaderTuning)) |tuning| if (std.mem.eql(u8, path, tuning.path())) return true;
    const sep = std.mem.indexOfScalar(u8, path, '/') orelse return false;
    const dir = path[0..sep];
    if (!std.mem.eql(u8, dir, "module") and !std.mem.eql(u8, dir, "released") and !std.mem.eql(u8, dir, "span")) return false;
    const file = path[sep + 1 ..];
    for ([_][]const u8{
        "config.json",       "manifest.json",      "prompts.json",          "span.json",                "candidate.json",        "protocol.json",
        "model.safetensors", "memory.safetensors", "copy-head.safetensors", "encoder-lora.safetensors", "span-head.safetensors", "span-gate-routes.safetensors",
    }) |allowed| if (std.mem.eql(u8, file, allowed)) return true;
    return false;
}

fn require(dir: std.Io.Dir, io: std.Io, name: []const u8) !void {
    const stat = dir.statFile(io, name, .{ .follow_symlinks = false }) catch return error.InvalidMemoryModule;
    if (stat.kind != .file or stat.size == 0) return error.InvalidMemoryModule;
}

/// The caller owns the arena. Preflight the layout before publication and
/// again under the serving lease. Tensor validation stays in each loader.
pub fn load(a: std.mem.Allocator, io: std.Io, root: []const u8) !Config {
    var dir = try std.Io.Dir.cwd().openDir(io, root, .{});
    defer dir.close(io);
    const bytes = try dir.readFileAlloc(io, "config.json", a, .limited(64 * 1024));
    const config = std.json.parseFromSliceLeaky(Config, a, bytes, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidMemoryModule,
    };
    if (config.memory_module_version != 1 or config.embedder.len == 0 or config.generator.len == 0)
        return error.InvalidMemoryModule;
    if (config.architecture == .gemmarilla) {
        if (config.task == null or config.task.?.len == 0) return error.InvalidMemoryModule;
        try require(dir, io, "module/model.safetensors");
        try require(dir, io, "module/prompts.json");
        if (config.reader_tuning) |tuning| try require(dir, io, tuning.path());
        if (config.span_head) {
            try require(dir, io, "span/span.json");
            try require(dir, io, "span/span-head.safetensors");
        }
    } else {
        if (config.task != null or config.span_head or config.reader_tuning != null) return error.InvalidMemoryModule;
        try require(dir, io, "module/manifest.json");
        if (config.architecture == .memorilla_hybrid) {
            try require(dir, io, "released/manifest.json");
            try require(dir, io, "released/config.json");
            try require(dir, io, "released/memory.safetensors");
            try require(dir, io, "module/encoder-lora.safetensors");
        }
        if (config.architecture != .memorilla) {
            try require(dir, io, "module/candidate.json");
            try require(dir, io, "module/protocol.json");
        }
        const span = if (dir.access(io, "module/span-head.safetensors", .{})) |_| true else |_| false;
        if (config.architecture == .memorilla_hybrid and span) {
            try require(dir, io, "module/span-head.safetensors");
        } else {
            try require(dir, io, "module/config.json");
            try require(dir, io, "module/memory.safetensors");
            if (config.architecture != .memorilla) try require(dir, io, "module/copy-head.safetensors");
        }
    }
    return config;
}

test "memory module checkpoint metadata accepts a custom pair and refuses incomplete publication" {
    const io = std.testing.io;
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try temp.dir.realPathFileAlloc(io, ".", a);
    try temp.dir.writeFile(io, .{ .sub_path = "config.json", .data =
        \\{"memory_module_version":1,"architecture":"memorilla","embedder":"lab/e","generator":"lab/g"}
    });
    try std.testing.expectError(error.InvalidMemoryModule, load(a, io, root));
    try temp.dir.createDirPath(io, "module");
    for ([_][]const u8{ "module/config.json", "module/manifest.json", "module/memory.safetensors" }) |file| {
        try std.testing.expect(artifact(file));
        try temp.dir.writeFile(io, .{ .sub_path = file, .data = "fixture" });
    }
    const config = try load(a, io, root);
    try config.checkPair("lab/e", "lab/g");
    try std.testing.expectError(error.IncompatibleMemoryModule, config.checkPair("lab/e2", "lab/g"));
    try std.testing.expectError(error.IncompatibleMemoryModule, config.checkPair("lab/e", "lab/g2"));
    try std.testing.expect(!artifact("module/../config.json"));
    try std.testing.expect(!artifact("other/model.safetensors"));
}

test "Gemmarilla installed reader tuning selects a fixed artifact and requires the base" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    try tmp.dir.createDirPath(io, "module");
    try tmp.dir.writeFile(io, .{ .sub_path = "module/prompts.json", .data = "fixture" });
    const base =
        \\{"memory_module_version":1,"architecture":"gemmarilla","embedder":"e","generator":"g","task":"qa"
    ;
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = base ++ "}" });
    try std.testing.expectError(error.InvalidMemoryModule, load(a, io, root));
    try tmp.dir.writeFile(io, .{ .sub_path = "module/model.safetensors", .data = "base" });
    try std.testing.expect((try load(a, io, root)).reader_tuning == null);
    inline for (std.enums.values(ReaderTuning)) |tuning| {
        try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = base ++ ",\"reader_tuning\":\"" ++ @tagName(tuning) ++ "\"}" });
        try std.testing.expect(artifact(tuning.path()));
        try std.testing.expectError(error.InvalidMemoryModule, load(a, io, root));
        try tmp.dir.writeFile(io, .{ .sub_path = tuning.path(), .data = "trained" });
        try std.testing.expectEqual(tuning, (try load(a, io, root)).reader_tuning.?);
    }
    try std.testing.expect(!artifact("span/reader.safetensors"));
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = base ++ ",\"reader_tuning\":\"../other\"}" });
    try std.testing.expectError(error.InvalidMemoryModule, load(a, io, root));
}

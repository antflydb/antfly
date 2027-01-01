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
const publication = @import("checkpoint_publication.zig");
const Dir = std.Io.Dir;

pub const EvalSelectionState = struct {
    best_step: u64 = 0,
    best_loss: ?f64 = null,
    best_epoch: u64 = 0,
    bad_epochs: u32 = 0,
    eval_count: u64 = 0,

    pub fn observe(self: *EvalSelectionState, epoch: u64, loss: f64, threshold: f64) !bool {
        return self.observeStep(epoch, loss, threshold, epoch, null);
    }

    // Warm-up evaluations remain visible but cannot win or consume patience.
    // Resume replays this same decision from the logged optimizer counter.
    pub fn observeStep(self: *EvalSelectionState, epoch: u64, loss: f64, threshold: f64, step: u64, start: ?u64) !bool {
        if (!std.math.isFinite(loss) or !std.math.isFinite(threshold) or threshold < 0.0) return error.NonFiniteEvalLoss;
        self.eval_count += 1;
        if (start != null and step <= start.?) return false;
        const previous_best = self.best_loss;
        const is_best = previous_best == null or loss < previous_best.?;
        const early_stopping_improved = previous_best == null or loss < previous_best.? - threshold;
        if (is_best) {
            self.best_loss = loss;
            self.best_epoch = epoch;
            self.best_step = step;
        }
        if (early_stopping_improved) {
            self.bad_epochs = 0;
        } else {
            self.bad_epochs = std.math.add(u32, self.bad_epochs, 1) catch std.math.maxInt(u32);
        }
        return is_best;
    }

    pub fn shouldStop(self: EvalSelectionState, patience: u32) bool {
        return patience > 0 and self.bad_epochs >= patience;
    }
};

/// The run root contains mutable metrics and resumable checkpoints. Keep each
/// complete inference bundle immutable, switching a single relative link only
/// after all of its files and provenance have been written successfully.
pub const Export = struct {
    stage: publication.OwnedStagingDir,
    pub const link = "qat-export";

    pub fn init(a: std.mem.Allocator, io: std.Io, root: []const u8) !Export {
        const path = try std.fs.path.join(a, &.{ root, link });
        defer a.free(path);
        return .{ .stage = try publication.OwnedStagingDir.create(a, io, path, "run") };
    }

    pub fn publish(self: *Export, metrics: []const u8, checkpoints: []const ?[]const u8) !void {
        const io = self.stage.io;
        const root = std.fs.path.dirname(self.stage.path) orelse ".";
        const src = try Dir.cwd().openDir(io, root, .{});
        defer src.close(io);
        const dst = try Dir.cwd().openDir(io, self.stage.path, .{});
        defer dst.close(io);
        try src.copyFile(metrics, dst, metrics, io, .{});
        for (checkpoints) |maybe_path| {
            const path = maybe_path orelse continue;
            try dst.createDirPath(io, "checkpoints");
            try src.copyFile(path, dst, path, io, .{});
        }
        if (src.statFile(io, link, .{ .follow_symlinks = false })) |entry| {
            if (entry.kind != .sym_link) return error.PathAlreadyExists;
        } else |err| if (err != error.FileNotFound) return err;
        try publication.syncDirectory(io, self.stage.path);
        try src.symLinkAtomic(io, std.fs.path.basename(self.stage.path), link, .{ .is_directory = true });
        self.stage.owned = false;
        try publication.syncDirectory(io, root);
    }
};

test "QAT GLiNER selection ignores preactivation scores and patience on resume" {
    try built_architectures.skipUnless(.gliner);
    var state: EvalSelectionState = .{};
    try std.testing.expect(!try state.observeStep(1, 0.1, 0, 80, 100));
    try std.testing.expect(!try state.observeStep(2, 0.4, 0, 100, 100));
    try std.testing.expect(state.best_loss == null and !state.shouldStop(1));
    try std.testing.expect(try state.observeStep(3, 0.3, 0, 120, 100));
    try std.testing.expect(!try state.observeStep(4, 0.5, 0, 140, 100));
    try std.testing.expect(state.shouldStop(1));
    try std.testing.expectEqual(120, state.best_step);
    try std.testing.expectEqual(4, state.eval_count);
}

test "QAT GLiNER reexport switches both artifacts together and preserves the last complete generation" {
    try built_architectures.skipUnless(.gliner);
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const a = std.testing.allocator;
    const io = std.testing.io;
    const path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    try tmp.dir.writeFile(io, .{ .sub_path = "metrics.jsonl", .data = "metrics" });
    for ([_][]const u8{ "first", "interrupted", "resumed" }, 0..) |version, i| {
        var bundle = try Export.init(a, io, path);
        defer bundle.stage.deinit();
        const dir = try Dir.cwd().openDir(io, bundle.stage.path, .{});
        defer dir.close(io);
        try dir.createDir(io, "qat", .default_dir);
        for ([_][]const u8{ "adapter_model.safetensors", "qat/projections.gguf" }) |file|
            try dir.writeFile(io, .{ .sub_path = file, .data = version });
        if (i == 1) {
            try std.testing.expectError(error.FileNotFound, bundle.publish("metrics.jsonl", &.{"checkpoints/missing"}));
        } else try bundle.publish("metrics.jsonl", &.{});
        for ([_][]const u8{ "qat-export/adapter_model.safetensors", "qat-export/qat/projections.gguf" }) |file| {
            const bytes = try tmp.dir.readFileAlloc(io, file, a, .limited(100));
            defer a.free(bytes);
            try std.testing.expectEqualStrings(if (i == 1) "first" else version, bytes);
        }
    }
}

const overlay_path = @import("qat_codec.zig").Overlay.path;

pub fn projectionDigest(io: std.Io, root: []const u8) ![71]u8 {
    var dir = try Dir.cwd().openDir(io, root, .{});
    defer dir.close(io);
    const file = try dir.openFile(io, overlay_path, .{});
    defer file.close(io);
    const stat = try file.stat(io);
    if (stat.kind != .file or stat.size == 0) return error.InvalidQatProjection;
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    var buf: [64 * 1024]u8 = undefined;
    var pos: u64 = 0;
    while (pos < stat.size) {
        const n = try file.readPositional(io, &.{&buf}, pos);
        if (n == 0) return error.InvalidQatProjection;
        hash.update(buf[0..n]);
        pos += n;
    }
    if (pos != stat.size) return error.InvalidQatProjection;
    return "sha256:".* ++ std.fmt.bytesToHex(hash.finalResult(), .lower);
}

pub fn verifyProjection(io: std.Io, root: []const u8, metadata: std.json.Value) !void {
    if (metadata == .null) return;
    if (metadata != .object) return error.InvalidTrainingManifest;
    const expected = metadata.object.get("projection_sha256") orelse return error.InvalidTrainingManifest;
    if (expected != .string) return error.InvalidTrainingManifest;
    const actual = try projectionDigest(io, root);
    if (!std.mem.eql(u8, expected.string, &actual)) return error.QatProjectionMismatch;
}

test "QAT GLiNER manifest detects changed or missing packed projections" {
    try built_architectures.skipUnless(.gliner);
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    try tmp.dir.createDir(io, "qat", .default_dir);
    try tmp.dir.writeFile(io, .{ .sub_path = overlay_path, .data = "abc" });
    const metadata = try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"projection_sha256":"sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"}
    , .{});
    try verifyProjection(io, root, metadata);
    try tmp.dir.writeFile(io, .{ .sub_path = overlay_path, .data = "abd" });
    try std.testing.expectError(error.QatProjectionMismatch, verifyProjection(io, root, metadata));
    try tmp.dir.deleteFile(io, overlay_path);
    try std.testing.expectError(error.FileNotFound, verifyProjection(io, root, metadata));
    try verifyProjection(io, root, .null);
}

pub const Format = @import("qat_codec.zig").Format;

const built_architectures = @import("../architectures/built.zig");

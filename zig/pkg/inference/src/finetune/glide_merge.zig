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

//! Native GLiDE adapter export. Map one validated shard at a time, streaming
//! changed tensors in NF4-aligned chunks. Never load the backbone onto a GPU.
const std = @import("std");
const st = @import("../models/safetensors.zig");
const glide = @import("../models/glide.zig");
const qat = @import("qat_codec.zig");
const gguf = @import("../gguf/root.zig");
const nf4 = @import("qlora_nf4.zig");
const OwnedStagingDir = @import("checkpoint_publication.zig").OwnedStagingDir;
const Allocator = std.mem.Allocator;
const Dir = std.Io.Dir;
const Value = std.json.Value;
const DType = @import("../backends/tensor.zig").DType;
const single = "model.safetensors";
const index_name = "model.safetensors.index.json";
const adapter_name = "adapter_model.safetensors";
const report_name = "report.json";

const Report = struct {
    method: enum { lora, qlora },
    qat: ?qat.GraphSchedule = null,
    updates: u64 = 0,
    qat_updates: u64 = 0,
    quantization: []const u8,
    target_weights: []const []const u8,
    rank: usize,
    alpha: f32,
    projection_dtype: enum { f16, bf16, f32 } = .f16,

    fn dtype(self: Report) DType {
        return switch (self.projection_dtype) {
            .f16 => .f16,
            .bf16 => .bf16,
            .f32 => .f32,
        };
    }
};

const Pair = struct {
    a: []align(1) const f32,
    b: []align(1) const f32,
    cols: usize,
    rows: usize,
};
const Targets = std.StringHashMapUnmanaged(Pair);

fn adapters(a: Allocator, report: Report, reader: *const st.MMapReader) !Targets {
    if (report.qat) |q| {
        try q.check(report.updates);
        if (report.method != .lora or report.qat_updates != q.count(report.updates)) return error.InvalidQatSchedule;
    }
    if (report.rank == 0 or !(report.alpha > 0) or !std.math.isFinite(report.alpha)) return error.InvalidAdapterScale;
    if (!std.mem.eql(u8, report.quantization, if (report.method == .qlora) "nf4-block64" else "none"))
        return error.UnsupportedQuantization;
    if (report.target_weights.len == 0 or reader.header.tensors.count() != 2 * report.target_weights.len)
        return error.AdapterTargetMismatch;
    var result: Targets = .empty;
    for (report.target_weights) |name| {
        if (result.contains(name)) return error.DuplicateTarget;
        const key_a = try std.mem.concat(a, u8, &.{ name, ".lora_A" });
        const key_b = try std.mem.concat(a, u8, &.{ name, ".lora_B" });
        const ma = reader.header.tensors.get(key_a) orelse return error.AdapterTargetMismatch;
        const mb = reader.header.tensors.get(key_b) orelse return error.AdapterTargetMismatch;
        if (ma.dtype != .f32 or mb.dtype != .f32 or ma.shape.len != 2 or mb.shape.len != 2 or
            ma.shape[0] != report.rank or mb.shape[1] != report.rank or ma.shape[1] <= 0 or mb.shape[0] <= 0)
            return error.InvalidAdapterShape;
        if (comptime @import("builtin").cpu.arch.endian() != .little) return error.UnsupportedEndian;
        try result.put(a, name, .{
            .a = std.mem.bytesAsSlice(f32, try reader.rawTensorBytes(key_a)),
            .b = std.mem.bytesAsSlice(f32, try reader.rawTensorBytes(key_b)),
            .cols = @intCast(ma.shape[1]),
            .rows = @intCast(mb.shape[0]),
        });
    }
    return result;
}

fn roundProjection(dtype: DType, value: f32) f32 {
    return qat.Precision.fromDtype(dtype).round(value);
}

fn reconstruct(block: []f32) void {
    var scale: f32 = 0;
    for (block) |v| scale = @max(scale, @abs(v));
    if (scale == 0) return;
    for (block) |*v| {
        const code = nf4.nearestCodeIndex(v.* / scale);
        v.* = roundProjection(.f16, nf4.NF4_CODE[code] * scale);
    }
}

const Plan = struct {
    pair: ?Pair,
    quantized: bool,
    dtype: DType,

    fn init(report: Report, pair: ?Pair, name: []const u8, meta: st.TensorMeta) !Plan {
        const quantized = report.method == .qlora and glide.isProjectionWeight(name, meta.shape.len);
        if (pair) |p| {
            if (meta.shape.len != 2 or meta.shape[0] != p.rows or meta.shape[1] != p.cols)
                return error.InvalidAdapterShape;
        }
        if (quantized or pair != null) switch (meta.dtype) {
            .bf16, .f16, .f32 => {},
            else => return error.UnsupportedProjectionDType,
        };
        return .{ .pair = pair, .quantized = quantized, .dtype = if (pair != null) report.dtype() else if (quantized) .f16 else meta.dtype };
    }

    fn changed(self: Plan) bool {
        return self.quantized or self.pair != null;
    }
};

// Projection-only GGUF sidecar. The normal merged safetensors carry
// the decoded values for dense-only serving. Never quantize those twice.
const Overlay = qat.Overlay;
const chunk_size = 16 * 1024;
const Scratch = struct {
    codes: [chunk_size / 32 * 34]u8,
    values: [chunk_size]f32,
    delta: [chunk_size]f32,
    encoded: [4 * chunk_size]u8,

    fn write(self: *Scratch, w: *std.Io.Writer, raw: []const u8, source: DType, plan: Plan, report: Report, name: []const u8, overlay: ?Overlay) !void {
        if (!plan.changed()) return w.writeAll(raw);
        const count = raw.len / source.byteSize();
        const scale = report.alpha / @as(f32, @floatFromInt(report.rank));
        var start: usize = 0;
        while (start < count) : (start += chunk_size) {
            const n = @min(count - start, chunk_size);
            const values = self.values[0..n];
            for (values, start..) |*v, i| {
                v.* = switch (source) {
                    .f32 => @bitCast(std.mem.readInt(u32, raw[4 * i ..][0..4], .little)),
                    .f16 => @as(f16, @bitCast(std.mem.readInt(u16, raw[2 * i ..][0..2], .little))),
                    .bf16 => @bitCast(@as(u32, std.mem.readInt(u16, raw[2 * i ..][0..2], .little)) << 16),
                    else => unreachable,
                };
                if (!std.math.isFinite(v.*) or (plan.quantized and @abs(v.*) > 65504)) return error.NonFiniteMergedWeight;
            }
            if (plan.quantized) {
                // Blocks span rows, including when the width is not a multiple of 64.
                var i: usize = 0;
                while (i < n) : (i += 64) reconstruct(values[i..@min(i + 64, n)]);
            }
            if (plan.pair) |p| {
                @memset(self.delta[0..n], 0);
                var i: usize = 0;
                while (i < n) {
                    const row = (start + i) / p.cols;
                    const col = (start + i) % p.cols;
                    const len = @min(n - i, p.cols - col);
                    for (0..report.rank) |r| {
                        const b = p.b[row * report.rank + r];
                        const a = p.a[r * p.cols + col ..][0..len];
                        for (self.delta[i..][0..len], a) |*d, x| d.* = @mulAdd(f32, b, x, d.*);
                    }
                    i += len;
                }
                for (values, self.delta[0..n]) |*v, d| {
                    v.* = roundProjection(plan.dtype, @mulAdd(f32, scale, d, roundProjection(plan.dtype, v.*)));
                }
            }
            if (overlay) |out| {
                const format = report.qat.?.format;
                const codes = self.codes[0..try format.encodedLen(n)];
                try format.simulate(values, qat.Precision.fromDtype(plan.dtype), codes);
                const offset = out.offsets.get(name) orelse return error.AdapterTargetMismatch;
                try out.file.writePositionalAll(out.io, codes, offset + start / format.width() * format.size());
            }
            for (values, 0..) |v, i| {
                if (!std.math.isFinite(v)) return error.NonFiniteMergedWeight;
                switch (plan.dtype) {
                    .f16 => std.mem.writeInt(u16, self.encoded[2 * i ..][0..2], @bitCast(@as(f16, @floatCast(v))), .little),
                    .bf16 => std.mem.writeInt(u16, self.encoded[2 * i ..][0..2], @truncate(@as(u32, @bitCast(v)) >> 16), .little),
                    .f32 => std.mem.writeInt(u32, self.encoded[4 * i ..][0..4], @bitCast(v), .little),
                    else => unreachable,
                }
            }
            try w.writeAll(self.encoded[0 .. n * plan.dtype.byteSize()]);
        }
    }
};

fn byOffset(header: *const st.Header, x: []const u8, y: []const u8) bool {
    const left = header.tensors.get(x).?;
    const right = header.tensors.get(y).?;
    if (left.data_start == right.data_start) return left.data_end < right.data_end;
    return left.data_start < right.data_start;
}

const Export = struct {
    io: std.Io,
    base: Dir,
    stage: Dir,
    mapping: Value,
    report: Report,
    targets: Targets,
    scratch: *Scratch,
    overlay: ?Overlay,

    fn writeShard(self: Export, a: Allocator, shard: []const u8, expected: usize) !usize {
        const io = self.io;
        const path = try self.base.realPathFileAlloc(io, shard, a);
        var reader = try st.MMapReader.openFileAbsolute(a, path);
        defer reader.deinit();
        try st.validateReader(a, &reader);
        const names = try reader.header.tensorNames(a);
        if (names.len != expected) return error.ShardIndexMismatch;
        std.mem.sort([]const u8, names, &reader.header, byOffset);
        const plans = try a.alloc(Plan, names.len);
        var changed = false;
        for (names, plans) |name, *plan| {
            const origin = self.mapping.object.get(name) orelse return error.ShardIndexMismatch;
            if (!std.mem.eql(u8, origin.string, shard)) return error.ShardIndexMismatch;
            plan.* = try Plan.init(self.report, self.targets.get(name), name, reader.header.tensors.get(name).?);
            changed = changed or plan.changed();
        }
        if (!changed) {
            try self.base.copyFile(shard, self.stage, shard, io, .{});
            return reader.file_bytes.len - @as(usize, @intCast(reader.data_offset));
        }

        // Preserve the original metadata and exact on-disk dtype names (e.g.
        // BOOL and U8 share a native representation). Only offsets and changed
        // projections' storage types need updating.
        var header = try std.json.parseFromSliceLeaky(Value, a, reader.file_bytes[8..reader.data_offset], .{});
        var offset: usize = 0;
        for (names, plans) |name, plan| {
            const meta = reader.header.tensors.get(name).?;
            const entry = header.object.getPtr(name).?;
            if (plan.changed()) entry.object.getPtr("dtype").?.string = switch (plan.dtype) {
                .bf16 => "BF16",
                .f16 => "F16",
                .f32 => "F32",
                else => unreachable,
            };
            const offsets = entry.object.getPtr("data_offsets").?.array.items;
            offsets[0] = .{ .integer = @intCast(offset) };
            const n = (meta.data_end - meta.data_start) / meta.dtype.byteSize();
            offset = try std.math.add(usize, offset, try plan.dtype.byteCount(@intCast(n)));
            offsets[1] = .{ .integer = std.math.cast(i64, offset) orelse return error.Overflow };
        }
        const bytes = try std.json.Stringify.valueAlloc(a, header, .{});
        const padded = std.mem.alignForward(usize, bytes.len, 8);
        if (padded > st.max_header_size) return error.HeaderTooLarge;
        const file = try self.stage.createFile(io, shard, .{ .exclusive = true });
        defer file.close(io);
        var buf: [64 * 1024]u8 = undefined;
        var writer = file.writer(io, &buf);
        const w = &writer.interface;
        try w.writeInt(u64, padded, .little);
        try w.writeAll(bytes);
        try w.splatByteAll(' ', padded - bytes.len);
        if (reader.mmap_region) |*region| region.adviseSequentialPrefix(reader.file_bytes.len);
        for (names, plans) |name, plan| {
            const meta = reader.header.tensors.get(name).?;
            try self.scratch.write(w, try reader.rawTensorBytes(name), meta.dtype, plan, self.report, name, self.overlay);
        }
        try w.flush();
        return offset;
    }
};

fn isSingleIndex(index: Value) bool {
    if (index != .object) return false;
    const mapping = index.object.get("weight_map") orelse return false;
    if (mapping != .object or mapping.object.count() == 0) return false;
    for (mapping.object.values()) |v| {
        if (v != .string or !std.mem.eql(u8, v.string, single)) return false;
    }
    return true;
}

fn loadIndex(a: Allocator, io: std.Io, base: Dir, consolidated: bool, index_stat: ?Dir.Stat) !Value {
    if (!consolidated) {
        const data = try base.readFileAlloc(io, index_name, a, .limited(st.max_header_size));
        return std.json.parseFromSliceLeaky(Value, a, data, .{});
    }
    // Match the loader: a consolidated model supersedes stale publisher shards
    // and their index. Still verify an index explicitly describing this file.
    if (index_stat) |stat| {
        if (stat.size <= 2 * 1024 * 1024) {
            const data = try base.readFileAlloc(io, index_name, a, .limited(2 * 1024 * 1024));
            const parsed = std.json.parseFromSliceLeaky(Value, a, data, .{}) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => Value.null,
            };
            if (isSingleIndex(parsed)) return parsed;
        }
    }
    var reader = try st.MMapReader.openFileAbsolute(a, try base.realPathFileAlloc(io, single, a));
    defer reader.deinit();
    var index = Value{ .object = .empty };
    var mapping = Value{ .object = .empty };
    var it = reader.header.tensors.keyIterator();
    while (it.next()) |name| try mapping.object.put(a, try a.dupe(u8, name.*), .{ .string = single });
    try index.object.put(a, "weight_map", mapping);
    return index;
}

const Files = std.StringHashMapUnmanaged(Dir.Stat);

fn snapshot(a: Allocator, io: std.Io, base: Dir, stage: Dir) !Files {
    const stage_path = try stage.realPathFileAlloc(io, ".", a);
    var files: Files = .empty;
    var walker = try base.walkSelectively(a);
    defer walker.deinit();
    while (try walker.next(io)) |entry| {
        if (entry.path[0] == '.') continue;
        const stat = try base.statFile(io, entry.path, .{});
        if (stat.kind == .directory) {
            if (entry.kind == .sym_link) return error.SymlinkedSidecarDirectory;
            if (entry.path.len == entry.basename.len) {
                const dir = try base.realPathFileAlloc(io, entry.path, a);
                if (std.mem.startsWith(u8, stage_path, dir) and (stage_path.len == dir.len or stage_path[dir.len] == std.fs.path.sep)) continue;
            }
            try walker.enter(io, entry);
        } else if (stat.kind != .file) return error.InvalidCheckpointEntry;
        try files.put(a, try a.dupe(u8, entry.path), stat);
    }
    return files;
}

fn verifyFile(before: Dir.Stat, after: Dir.Stat) !void {
    if (before.inode != after.inode or before.size != after.size or before.kind != after.kind or
        before.mtime.nanoseconds != after.mtime.nanoseconds or before.ctime.nanoseconds != after.ctime.nanoseconds)
        return error.SourceChanged;
}

pub fn merge(gpa: Allocator, io: std.Io, base_path: []const u8, run_path: []const u8, destination: []const u8) !void {
    const output = std.mem.trimEnd(u8, destination, std.fs.path.sep_str);
    if (output.len == 0) return error.InvalidDestination;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const cwd = Dir.cwd();
    if (cwd.statFile(io, output, .{ .follow_symlinks = false })) |_| return error.PathAlreadyExists else |err| switch (err) {
        error.FileNotFound => {},
        else => return err,
    }
    const base = try cwd.openDir(io, base_path, .{ .iterate = true });
    defer base.close(io);
    const run = try cwd.openDir(io, run_path, .{});
    defer run.close(io);
    const report_stat = try run.statFile(io, report_name, .{});
    const adapter_stat = try run.statFile(io, adapter_name, .{});
    const report_json = try run.readFileAlloc(io, report_name, a, .limited(16 * 1024 * 1024));
    const report = try std.json.parseFromSliceLeaky(Report, a, report_json, .{ .ignore_unknown_fields = true });
    var adapter = try st.MMapReader.openFileAbsolute(a, try run.realPathFileAlloc(io, adapter_name, a));
    defer adapter.deinit();
    try st.validateReader(a, &adapter);
    const targets = try adapters(a, report, &adapter);

    var staging = try OwnedStagingDir.create(a, io, output, "merge");
    defer staging.deinit();
    {
        const stage = try cwd.openDir(io, staging.path, .{});
        defer stage.close(io);
        const initial = try snapshot(a, io, base, stage);
        const consolidated = initial.contains(single);
        var index = try loadIndex(a, io, base, consolidated, initial.get(index_name));
        if (index != .object) return error.InvalidIndex;
        const mapping = index.object.get("weight_map") orelse return error.InvalidIndex;
        if (mapping != .object) return error.InvalidIndex;
        for (report.target_weights) |name| if (!mapping.object.contains(name)) return error.AdapterTargetMismatch;

        var shards: std.StringArrayHashMapUnmanaged(usize) = .empty;
        for (mapping.object.values()) |v| {
            if (v != .string or v.string.len == 0 or v.string[0] == '.' or
                std.mem.indexOfAny(u8, v.string, "/\\:\x00") != null or
                !std.mem.endsWith(u8, v.string, ".safetensors") or
                std.mem.eql(u8, v.string, "readout.safetensors")) return error.InvalidShardPath;
            const count = try shards.getOrPutValue(a, v.string, 0);
            count.value_ptr.* += 1;
        }
        const overlay = if (report.qat != null) blk: {
            const matrices = try a.alloc(Overlay.Matrix, report.target_weights.len);
            for (report.target_weights, matrices) |name, *matrix| {
                const pair = targets.get(name).?;
                matrix.* = .{ .name = name, .cols = pair.cols, .rows = pair.rows, .format = report.qat.?.format };
            }
            break :blk try Overlay.create(a, io, stage, matrices);
        } else null;
        defer if (overlay) |out| out.file.close(io);
        const exporter = Export{
            .overlay = overlay,
            .io = io,
            .base = base,
            .stage = stage,
            .mapping = mapping,
            .report = report,
            .targets = targets,
            .scratch = try a.create(Scratch),
        };
        var total: usize = 0;
        for (shards.keys(), shards.values()) |shard, expected| {
            if (!initial.contains(shard)) return error.MissingShard;
            var temp = std.heap.ArenaAllocator.init(gpa);
            defer temp.deinit();
            const size = try exporter.writeShard(temp.allocator(), shard, expected);
            total = try std.math.add(usize, total, size);
        }
        var it = initial.iterator();
        while (it.next()) |entry| {
            const name = entry.key_ptr.*;
            // Packed projections describe this merge only. Never inherit a base
            // overlay, even when the new adapter is ordinary floating-point LoRA.
            if (std.mem.eql(u8, name, "qat") or std.mem.startsWith(u8, name, "qat" ++ std.fs.path.sep_str)) continue;
            if (shards.contains(name) or std.mem.eql(u8, name, index_name)) continue;
            if (consolidated and std.mem.startsWith(u8, name, "model-") and std.mem.endsWith(u8, name, ".safetensors")) continue;
            if (entry.value_ptr.kind == .directory) {
                try stage.createDirPath(io, name);
            } else {
                if (std.fs.path.dirname(name)) |parent| try stage.createDirPath(io, parent);
                try base.copyFile(name, stage, name, io, .{});
            }
        }
        if (initial.contains(index_name)) {
            const metadata = try index.object.getOrPutValue(a, "metadata", .{ .object = .empty });
            if (metadata.value_ptr.* != .object) return error.InvalidIndex;
            try metadata.value_ptr.object.put(a, "total_size", .{ .integer = std.math.cast(i64, total) orelse return error.Overflow });
            const data = try std.json.Stringify.valueAlloc(a, index, .{ .whitespace = .indent_2 });
            try stage.writeFile(io, .{ .sub_path = index_name, .data = data });
        }
        // Reopen the original paths so a directory swap also invalidates the export.
        const current_base = try cwd.openDir(io, base_path, .{ .iterate = true });
        defer current_base.close(io);
        const current_run = try cwd.openDir(io, run_path, .{});
        defer current_run.close(io);
        const final = try snapshot(a, io, current_base, stage);
        if (initial.count() != final.count()) return error.SourceChanged;
        it = initial.iterator();
        while (it.next()) |entry| try verifyFile(entry.value_ptr.*, final.get(entry.key_ptr.*) orelse return error.SourceChanged);
        try verifyFile(report_stat, try current_run.statFile(io, report_name, .{}));
        try verifyFile(adapter_stat, try current_run.statFile(io, adapter_name, .{}));
    }
    try staging.publish(output);
}

const testing = std.testing;
const save = @import("safetensors_checkpoint.zig").save;
const test_name = "model.layers.0.mlp.Wi.weight";
const frozen_name = "model.language_model.layers.0.q_proj.weight";
const test_report =
    \\{"method":"lora","quantization":"none","rank":1,"alpha":2,"target_weights":["model.layers.0.mlp.Wi.weight"]}
;

const Fixture = struct {
    base: []const u8,
    run: []const u8,
    output: []const u8,

    fn init(a: Allocator, dir: Dir) !Fixture {
        const io = testing.io;
        try dir.createDirPath(io, "base/assets");
        try dir.createDirPath(io, "run");
        const root = try dir.realPathFileAlloc(io, ".", a);
        const f = Fixture{
            .base = try std.fs.path.join(a, &.{ root, "base" }),
            .run = try std.fs.path.join(a, &.{ root, "run" }),
            .output = try std.fs.path.join(a, &.{ root, "base", "export", "model" }),
        };
        try dir.writeFile(io, .{ .sub_path = "base/assets/test", .data = "asset" });
        try dir.writeFile(io, .{ .sub_path = "base/readout.safetensors", .data = "readout" });
        try dir.writeFile(io, .{ .sub_path = "run/" ++ report_name, .data = test_report });
        try save(a, try std.fs.path.join(a, &.{ f.base, single }), &.{
            .{ .name = test_name, .shape = &.{ 2, 3 }, .data = &.{ 0, 1, 2, 3, 4, 5 } },
        });
        try f.writeAdapter(a, 1);
        return f;
    }

    fn writeAdapter(f: Fixture, a: Allocator, b: f32) !void {
        try save(a, try std.fs.path.join(a, &.{ f.run, adapter_name }), &.{
            .{ .name = test_name ++ ".lora_A", .shape = &.{ 1, 3 }, .data = &.{ 1, 0, -1 } },
            .{ .name = test_name ++ ".lora_B", .shape = &.{ 2, 1 }, .data = &.{ b, -1 } },
        });
    }

    fn execute(f: Fixture) !void {
        try merge(testing.allocator, testing.io, f.base, f.run, f.output);
    }
};

test "consolidated GLiDE merge repairs stale index and preserves nested sidecars" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = testing.io;
    const f = try Fixture.init(a, tmp.dir);
    try tmp.dir.writeFile(io, .{ .sub_path = "base/" ++ index_name, .data = "obsolete" });
    try tmp.dir.writeFile(io, .{ .sub_path = "base/model-stale.safetensors", .data = "old" });
    try merge(testing.allocator, io, f.base, f.run, try std.mem.concat(a, u8, &.{ f.output, "/" }));
    try testing.expectError(error.PathAlreadyExists, f.execute());
    const out = try Dir.cwd().openDir(io, f.output, .{});
    defer out.close(io);
    try testing.expectError(error.FileNotFound, out.access(io, "model-stale.safetensors", .{}));
    try testing.expectError(error.FileNotFound, out.access(io, "export", .{}));
    try testing.expectEqualStrings("asset", try out.readFileAlloc(io, "assets/test", a, .limited(64)));
    try testing.expectEqualStrings("readout", try out.readFileAlloc(io, "readout.safetensors", a, .limited(64)));
    const index = try loadIndex(a, io, out, false, null);
    try testing.expect(isSingleIndex(index));
    try testing.expectEqual(12, index.object.get("metadata").?.object.get("total_size").?.integer);
    var reader = try st.MMapReader.openFileAbsolute(a, try out.realPathFileAlloc(io, single, a));
    defer reader.deinit();
    try st.validateReader(a, &reader);
    try testing.expectEqualStrings("pt", reader.header.metadata.get("format").?);
    try testing.expectEqual(DType.f16, reader.header.tensors.get(test_name).?.dtype);
    const raw = try reader.rawTensorBytes(test_name);
    try testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&[_]f16{ 2, 1, 0, 1, 4, 7 }), raw);
}

test "indexed QLoRA reconstructs frozen projections and preserves unrelated shard bytes" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = testing.io;
    const f = try Fixture.init(a, tmp.dir);
    try tmp.dir.rename("base/" ++ single, tmp.dir, "base/a.safetensors", io);
    try save(a, try std.fs.path.join(a, &.{ f.base, "b.safetensors" }), &.{
        .{ .name = frozen_name, .shape = &.{ 2, 2 }, .data = &.{ -1, 0, 0.08, 1 } },
    });
    try save(a, try std.fs.path.join(a, &.{ f.base, "c.safetensors" }), &.{
        .{ .name = "model.visual.embed.weight", .shape = &.{ 1, 2 }, .data = &.{ 0.08, 1 } },
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "base/" ++ index_name, .data =
        \\{"metadata":{"label":"original"},"weight_map":{"model.layers.0.mlp.Wi.weight":"a.safetensors","model.language_model.layers.0.q_proj.weight":"b.safetensors","model.visual.embed.weight":"c.safetensors"}}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "run/" ++ report_name, .data =
        \\{"method":"qlora","quantization":"nf4-block64","rank":1,"alpha":2,"target_weights":["model.layers.0.mlp.Wi.weight"]}
    });
    try f.execute();
    const out = try Dir.cwd().openDir(io, f.output, .{});
    defer out.close(io);
    const index = try loadIndex(a, io, out, false, null);
    const metadata = index.object.get("metadata").?.object;
    try testing.expectEqualStrings("original", metadata.get("label").?.string);
    try testing.expectEqual(28, metadata.get("total_size").?.integer);
    var reader = try st.MMapReader.openFileAbsolute(a, try out.realPathFileAlloc(io, "b.safetensors", a));
    defer reader.deinit();
    const raw = try reader.rawTensorBytes(frozen_name);
    try testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&[_]f16{ -1, 0, 0.07958029955625534, 1 }), raw);
    try testing.expectEqualSlices(u8, try tmp.dir.readFileAlloc(io, "base/c.safetensors", a, .limited(1024)), try out.readFileAlloc(io, "c.safetensors", a, .limited(1024)));
    try testing.expect((try tmp.dir.statFile(io, "base/c.safetensors", .{})).inode != (try out.statFile(io, "c.safetensors", .{})).inode);
}

test "invalid GLiDE merges never publish partial output" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = testing.io;
    const f = try Fixture.init(a, tmp.dir);
    try f.writeAdapter(a, 70000);
    try testing.expectError(error.NonFiniteMergedWeight, f.execute());
    try tmp.dir.writeFile(io, .{ .sub_path = "base/" ++ index_name, .data =
        \\{"weight_map":{"model.layers.0.mlp.Wi.weight":"model.safetensors","extra":"model.safetensors"}}
    });
    try testing.expectError(error.ShardIndexMismatch, f.execute());
    try tmp.dir.rename("base/" ++ single, tmp.dir, "base/a.safetensors", io);
    try tmp.dir.writeFile(io, .{ .sub_path = "base/" ++ index_name, .data =
        \\{"weight_map":{"model.layers.0.mlp.Wi.weight":"../a.safetensors"}}
    });
    try testing.expectError(error.InvalidShardPath, f.execute());
    const parent = try tmp.dir.openDir(io, "base/export", .{ .iterate = true });
    defer parent.close(io);
    var iter = parent.iterate();
    try testing.expect(try iter.next(io) == null);
}

test "GLiDE export rejects invalid adapter rank, quantization and nonfinite factors" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = testing.io;
    const f = try Fixture.init(a, tmp.dir);
    try tmp.dir.writeFile(io, .{ .sub_path = "run/" ++ report_name, .data =
        \\{"method":"lora","quantization":"none","rank":2,"alpha":2,"target_weights":["model.layers.0.mlp.Wi.weight"]}
    });
    try testing.expectError(error.InvalidAdapterShape, f.execute());
    try tmp.dir.writeFile(io, .{ .sub_path = "run/" ++ report_name, .data =
        \\{"method":"qlora","quantization":"none","rank":1,"alpha":2,"target_weights":["model.layers.0.mlp.Wi.weight"]}
    });
    try testing.expectError(error.UnsupportedQuantization, f.execute());
    try tmp.dir.writeFile(io, .{ .sub_path = "run/" ++ report_name, .data =
        \\{"method":"lora","quantization":"none","rank":1,"alpha":2,"projection_dtype":"bf16","target_weights":["model.layers.0.mlp.Wi.weight"]}
    });
    try f.writeAdapter(a, @bitCast(@as(u32, 0x7fffffff)));
    try testing.expectError(error.NonFiniteMergedWeight, f.execute());
    try testing.expectError(error.FileNotFound, Dir.cwd().access(io, f.output, .{}));
}

test "GLiDE export detects source changes and preserves a concurrent destination" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = testing.io;
    const f = try Fixture.init(a, tmp.dir);
    const before = try tmp.dir.statFile(io, "base/assets/test", .{});
    try tmp.dir.writeFile(io, .{ .sub_path = "base/assets/test", .data = "changed" });
    try testing.expectError(error.SourceChanged, verifyFile(before, try tmp.dir.statFile(io, "base/assets/test", .{})));
    var staging = try OwnedStagingDir.create(a, io, f.output, "merge");
    defer staging.deinit();
    try Dir.cwd().createDir(io, f.output, .default_dir);
    const owner = try Dir.cwd().statFile(io, f.output, .{});
    try testing.expectError(error.PathAlreadyExists, staging.publish(f.output));
    try testing.expectEqual(owner.inode, (try Dir.cwd().statFile(io, f.output, .{})).inode);
}

test "GLiDE QAT merge stores exact GGUF bytes and expands them for serving" {
    try checkMergedQuantization(.q8_0);
    try checkMergedQuantization(.q4_k);
}
fn checkMergedQuantization(comptime format: qat.Format) !void {
    const width = 256;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const f = try Fixture.init(a, tmp.dir);
    var base: [2 * width]f32 = undefined;
    for (&base, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i)) / 64;
    var left: [width]f32 = @splat(0);
    left[2] = 2;
    try save(a, try std.fs.path.join(a, &.{ f.base, single }), &.{.{ .name = test_name, .shape = &.{ 2, width }, .data = &base }});
    try save(a, try std.fs.path.join(a, &.{ f.run, adapter_name }), &.{
        .{ .name = test_name ++ ".lora_A", .shape = &.{ 1, width }, .data = &left },
        .{ .name = test_name ++ ".lora_B", .shape = &.{ 2, 1 }, .data = &.{ 1, -1 } },
    });
    var report = try std.json.parseFromSliceLeaky(Report, a, test_report, .{});
    report.qat = .{ .format = format, .start_step = 1 };
    report.updates = 3;
    report.qat_updates = 2;
    try tmp.dir.writeFile(testing.io, .{ .sub_path = "run/" ++ report_name, .data = try std.json.Stringify.valueAlloc(a, report, .{}) });
    try f.execute();
    const data = try Dir.cwd().readFileAlloc(testing.io, try std.fs.path.join(a, &.{ f.output, Overlay.path }), a, .limited(4096));
    var file = try gguf.format.parse(a, data);
    defer file.deinit(a);
    try gguf.format.validateTensorDataRanges(&file, data.len);
    const t = file.tensors[0];
    try testing.expectEqualStrings(test_name, t.name);
    try testing.expectEqualStrings(format.dtype().name(), t.tensor_type.name());
    try testing.expectEqualSlices(u64, &.{ width, 2 }, t.dimensions);
    base[2] += 4;
    base[width + 2] -= 4;
    const codes = switch (format) {
        .q8_0 => try gguf.quant_codec.quantizeQ8_0FromF32(a, &base),
        .q4_k => try gguf.quant_codec.quantizeQ4_KFromF32(a, &base),
    };
    try testing.expectEqualSlices(u8, codes, data[t.data_offset..]);
    if (format == .q8_0) {
        const next = try std.fs.path.join(a, &.{ f.run, "q4" });
        report.qat.?.format = .q4_k;
        try tmp.dir.writeFile(testing.io, .{ .sub_path = "run/" ++ report_name, .data = try std.json.Stringify.valueAlloc(a, report, .{}) });
        try merge(testing.allocator, testing.io, f.output, f.run, next);
        const packed_data = try Dir.cwd().readFileAlloc(testing.io, try std.fs.path.join(a, &.{ next, Overlay.path }), a, .limited(4096));
        var new_file = try gguf.format.parse(a, packed_data);
        defer new_file.deinit(a);
        try gguf.format.validateTensorDataRanges(&new_file, packed_data.len);
        try testing.expectEqualStrings(qat.Format.q4_k.dtype().name(), new_file.tensors[0].tensor_type.name());

        const plain = try std.fs.path.join(a, &.{ f.run, "plain" });
        try tmp.dir.writeFile(testing.io, .{ .sub_path = "run/" ++ report_name, .data = test_report });
        try merge(testing.allocator, testing.io, next, f.run, plain);
        try testing.expectError(error.FileNotFound, Dir.cwd().access(testing.io, try std.fs.path.join(a, &.{ plain, Overlay.path }), .{}));
    }
    var reader = try st.MMapReader.openFileAbsolute(a, try std.fs.path.join(a, &.{ f.output, single }));
    defer reader.deinit();
    const dense = try reader.rawTensorBytes(test_name);
    try gguf.quant_codec.dequantizeToFloat32(t.tensor_type, codes, &base);
    for (base, 0..) |v, i| try testing.expectEqual(@as(f16, @floatCast(v)), @as(f16, @bitCast(std.mem.readInt(u16, dense[2 * i ..][0..2], .little))));
}

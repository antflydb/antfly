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

//! Materialize adapters written by the native trainer into a new BF16/packed
//! checkpoint. Preserve the original shard header, vocabulary padding, and all
//! frozen byte ranges. On APFS, unchanged extents share storage with the base.
const std = @import("std");
const tape = @import("sequence_metal_tape.zig");
const tensors = @import("../backends/metal_tensor.zig");
const metal = @import("../backends/metal_runtime.zig");
const Provider = @import("../backends/metal_native_provider.zig").MetalNativeProvider;
const ck = @import("../architectures/inkling2_checkpoint.zig");
const layout = @import("../architectures/inkling2_attention_weights.zig");
const st = @import("../models/safetensors.zig");
const a = std.heap.c_allocator;
const Dir = std.Io.Dir;
extern "c" fn fclonefileat(c_int, c_int, [*:0]const u8, u32) c_int;
const shard = "model-00001-of-00001.safetensors";

fn copy(io: std.Io, src: Dir, dst: Dir, name: []const u8) !void {
    const file = try src.openFile(io, name, .{});
    defer file.close(io);
    if ((try file.stat(io)).kind != .file) return error.InvalidCheckpointFile;
    const z = try a.dupeSentinel(u8, name, 0);
    defer a.free(z);
    if (fclonefileat(file.handle, dst.handle, z.ptr, 0) != 0) try Dir.copyFile(src, name, dst, name, io, .{});
}
fn copyBase(io: std.Io, src: Dir, dst: Dir) !void {
    var it = src.iterate();
    while (try it.next(io)) |e| {
        if (std.mem.eql(u8, e.name, "tiktoken")) {
            var sub = try src.openDir(io, e.name, .{ .iterate = true });
            defer sub.close(io);
            try dst.createDir(io, e.name, .default_dir);
            var to = try dst.openDir(io, e.name, .{});
            defer to.close(io);
            var files = sub.iterate();
            while (try files.next(io)) |f| try copy(io, sub, to, f.name);
        } else if (e.name[0] != '.' and (e.kind == .file or e.kind == .sym_link)) try copy(io, src, dst, e.name);
    }
}
fn upload(rt: *tape.Runtime, dtype: tensors.DType, data: []const u8) !tape.Tensor {
    var result = try tape.Tensor.deviceAllocateTyped(a, rt, dtype, .shared, &.{std.math.cast(i32, data.len / dtype.byteSize()) orelse return error.InvalidShape});
    errdefer result.deinit();
    try result.uploadBytes(data);
    return result;
}
const live_adapter = @import("../architectures/inkling2_adapter_metal.zig");
const Range = struct {
    start: usize,
    end: usize,
    changed: bool,
    fn less(_: void, x: Range, y: Range) bool {
        return x.start < y.start;
    }
};

fn verifyFrozen(original: []const u8, merged: []const u8, ranges: []Range) !usize {
    if (original.len != merged.len) return error.MergedShardSizeMismatch;
    std.mem.sort(Range, ranges, {}, Range.less);
    const Region = @import("../util/c_file.zig").MmapRegion;
    var left = Region.SequentialRead.begin(original, original);
    defer left.deinit();
    var right = Region.SequentialRead.begin(merged, merged);
    defer right.deinit();
    var cursor: usize = 0;
    var bytes = original.len;
    for (ranges) |r| {
        if (r.start < cursor or r.end < r.start or r.end > original.len) return error.InvalidAdapterRange;
        if (!std.mem.eql(u8, original[cursor..r.start], merged[cursor..r.start])) return error.FrozenCheckpointMismatch;
        cursor = r.end;
        bytes -= r.end - r.start;
    }
    if (!std.mem.eql(u8, original[cursor..], merged[cursor..])) return error.FrozenCheckpointMismatch;
    return bytes;
}

fn mergeProjection(rt: *tape.Runtime, io: std.Io, file: std.Io.File, base: *const st.MMapReader, spec: layout.AdapterProjection, rank: usize, scale: f32, af: []const u8, bf: []const u8) !Range {
    const meta = base.header.tensors.get(spec.native) orelse return error.MissingWeight;
    if (meta.dtype != .bf16 or meta.shape.len != 2 or meta.shape[0] < spec.output or meta.shape[1] != spec.input) return error.InvalidShape;
    const values = try base.rawTensorBytes(spec.native);
    var fa = try upload(rt, .f32, af);
    defer fa.deinit();
    const chunk: usize = @min(512, spec.output);
    const host = try a.alloc(u16, chunk * spec.input);
    defer a.free(host);
    var changed = false;
    var row: usize = 0;
    while (row < spec.output) {
        const rows = @min(chunk, spec.output - row);
        const begin = row * spec.input * 2;
        var w = try upload(rt, .i16, values[begin..][0 .. rows * spec.input * 2]);
        defer w.deinit();
        var b = try upload(rt, .f32, bf[row * rank * 4 ..][0 .. rows * rank * 4]);
        defer b.deinit();
        var t = tape.Tape.init(rt, false);
        defer t.deinit();
        try metal.beginFrame(rt);
        errdefer metal.cancelFrame(rt) catch {};
        const result = try t.mergeRows(&w, &fa, &b, @intCast(rows), scale);
        try metal.submitFrame(rt);
        try metal.waitFrame(rt);
        const words = host[0 .. rows * spec.input];
        try result.downloadBytesInto(std.mem.sliceAsBytes(words));
        for (words) |bits| if (bits & 0x7f80 == 0x7f80) return error.NonFiniteMergedWeight;
        changed = changed or !std.mem.eql(u8, std.mem.sliceAsBytes(words), values[begin..][0 .. words.len * 2]);
        try file.writePositionalAll(io, std.mem.sliceAsBytes(words), base.data_offset + meta.data_start + begin);
        row += rows;
    }
    const start: usize = @intCast(base.data_offset + meta.data_start);
    return .{ .start = start, .end = start + spec.input * spec.output * 2, .changed = changed };
}
pub fn run(io: std.Io, model: []const u8, adapter: []const u8, output: []const u8, package: bool) !void {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const cwd = Dir.cwd();
    var src = try cwd.openDir(io, model, .{ .iterate = true });
    defer src.close(io);
    var adapters = try cwd.openDir(io, adapter, .{});
    defer adapters.close(io);
    const json = try adapters.readFileAlloc(io, "adapter_config.json", scratch, .limited(1024 * 1024));
    const Config = live_adapter.Config;
    const cfg = (try std.json.parseFromSlice(Config, scratch, json, .{})).value;
    try cfg.validate();
    const path = try adapters.realPathFileAlloc(io, "adapter_model.safetensors", scratch);
    var lora = try st.MMapReader.openFileAbsolute(a, path);
    defer lora.deinit();
    try st.validateReader(a, &lora);
    if (lora.header.tensors.count() != cfg.target_modules.len * 2) return error.InvalidAdapterConfig;
    var base = try ck.Checkpoint.open(a, model);
    defer base.deinit();
    var nonce: [16]u8 = undefined;
    try std.Io.randomSecure(io, &nonce);
    const stage = try std.fmt.allocPrint(scratch, "{s}.{s}.tmp", .{ output, std.fmt.bytesToHex(nonce, .lower) });
    try cwd.createDir(io, stage, .default_dir);
    errdefer cwd.deleteTree(io, stage) catch {};
    var dst = try cwd.openDir(io, stage, .{});
    defer dst.close(io);
    try copyBase(io, src, dst);
    if (package) {
        // Publish only inference files. Checkpoint and optimizer state files can
        // be substantially larger and are not needed to serve an adapter.
        var validated: usize = 0;
        for (0..layout.adapter_count) |i| {
            const spec = try layout.adapterProjection(scratch, base.config.value.text_config, i);
            if (try live_adapter.readPair(scratch, &lora, cfg, spec) != null) validated += 1;
        }
        if (validated != cfg.target_modules.len) return error.InvalidAdapterConfig;
        try dst.createDirPath(io, "adapters/inkling2");
        var to = try dst.openDir(io, "adapters/inkling2", .{});
        defer to.close(io);
        try copy(io, adapters, to, "adapter_model.safetensors");
        try copy(io, adapters, to, "adapter_config.json");
        return Dir.renamePreserve(cwd, stage, cwd, output, io);
    }
    var provider = try Provider.create();
    defer provider.deinitOwned();
    const rt = provider.raw_decode_runtime orelse return error.MetalUnavailable;
    const permissions = blk: {
        const copied = try dst.openFile(io, shard, .{});
        defer copied.close(io);
        const original = (try copied.stat(io)).permissions;
        try copied.setPermissions(io, @fromBackingInt(@backingInt(original) | 0o200));
        break :blk original;
    };
    const file = try dst.openFile(io, shard, .{ .mode = .read_write });
    defer file.close(io);
    var merged: u32 = 0;
    var changed: u32 = 0;
    var ranges: [layout.adapter_count]Range = undefined;
    for (0..layout.adapter_count) |i| {
        const spec = try layout.adapterProjection(scratch, base.config.value.text_config, i);
        const pair = (try live_adapter.readPair(scratch, &lora, cfg, spec)) orelse continue;
        ranges[merged] = try mergeProjection(rt, io, file, &base.reader, spec, cfg.r, cfg.lora_alpha / @as(f32, @floatFromInt(cfg.r)), pair.a, pair.b);
        changed += @intFromBool(ranges[merged].changed);
        merged += 1;
    }
    if (merged != cfg.target_modules.len) return error.InvalidAdapterConfig;
    try file.setPermissions(io, permissions);
    try file.sync(io);
    const merged_path = try dst.realPathFileAlloc(io, shard, scratch);
    var merged_reader = try st.MMapReader.openFileAbsoluteWithOptions(a, merged_path, std.math.maxInt(usize), st.max_header_size, ck.header_options);
    defer merged_reader.deinit();
    const frozen_bytes = try verifyFrozen(base.reader.file_bytes, merged_reader.file_bytes, ranges[0..merged]);
    try dst.writeFile(io, .{ .sub_path = "merge-report.json", .data = try std.json.Stringify.valueAlloc(scratch, .{
        .projections = merged,
        .changed_projections = changed,
        .frozen_bytes_equal = true,
        .verified_frozen_bytes = frozen_bytes,
    }, .{ .whitespace = .indent_2 }) });
    try Dir.renamePreserve(cwd, stage, cwd, output, io);
    std.debug.print("merged {d} projections into {s}\n", .{ merged, output });
}

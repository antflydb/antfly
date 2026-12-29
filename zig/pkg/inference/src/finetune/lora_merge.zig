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
const cuda = @import("lora_merge_cuda.zig");
const qwen = @import("qwen4_head.zig");
const inkling_shard = ck.shard_name;

fn copy(io: std.Io, src: Dir, dst: Dir, name: []const u8) !void {
    const file = try src.openFile(io, name, .{});
    defer file.close(io);
    if ((try file.stat(io)).kind != .file) return error.InvalidCheckpointFile;
    if (@import("builtin").os.tag != .macos) return Dir.copyFile(src, name, dst, name, io, .{});
    const z = try a.dupeSentinel(u8, name, 0);
    defer a.free(z);
    if (fclonefileat(file.handle, dst.handle, z.ptr, 0) != 0) try Dir.copyFile(src, name, dst, name, io, .{});
}
fn copyBase(io: std.Io, src: Dir, dst: Dir, qwen_head: ?qwen.Head, changed: ?*const std.StringHashMapUnmanaged(void)) !void {
    if (qwen_head) |head| {
        // Visit the index so a missing frozen shard fails before publication.
        var copied: std.StringHashMapUnmanaged(void) = .empty;
        defer copied.deinit(a);
        var shards = head.shards.index.weight_map.valueIterator();
        while (shards.next()) |name| {
            if ((try copied.getOrPut(a, name.*)).found_existing) continue;
            if (if (changed) |set| set.contains(name.*) else std.mem.eql(u8, name.*, head.shard)) {
                try copy(io, src, dst, name.*);
            } else {
                Dir.hardLink(src, name.*, dst, name.*, io, .{ .follow_symlinks = true }) catch {
                    try copy(io, src, dst, name.*);
                };
            }
        }
    }
    var it = src.iterate();
    while (try it.next(io)) |e| {
        if (std.mem.eql(u8, e.name, "tiktoken") or std.mem.eql(u8, e.name, "tokenizer-compat")) {
            var sub = try src.openDir(io, e.name, .{ .iterate = true });
            defer sub.close(io);
            try dst.createDir(io, e.name, .default_dir);
            var to = try dst.openDir(io, e.name, .{});
            defer to.close(io);
            var files = sub.iterate();
            while (try files.next(io)) |f| try copy(io, sub, to, f.name);
        } else if (e.name[0] != '.' and (e.kind == .file or e.kind == .sym_link)) {
            if (qwen_head != null) {
                const ext = std.fs.path.extension(e.name);
                for ([_][]const u8{ ".json", ".jinja", ".model", ".txt" }) |allowed| {
                    if (std.mem.eql(u8, ext, allowed)) break;
                } else continue;
            }
            try copy(io, src, dst, e.name);
        }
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

// Recompute from the validated immutable base and FP32 adapter. In
// particular, never substitute an unverified neighboring projection file.
fn mergeQatProjection(format: @import("qat_codec.zig").Format, io: std.Io, file: std.Io.File, base: *const st.MMapReader, spec: layout.AdapterProjection, rank: usize, scale: f32, af: []const u8, bf: []const u8) !Range {
    const meta = base.header.tensors.get(spec.native) orelse return error.MissingWeight;
    if (meta.dtype != .bf16 or meta.shape.len != 2 or meta.shape[0] < spec.output or meta.shape[1] != spec.input) return error.InvalidShape;
    const values = try base.rawTensorBytes(spec.native);
    const start: usize = @intCast(base.data_offset + meta.data_start);
    const host = try a.alloc(u16, 512 * spec.input);
    defer a.free(host);
    var changed = false;
    var row: usize = 0;
    const rows = values.len / (2 * spec.input);
    while (row < rows) {
        const end = @min(rows, row + 512);
        const begin = row * spec.input * 2;
        const words = host[0 .. (end - row) * spec.input];
        const original = values[begin .. end * spec.input * 2];
        const b = bf[@min(spec.output, row) * rank * 4 .. @min(spec.output, end) * rank * 4];
        try @import("qat_bf16.zig").merge(format, words, original, spec.input, rank, scale, std.mem.bytesAsSlice(f32, af), std.mem.bytesAsSlice(f32, b));
        changed = changed or !std.mem.eql(u8, std.mem.sliceAsBytes(words), original);
        try file.writePositionalAll(io, std.mem.sliceAsBytes(words), start + begin);
        row = end;
    }
    return .{ .start = start, .end = start + values.len, .changed = changed };
}

fn mergeProjection(rt: anytype, io: std.Io, file: std.Io.File, base: *const st.MMapReader, spec: layout.AdapterProjection, rank: usize, scale: f32, af: []const u8, bf: []const u8) !Range {
    const meta = base.header.tensors.get(spec.native) orelse return error.MissingWeight;
    if (meta.dtype != .bf16 or meta.shape.len != 2 or meta.shape[0] < spec.output or meta.shape[1] != spec.input) return error.InvalidShape;
    const values = try base.rawTensorBytes(spec.native);
    const is_cuda = @TypeOf(rt) == *cuda.Runtime;
    const chunk: usize = @min(512, spec.output);
    var fa = if (is_cuda) try cuda.Projection.init(rt, af, rank, spec.input, chunk) else try upload(rt, .f32, af);
    defer fa.deinit();
    const host = try a.alloc(u16, chunk * spec.input);
    defer a.free(host);
    var changed = false;
    var row: usize = 0;
    while (row < spec.output) {
        const rows = @min(chunk, spec.output - row);
        const begin = row * spec.input * 2;
        const words = host[0 .. rows * spec.input];
        if (is_cuda) {
            try fa.merge(std.mem.sliceAsBytes(words), values[begin..][0 .. words.len * 2], bf[row * rank * 4 ..][0 .. rows * rank * 4], rows, spec.input, rank, scale);
        } else {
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
            try result.downloadBytesInto(std.mem.sliceAsBytes(words));
        }
        for (words) |bits| if (bits & 0x7f80 == 0x7f80) return error.NonFiniteMergedWeight;
        changed = changed or !std.mem.eql(u8, std.mem.sliceAsBytes(words), values[begin..][0 .. words.len * 2]);
        try file.writePositionalAll(io, std.mem.sliceAsBytes(words), base.data_offset + meta.data_start + begin);
        row += rows;
    }
    const start: usize = @intCast(base.data_offset + meta.data_start);
    return .{ .start = start, .end = start + spec.input * spec.output * 2, .changed = changed };
}
pub fn run(io: std.Io, model: []const u8, adapter: []const u8, output: []const u8, package: bool) !void {
    return runImpl(io, model, adapter, output, package, .inkling2, false);
}

const Family = enum { inkling2, qwen4 };
pub fn runCuda(io: std.Io, model: []const u8, adapter: []const u8, output: []const u8, comptime family: Family) !void {
    return runImpl(io, model, adapter, output, false, family, true);
}

const Schedule = @import("qat_codec.zig").Schedule;
const Binding = struct {
    base_checkpoint_blake3: ?[]const u8 = null,
    qat: ?Schedule = null,
    qat_expert: ?std.json.Value = null,

    fn validate(self: Binding, require_hash: bool, package: bool, targets: usize) !void {
        if (self.qat_expert != null) return error.PackedExpertRequiresOverlay;
        if (self.qat != null) {
            if (package) return error.QatRequiresMergedCheckpoint;
            if (targets != layout.adapter_count) return error.InvalidAdapterConfig;
        }
        if ((require_hash or self.qat != null) and self.base_checkpoint_blake3 == null)
            return error.MissingBaseCheckpointFingerprint;
    }
};

// Quantization belongs to the adapter, independently of the merge backend.
// Older Metal adapters can have neither a report nor a checkpoint digest.
fn inklingBinding(io: std.Io, adapters: Dir, scratch: std.mem.Allocator) !Binding {
    const path = adapters.realPathFileAlloc(io, "result.json", scratch) catch |err| switch (err) {
        error.FileNotFound => {
            try rejectOrphanOverlay(io, adapters);
            return .{};
        },
        else => return err,
    };
    var report = try @import("../util/c_file.zig").MmapRegion.init(a, path);
    defer report.deinit();
    const binding = (try std.json.parseFromSlice(Binding, scratch, report.data, .{ .ignore_unknown_fields = true, .allocate = .alloc_always })).value;
    if (binding.qat == null) try rejectOrphanOverlay(io, adapters);
    return binding;
}

fn rejectOrphanOverlay(io: std.Io, dir: Dir) !void {
    dir.access(io, @import("qat_codec.zig").Overlay.path, .{}) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    return error.MissingQatMetadata;
}

test "QAT Inkling merge requires metadata and rejects live packaging" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const scratch = arena.allocator();
    const legacy = try inklingBinding(io, tmp.dir, scratch);
    try legacy.validate(false, true, 1);
    try std.testing.expectError(error.MissingBaseCheckpointFingerprint, legacy.validate(true, false, 1));
    try tmp.dir.createDir(io, "qat", .default_dir);
    try tmp.dir.writeFile(io, .{ .sub_path = "qat/projections.gguf", .data = "" });
    try std.testing.expectError(error.MissingQatMetadata, inklingBinding(io, tmp.dir, scratch));
    try tmp.dir.writeFile(io, .{ .sub_path = "result.json", .data =
        \\{"base_checkpoint_blake3":"hash","qat":{"format":"q8_0"}}
    });
    const binding = try inklingBinding(io, tmp.dir, scratch);
    try std.testing.expectEqualStrings("hash", binding.base_checkpoint_blake3.?);
    try binding.validate(false, false, layout.adapter_count);
    try std.testing.expectError(error.QatRequiresMergedCheckpoint, binding.validate(false, true, layout.adapter_count));
    try std.testing.expectError(error.InvalidAdapterConfig, binding.validate(false, false, 1));
    try tmp.dir.writeFile(io, .{ .sub_path = "result.json", .data =
        \\{"base_checkpoint_blake3":"hash","qat":{"format":"q4_k"},"qat_expert":{"layer":8,"id":92,"projection":"gate_up"}}
    });
    const expert = try inklingBinding(io, tmp.dir, scratch);
    try std.testing.expectError(error.PackedExpertRequiresOverlay, expert.validate(true, false, layout.adapter_count + 1));
    try std.testing.expectError(error.PackedExpertRequiresOverlay, expert.validate(false, true, layout.adapter_count + 1));
}

fn runImpl(io: std.Io, model: []const u8, adapter: []const u8, output: []const u8, package: bool, comptime family: Family, comptime use_cuda: bool) !void {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const cwd = Dir.cwd();
    var stage = try @import("checkpoint_publication.zig").OwnedStagingDir.forNewOutput(a, io, output);
    defer stage.deinit();
    var src = try cwd.openDir(io, model, .{ .iterate = true });
    defer src.close(io);
    var adapters = try cwd.openDir(io, adapter, .{});
    defer adapters.close(io);
    const json = try adapters.readFileAlloc(io, "adapter_config.json", scratch, .limited(1024 * 1024));
    const Config = live_adapter.Config;
    const cfg = (try std.json.parseFromSlice(Config, scratch, json, .{})).value;
    // Diagnose a packed-bank slice before ordinary PEFT validation rejects
    // the extra target or any output checkpoint can be copied.
    const inkling = if (family == .inkling2) try inklingBinding(io, adapters, scratch) else Binding{};
    if (family == .inkling2) try inkling.validate(use_cuda, package, cfg.target_modules.len);
    if (family == .qwen4) try cfg.validateWithLimit(704) else try cfg.validate();
    const path = try adapters.realPathFileAlloc(io, "adapter_model.safetensors", scratch);
    var lora = try st.MMapReader.openFileAbsolute(a, path);
    defer lora.deinit();
    try st.validateReader(a, &lora);
    if (lora.header.tensors.count() != cfg.target_modules.len * 2) return error.InvalidAdapterConfig;
    var base = if (family == .inkling2) try ck.Checkpoint.open(a, model) else try qwen.Head.open(a, model);
    defer if (family == .inkling2) base.deinit() else base.shards.deinit();
    var live: ?@import("qwen4_plan.zig").Bound = null;
    var affected: std.StringHashMapUnmanaged(void) = .empty;
    const shard = if (family == .inkling2) inkling_shard else base.shard;
    var qat: ?@import("qat_codec.zig").Schedule = null;
    const base_reader = if (family == .inkling2) &base.reader else base.reader;
    if (family == .qwen4) {
        const report = try adapters.readFileAlloc(io, "result.json", scratch, .limited(1 << 20));
        const binding = (try std.json.parseFromSlice(struct { scope: ?[]const u8 = null, base_projection_sha256: ?[]const u8 = null, base_head_sha256: []const u8, qat: ?Schedule = null }, scratch, report, .{ .ignore_unknown_fields = true })).value;
        if (!std.mem.eql(u8, binding.base_head_sha256, &base.digest())) return error.BaseHeadMismatch;
        qat = binding.qat;
        if (qat == null) try rejectOrphanOverlay(io, adapters);
        if (binding.scope) |scope| {
            if (qat != null) return error.InvalidAdapterConfig;
            const bound = try @import("qwen4_plan.zig").bind(scratch, base, scope, cfg.r);
            try bound.validate(cfg, try adapters.readFileAlloc(io, "plan.json", scratch, .limited(1 << 20)));
            if (!std.mem.eql(u8, binding.base_projection_sha256 orelse return error.BaseProjectionMismatch, &try bound.projectionDigest(scratch, base))) return error.BaseProjectionMismatch;
            for (cfg.target_modules) |name| {
                const key = try std.mem.concat(scratch, u8, &.{ name, ".weight" });
                const entry = try base.shards.findTensorMetaWithShard(key);
                try affected.put(scratch, entry.shard_name, {});
            }
            live = bound;
        } else if (cfg.r > qwen.spec.input or cfg.target_modules.len != 1 or !std.mem.eql(u8, cfg.target_modules[0], qwen.spec.module)) return error.InvalidAdapterConfig;
    } else {
        const state = @import("inkling2_training_state.zig");
        qat = inkling.qat;
        if (inkling.base_checkpoint_blake3) |expected| {
            if (!std.mem.eql(u8, expected, &state.checkpointHex(try state.checkpointHash(a, &base)))) return error.BaseCheckpointMismatch;
        }
    }
    var dst = try cwd.openDir(io, stage.path, .{});
    defer dst.close(io);
    try copyBase(io, src, dst, if (family == .qwen4) base else null, if (live != null) &affected else null);
    if (family == .qwen4) {
        // Validate the actual staged links and copies, including every frozen shard.
        var staged = try @import("../models/manifest.zig").loadFromDir(a, stage.path);
        defer staged.deinit();
        const index = staged.safetensors_index_path orelse return error.NoSafetensorsArtifact;
        const control = @import("../util/c_file.zig").Uncontrolled{ .io = io };
        try st.validateArtifactSetWithOptions(a, null, index, control, .{ .allow_e4m3fn = true });
    }
    if (family == .inkling2 and package) {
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
        return stage.publish(output);
    }
    var gpu: cuda.Runtime = undefined;
    if (use_cuda and qat == null) try gpu.init();
    defer if (use_cuda and qat == null) gpu.deinit();
    if (family == .qwen4) if (live) |bound| {
        var frozen: usize = 0;
        var changed: usize = 0;
        const ranges = try scratch.alloc(Range, bound.projections.len);
        // Only independently copied shards may be opened for writing.
        var iter = affected.keyIterator();
        while (iter.next()) |name| {
            const copied = try dst.openFile(io, name.*, .{});
            const permissions = blk: {
                defer copied.close(io);
                const perms = (try copied.stat(io)).permissions;
                try copied.setPermissions(io, @fromBackingInt(@backingInt(perms) | 0o200));
                break :blk perms;
            };
            const file = try dst.openFile(io, name.*, .{ .mode = .read_write });
            defer file.close(io);
            var count: usize = 0;
            var original: ?*const st.MMapReader = null;
            for (bound.projections) |p| {
                const key = try std.mem.concat(scratch, u8, &.{ p.module, ".weight" });
                const entry = try base.shards.findTensorMetaWithShard(key);
                if (!std.mem.eql(u8, entry.shard_name, name.*)) continue;
                original = entry.reader;
                const spec = layout.AdapterProjection{ .module = p.module, .native = key, .input = p.inputs, .output = p.outputs };
                const pair = (try live_adapter.readPair(scratch, &lora, cfg, spec)) orelse return error.InvalidAdapterConfig;
                ranges[count] = try mergeProjection(&gpu, io, file, entry.reader, spec, cfg.r, 1, pair.a, pair.b);
                changed += @intFromBool(ranges[count].changed);
                count += 1;
            }
            try file.setPermissions(io, permissions);
            try file.sync(io);
            var merged_file = try st.MMapReader.openFileAbsoluteWithOptions(a, try dst.realPathFileAlloc(io, name.*, scratch), std.math.maxInt(usize), st.max_header_size, .{ .allow_e4m3fn = true });
            defer merged_file.deinit();
            frozen += try verifyFrozen((original orelse return error.MissingWeight).file_bytes, merged_file.file_bytes, ranges[0..count]);
        }
        try dst.writeFile(io, .{ .sub_path = "merge-report.json", .data = try std.json.Stringify.valueAlloc(scratch, .{ .projections = bound.projections.len, .changed_projections = changed, .shards = affected.count(), .verified_frozen_bytes = frozen }, .{}) });
        return stage.publish(output);
    };
    var provider: ?Provider = if (use_cuda or qat != null) null else try Provider.create();
    defer if (!use_cuda) {
        if (provider) |*active| active.deinitOwned();
    };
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
    for (0..if (family == .inkling2) layout.adapter_count else 1) |i| {
        const spec = if (family == .inkling2) try layout.adapterProjection(scratch, base.config.value.text_config, i) else qwen.spec;
        const pair = (try live_adapter.readPair(scratch, &lora, cfg, spec)) orelse continue;
        const scale = cfg.lora_alpha / @as(f32, @floatFromInt(cfg.r));
        ranges[merged] = if (qat != null) try mergeQatProjection(qat.?.format, io, file, base_reader, spec, cfg.r, scale, pair.a, pair.b) else try mergeProjection(if (use_cuda) &gpu else provider.?.raw_decode_runtime orelse return error.MetalUnavailable, io, file, base_reader, spec, cfg.r, scale, pair.a, pair.b);
        changed += @intFromBool(ranges[merged].changed);
        merged += 1;
    }
    if (merged != cfg.target_modules.len) return error.InvalidAdapterConfig;
    try file.setPermissions(io, permissions);
    try file.sync(io);
    const merged_path = try dst.realPathFileAlloc(io, shard, scratch);
    var merged_reader = try st.MMapReader.openFileAbsoluteWithOptions(a, merged_path, std.math.maxInt(usize), st.max_header_size, ck.header_options);
    defer merged_reader.deinit();
    const frozen_bytes = try verifyFrozen(base_reader.file_bytes, merged_reader.file_bytes, ranges[0..merged]);
    try dst.writeFile(io, .{ .sub_path = "merge-report.json", .data = try std.json.Stringify.valueAlloc(scratch, .{
        .qat = qat,
        .projections = merged,
        .changed_projections = changed,
        .frozen_bytes_equal = true,
        .verified_frozen_bytes = frozen_bytes,
    }, .{ .whitespace = .indent_2 }) });
    try stage.publish(output);
    std.debug.print("merged {d} projections into {s}\n", .{ merged, output });
}

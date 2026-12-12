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
const build_options = @import("build_options");
const backends = @import("backends/backends.zig");
const metal_runtime = if (build_options.enable_metal) @import("backends/metal_runtime.zig") else struct {
    fn metalDeviceAvailable() bool {
        return false;
    }
};
const c_file = @import("util/c_file.zig");
const model_manager_mod = @import("server/model_manager.zig");
const native_backend_guard = @import("native_backend_guard.zig");
const platform = @import("antfly_platform");
const readers_mod = @import("readers/reader.zig");
const reading_pipeline = @import("pipelines/reading.zig");
const runtime = @import("runtime/root.zig");
const compat = @import("io/compat.zig");
const metal_generated_quant_stats = @import("metal_generated_quant_stats.zig");

const print = std.debug.print;

const BackendChoice = enum {
    auto,
    native,
    metal,
    cuda,
    xla,
};

const Options = struct {
    model_dir: []const u8,
    image_path: []const u8,
    backend: BackendChoice = .auto,
    pjrt: @import("execution/pjrt_options.zig").Options = .{},
    prompt: ?[]const u8 = null,
    max_tokens: ?usize = null,
    allow_incomplete: bool = false,
    cache_dtype: ?[]const u8 = null,
    warmup_iters: usize = 1,
    measure_iters: ?usize = null,
    json_timing_path: ?[]const u8 = null,
};

const Timing = struct {
    total_ns: u64,
    avg_ns: u64,
    p50_ns: u64,
    p95_ns: u64,
    min_ns: u64,
    max_ns: u64,
    iters: usize,
};

const ReadBenchmarkResult = struct {
    load_ns: u64,
    executor: enum { encoder_decoder, generation } = .encoder_decoder,
    timing: Timing,
    image_bytes: usize,
    last_text: []const u8,
    completion: @import("antfly_readers").Completion,
    telemetry: reading_pipeline.ReadTelemetry,
    metal_generated_quant: metal_generated_quant_stats.Stats = .{},
};

pub fn main(allocator: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    const opts = try parseArgs(args);
    try ensureRequestedBackendAvailable(opts.backend);
    const image_data = try c_file.readFile(allocator, opts.image_path);
    defer allocator.free(image_data);

    // Generator-backed readers use the resident server executor, which owns
    // recurrent state, vision preparation, completion and memory admission.
    const load_start_ns = nowNs();
    if (try usesGenerativeReadExecutor(allocator, opts.model_dir))
        return runGenerativeReader(allocator, io, opts, image_data, load_start_ns);

    try opts.pjrt.validateTask(.legacy_extraction);
    var session_manager = backends.SessionManager.initWithIo(allocator, io);
    session_manager.native_call_policy = .in_process;
    session_manager.process_termination_available = false;
    configureBackendPreference(&session_manager, opts.backend);
    try opts.pjrt.applyPolicy(&session_manager);
    if (opts.backend == .xla) try opts.pjrt.configure(&session_manager);

    var model_manager = model_manager_mod.ModelManager.init(allocator, session_manager);
    defer model_manager.deinit();

    const debug_cuda_session = platform.env.getenvBool("ANTFLY_INFERENCE_DEBUG_CUDA_SESSION");
    if (debug_cuda_session) std.log.info("read: load reader start model={s}", .{opts.model_dir});
    var reader = try readers_mod.LoadedReader.loadFromDir(
        allocator,
        opts.model_dir,
        &model_manager.session_manager,
        &model_manager,
    );
    const load_ns = nowNs() - load_start_ns;
    if (debug_cuda_session) std.log.info("read: load reader done model={s}", .{opts.model_dir});
    defer {
        if (debug_cuda_session) std.log.info("read: reader deinit start model={s}", .{opts.model_dir});
        reader.deinit();
        if (debug_cuda_session) std.log.info("read: reader deinit done model={s}", .{opts.model_dir});
    }

    if (opts.measure_iters != null) {
        const bench = try runWarmBenchmark(allocator, &reader, image_data, opts, load_ns);
        defer allocator.free(bench.last_text);
        try writeBenchmarkJson(allocator, io, opts.model_dir, opts, bench);
        return;
    }

    if (debug_cuda_session) std.log.info("read: inference start model={s}", .{opts.model_dir});
    var result = try reader.read(image_data, .{
        .prompt = opts.prompt,
        .max_tokens = opts.max_tokens,
        .cache_dtype = opts.cache_dtype,
    });
    if (debug_cuda_session) std.log.info("read: inference done model={s}", .{opts.model_dir});
    defer result.deinit();
    try writeResultJson(allocator, io, opts.model_dir, result, false);
}

/// Adapt the common encoded-read executor to the CLI's existing output and
/// timing format. Encoder-decoder readers retain their richer region/field
/// and kernel telemetry interface; generator-backed readers return plain text.
const GenerativeReader = struct {
    node: *@import("server/server.zig").Node,
    allocator: std.mem.Allocator,
    model_dir: []const u8,
    allow_incomplete: bool,

    fn read(self: *@This(), bytes: []const u8, options: readers_mod.ReadOptions) !readers_mod.Result {
        reading_pipeline.resetLastReadTelemetry();
        var batch = try self.node.readEncodedImagesReportedDirect(self.allocator, self.model_dir, .{
            .images = &.{.{ .bytes = bytes, .mime_type = try encodedImageMime(bytes) }},
            .prompt = options.prompt,
            .allow_incomplete = self.allow_incomplete,
            .max_tokens = if (options.max_tokens) |count| std.math.cast(i64, count) orelse return error.InvalidMaxTokens else null,
        });
        defer batch.deinit(self.allocator);
        if (batch.items.len != 1) return error.InvalidReadResultCount;
        return .{
            .allocator = self.allocator,
            .text = try self.allocator.dupe(u8, batch.items[0].text),
            .completion = batch.items[0].completion,
            .completion_tokens = batch.items[0].completion_tokens,
        };
    }

    fn snapshotMetalGeneratedQuantStats(_: *@This(), _: std.mem.Allocator) metal_generated_quant_stats.Stats {
        // The generation executor does not expose encoder-decoder kernel counters.
        return .{};
    }
};

fn encodedImageMime(bytes: []const u8) ![]const u8 {
    return @import("pipelines/image.zig").mimeEssenceForEncoded(bytes) orelse error.UnsupportedImageFormat;
}

fn usesGenerativeReadExecutor(allocator: std.mem.Allocator, model_dir: []const u8) !bool {
    // Routing needs architecture/task metadata, never vocabulary-sized tokenizer
    // data or weight inspection. The selected executor performs full loading.
    var manifest = try @import("models/manifest.zig").loadListingFromDir(allocator, model_dir);
    defer manifest.deinit();
    return manifest.isGenerativeReader();
}

fn runGenerativeReader(allocator: std.mem.Allocator, io: std.Io, opts: Options, image_data: []const u8, load_start_ns: u64) !void {
    try opts.pjrt.validateTask(.generation);
    // /read uses its selected model's cache policy. Do not silently accept an
    // encoder-decoder-only cache override which this executor cannot honor.
    if (opts.cache_dtype != null) return error.UnsupportedReaderCacheDtype;
    const server = @import("server/server.zig");
    const model_dir = try std.Io.Dir.cwd().realPathFileAlloc(io, opts.model_dir, allocator);
    defer allocator.free(model_dir);
    const provider_options = try opts.pjrt.sessionOptions();
    var node = try server.Node.init(allocator, .{
        .models_dir = std.fs.path.dirname(model_dir) orelse ".",
        .pjrt_memory_policy = provider_options.memory_policy,
        .pjrt_precision = provider_options.precision,
        .pjrt_gemm = provider_options.gemm,
        .pjrt_media_bucket_rows = opts.pjrt.media_bucket_rows,
        .pjrt_decoder_cache = opts.pjrt.decoder_cache,
        .native_call_policy = .in_process,
        .process_termination_available = false,
    });
    defer node.deinit();
    try node.attachIo(io);
    if (opts.backend == .xla) {
        try opts.pjrt.configure(&node.session_manager);
        try opts.pjrt.configure(&node.model_manager.session_manager);
    }
    if (opts.backend != .auto) {
        const choice = @import("native_backend_choice.zig").parse(@tagName(opts.backend)).?;
        @import("native_backend_choice.zig").configureDirectSession(&node.session_manager, choice);
        @import("native_backend_choice.zig").configureDirectSession(&node.model_manager.session_manager, choice);
    }
    try opts.pjrt.validateTaskPlacement(node.session_manager.required_backend == .pjrt);
    const backend: ?backends.BackendType = switch (opts.backend) {
        .auto => null,
        .native => .native,
        .metal => .metal,
        .cuda => .cuda,
        .xla => .pjrt,
    };
    try node.warmModel(allocator, .{ .name = model_dir, .kind = .reader, .backend = backend });
    const load_ns = nowNs() - load_start_ns;
    var reader = GenerativeReader{ .node = &node, .allocator = allocator, .model_dir = model_dir, .allow_incomplete = opts.allow_incomplete };
    if (opts.measure_iters != null) {
        var bench = try runWarmBenchmark(allocator, &reader, image_data, opts, load_ns);
        defer allocator.free(bench.last_text);
        bench.executor = .generation;
        return writeBenchmarkJson(allocator, io, opts.model_dir, opts, bench);
    }
    var result = try reader.read(image_data, .{ .prompt = opts.prompt, .max_tokens = opts.max_tokens });
    defer result.deinit();
    try writeResultJson(allocator, io, opts.model_dir, result, opts.allow_incomplete);
}

fn parseArgs(args: []const []const u8) !Options {
    if (args.len < 2) {
        printUsage();
        return error.InvalidArguments;
    }

    var opts = Options{
        .model_dir = args[0],
        .image_path = args[1],
    };

    var i: usize = 2;
    while (i < args.len) : (i += 1) {
        const arg = args[i];
        if (std.mem.startsWith(u8, arg, "--pjrt-")) {
            i += 1;
            if (i >= args.len) return error.MissingArgument;
            if (!try opts.pjrt.parse(arg, args[i])) return error.InvalidArguments;
        } else if (std.mem.eql(u8, arg, "--backend")) {
            i += 1;
            if (i >= args.len) return error.MissingBackendValue;
            opts.backend = parseBackendChoice(args[i]) orelse return error.InvalidBackend;
        } else if (std.mem.eql(u8, arg, "--prompt")) {
            i += 1;
            if (i >= args.len) return error.MissingPromptValue;
            opts.prompt = args[i];
        } else if (std.mem.eql(u8, arg, "--max-tokens")) {
            i += 1;
            if (i >= args.len) return error.MissingMaxTokensValue;
            opts.max_tokens = try std.fmt.parseInt(usize, args[i], 10);
            if (opts.max_tokens.? == 0) return error.InvalidMaxTokens;
        } else if (std.mem.eql(u8, arg, "--allow-incomplete")) {
            opts.allow_incomplete = true;
        } else if (std.mem.eql(u8, arg, "--cache-dtype")) {
            i += 1;
            if (i >= args.len) return error.MissingCacheDtype;
            if (runtime.kv.pool.parseKvDType(args[i]) == null) return error.InvalidCacheDtype;
            opts.cache_dtype = args[i];
        } else if (std.mem.eql(u8, arg, "--warmup-iters")) {
            i += 1;
            if (i >= args.len) return error.MissingWarmupIters;
            opts.warmup_iters = try std.fmt.parseInt(usize, args[i], 10);
        } else if (std.mem.eql(u8, arg, "--measure-iters")) {
            i += 1;
            if (i >= args.len) return error.MissingMeasureIters;
            opts.measure_iters = try std.fmt.parseInt(usize, args[i], 10);
            if (opts.measure_iters.? == 0) return error.InvalidMeasureIters;
        } else if (std.mem.eql(u8, arg, "--json-timing")) {
            i += 1;
            if (i >= args.len) return error.MissingJsonTimingPath;
            opts.json_timing_path = args[i];
        } else {
            printUsage();
            return error.InvalidArguments;
        }
    }

    return opts;
}

fn runWarmBenchmark(
    allocator: std.mem.Allocator,
    reader: anytype,
    image_data: []const u8,
    opts: Options,
    load_ns: u64,
) !ReadBenchmarkResult {
    const read_opts = readers_mod.ReadOptions{
        .prompt = opts.prompt,
        .max_tokens = opts.max_tokens,
        .cache_dtype = opts.cache_dtype,
    };

    for (0..opts.warmup_iters) |_| {
        var result = try reader.read(image_data, read_opts);
        result.deinit();
    }

    const before_metal_generated = reader.snapshotMetalGeneratedQuantStats(allocator);
    const measure_iters = opts.measure_iters orelse return error.InvalidMeasureIters;
    const samples = try allocator.alloc(u64, measure_iters);
    defer allocator.free(samples);

    var last_text: []const u8 = "";
    var telemetry: reading_pipeline.ReadTelemetry = undefined;
    var completion: @import("antfly_readers").Completion = .unresolved;
    var have_baseline = false;
    errdefer if (have_baseline) allocator.free(last_text);
    for (samples) |*sample| {
        const start = nowNs();
        var result = try reader.read(image_data, read_opts);
        defer result.deinit();
        sample.* = nowNs() - start;
        var current_telemetry = reading_pipeline.lastReadTelemetry();
        if (result.completion_tokens) |count| current_telemetry.generated_tokens = count;
        if (!have_baseline) {
            last_text = try allocator.dupe(u8, result.text);
            telemetry = current_telemetry;
            completion = result.completion;
            have_baseline = true;
        } else if (completion != result.completion or !std.mem.eql(u8, last_text, result.text)) {
            return error.BenchmarkOutputDrift;
        } else if (!readTelemetryEql(telemetry, current_telemetry)) {
            return error.BenchmarkTelemetryDrift;
        }
    }
    const after_metal_generated = reader.snapshotMetalGeneratedQuantStats(allocator);

    return .{
        .load_ns = load_ns,
        .timing = try timingFromSamples(allocator, samples),
        .image_bytes = image_data.len,
        .last_text = last_text,
        .completion = completion,
        .telemetry = telemetry,
        .metal_generated_quant = metal_generated_quant_stats.Stats.diff(before_metal_generated, after_metal_generated),
    };
}

fn readTelemetryEql(a: reading_pipeline.ReadTelemetry, b: reading_pipeline.ReadTelemetry) bool {
    return a.resident_decoder == b.resident_decoder and
        a.kv_cache == b.kv_cache and
        optionalStringEql(a.kv_cache_mode, b.kv_cache_mode) and
        optionalStringEql(a.lm_head_path, b.lm_head_path) and
        a.cuda_graph_replay == b.cuda_graph_replay and
        optionalStringEql(a.cuda_graph_fallback_reason, b.cuda_graph_fallback_reason) and
        a.cuda_graph_capture_steps == b.cuda_graph_capture_steps and
        a.cuda_graph_replay_steps == b.cuda_graph_replay_steps and
        a.generated_tokens == b.generated_tokens;
}

fn optionalStringEql(a: ?[]const u8, b: ?[]const u8) bool {
    if (a) |value| return if (b) |other| std.mem.eql(u8, value, other) else false;
    return b == null;
}

fn timingFromSamples(allocator: std.mem.Allocator, samples: []const u64) !Timing {
    if (samples.len == 0) return error.InvalidMeasureIters;
    const sorted = try allocator.dupe(u64, samples);
    defer allocator.free(sorted);
    var total: u64 = 0;
    for (samples) |sample| total += sample;
    std.mem.sort(u64, sorted, {}, std.sort.asc(u64));
    return .{
        .total_ns = total,
        .avg_ns = total / samples.len,
        .p50_ns = sorted[percentileIndex(sorted.len, 50)],
        .p95_ns = sorted[percentileIndex(sorted.len, 95)],
        .min_ns = sorted[0],
        .max_ns = sorted[sorted.len - 1],
        .iters = samples.len,
    };
}

fn percentileIndex(len: usize, percentile: usize) usize {
    if (len <= 1) return 0;
    const rank = (len * percentile + 99) / 100;
    return @min(len - 1, if (rank == 0) 0 else rank - 1);
}

fn nowNs() u64 {
    var ts: std.posix.timespec = undefined;
    switch (std.posix.errno(std.posix.system.clock_gettime(std.posix.CLOCK.MONOTONIC, &ts))) {
        .SUCCESS => return @intCast(@as(i128, ts.sec) * std.time.ns_per_s + ts.nsec),
        else => return 0,
    }
}

fn nsToMs(ns: u64) f64 {
    return @as(f64, @floatFromInt(ns)) / 1.0e6;
}

const ParsedInt = struct { value: i64, len: usize };

fn parseJsonInt(s: []const u8) ?ParsedInt {
    if (s.len == 0) return null;
    var i: usize = 0;
    var neg = false;
    if (s[0] == '-') {
        neg = true;
        i = 1;
    }
    if (i >= s.len or s[i] < '0' or s[i] > '9') return null;
    var val: i64 = 0;
    while (i < s.len and s[i] >= '0' and s[i] <= '9') {
        val = val * 10 + @as(i64, s[i] - '0');
        i += 1;
    }
    return .{ .value = if (neg) -val else val, .len = i };
}

fn parseJsonFloatArray(data: []const u8, key: []const u8) ?[3]f32 {
    const key_pos = std.mem.indexOf(u8, data, key) orelse return null;
    const after = data[key_pos + key.len ..];
    var pos: usize = 0;
    while (pos < after.len and (after[pos] == ' ' or after[pos] == ':' or after[pos] == '\t' or after[pos] == '\n')) pos += 1;
    if (pos >= after.len or after[pos] != '[') return null;
    pos += 1;

    var result: [3]f32 = undefined;
    var count: usize = 0;
    while (count < 3 and pos < after.len) {
        while (pos < after.len and (after[pos] == ' ' or after[pos] == ',' or after[pos] == '\n')) pos += 1;
        if (pos >= after.len or after[pos] == ']') break;
        const end = blk: {
            var e = pos;
            while (e < after.len and after[e] != ',' and after[e] != ']' and after[e] != ' ' and after[e] != '\n') e += 1;
            break :blk e;
        };
        result[count] = std.fmt.parseFloat(f32, after[pos..end]) catch return null;
        count += 1;
        pos = end;
    }
    if (count != 3) return null;
    return result;
}

fn writeResultJson(allocator: std.mem.Allocator, io: std.Io, model_name: []const u8, result: readers_mod.Result, include_completion: bool) !void {
    var buf = std.ArrayListUnmanaged(u8).empty;
    defer buf.deinit(allocator);

    try buf.appendSlice(allocator, "{\"model\":");
    try jsonEncodeString(&buf, allocator, model_name);
    try buf.appendSlice(allocator, ",\"text\":");
    try jsonEncodeString(&buf, allocator, result.text);
    if (include_completion) {
        try buf.appendSlice(allocator, ",\"completion\":");
        try jsonEncodeString(&buf, allocator, @tagName(result.completion));
    }
    if (result.fields.len > 0) {
        try buf.appendSlice(allocator, ",\"fields\":{");
        for (result.fields, 0..) |field, i| {
            if (i > 0) try buf.append(allocator, ',');
            try jsonEncodeString(&buf, allocator, field.name);
            try buf.append(allocator, ':');
            try jsonEncodeString(&buf, allocator, field.value);
        }
        try buf.append(allocator, '}');
    }
    if (result.regions.len > 0) {
        try buf.appendSlice(allocator, ",\"regions\":[");
        for (result.regions, 0..) |region, i| {
            if (i > 0) try buf.append(allocator, ',');
            try buf.appendSlice(allocator, "{\"text\":");
            try jsonEncodeString(&buf, allocator, region.text);
            try buf.appendSlice(allocator, ",\"bbox\":[");
            for (region.bbox, 0..) |coord, coord_idx| {
                if (coord_idx > 0) try buf.append(allocator, ',');
                try appendFloatJson(&buf, allocator, coord);
            }
            try buf.append(allocator, ']');
            if (region.confidence) |confidence| {
                try buf.appendSlice(allocator, ",\"confidence\":");
                try appendFloatJson(&buf, allocator, confidence);
            }
            if (region.label) |label| {
                try buf.appendSlice(allocator, ",\"label\":");
                try jsonEncodeString(&buf, allocator, label);
            }
            try buf.append(allocator, '}');
        }
        try buf.append(allocator, ']');
    }
    try buf.appendSlice(allocator, "}\n");

    try writeToStdout(io, buf.items);
}

fn writeToStdout(io: std.Io, data: []const u8) !void {
    var stdout_buf: [4096]u8 = undefined;
    var stdout_writer = std.Io.File.stdout().writer(io, &stdout_buf);
    try stdout_writer.interface.writeAll(data);
    try stdout_writer.interface.flush();
}

fn writeBenchmarkJson(allocator: std.mem.Allocator, io: std.Io, model_name: []const u8, opts: Options, result: ReadBenchmarkResult) !void {
    var buf = std.ArrayListUnmanaged(u8).empty;
    defer buf.deinit(allocator);

    try buf.appendSlice(allocator, "{\"model\":");
    try jsonEncodeString(&buf, allocator, model_name);
    try buf.appendSlice(allocator, ",\"backend\":");
    try jsonEncodeString(&buf, allocator, @tagName(opts.backend));
    try buf.appendSlice(allocator, ",\"mode\":\"warm_read\"");
    try buf.appendSlice(allocator, ",\"prompt\":");
    if (opts.prompt) |prompt| {
        try jsonEncodeString(&buf, allocator, prompt);
    } else {
        try buf.appendSlice(allocator, "null");
    }
    try buf.appendSlice(allocator, ",\"max_tokens\":");
    if (opts.max_tokens) |max_tokens| {
        try appendIntJson(&buf, allocator, max_tokens);
    } else {
        try buf.appendSlice(allocator, "null");
    }
    try buf.appendSlice(allocator, ",\"cache_dtype\":");
    if (opts.cache_dtype) |cache_dtype| {
        try jsonEncodeString(&buf, allocator, cache_dtype);
    } else {
        try buf.appendSlice(allocator, "null");
    }
    try buf.appendSlice(allocator, ",\"executor\":");
    try jsonEncodeString(&buf, allocator, @tagName(result.executor));
    try buf.appendSlice(allocator, ",\"encoder_decoder_telemetry_available\":");
    try appendBoolJson(&buf, allocator, result.executor == .encoder_decoder);
    try buf.appendSlice(allocator, ",\"image_bytes\":");
    try appendIntJson(&buf, allocator, result.image_bytes);
    try buf.appendSlice(allocator, ",\"warmup_iters\":");
    try appendIntJson(&buf, allocator, opts.warmup_iters);
    try buf.appendSlice(allocator, ",\"measure_iters\":");
    try appendIntJson(&buf, allocator, result.timing.iters);
    try buf.appendSlice(allocator, ",\"iterations_consistent\":true");
    try buf.appendSlice(allocator, ",\"load_ms\":");
    try appendFloatJson(&buf, allocator, nsToMs(result.load_ns));
    try buf.appendSlice(allocator, ",\"avg_ms\":");
    try appendFloatJson(&buf, allocator, nsToMs(result.timing.avg_ns));
    try buf.appendSlice(allocator, ",\"p50_ms\":");
    try appendFloatJson(&buf, allocator, nsToMs(result.timing.p50_ns));
    try buf.appendSlice(allocator, ",\"p95_ms\":");
    try appendFloatJson(&buf, allocator, nsToMs(result.timing.p95_ns));
    try buf.appendSlice(allocator, ",\"min_ms\":");
    try appendFloatJson(&buf, allocator, nsToMs(result.timing.min_ns));
    try buf.appendSlice(allocator, ",\"max_ms\":");
    try appendFloatJson(&buf, allocator, nsToMs(result.timing.max_ns));
    try buf.appendSlice(allocator, ",\"total_ms\":");
    try appendFloatJson(&buf, allocator, nsToMs(result.timing.total_ns));
    try buf.appendSlice(allocator, ",\"completion\":");
    try jsonEncodeString(&buf, allocator, @tagName(result.completion));
    try buf.appendSlice(allocator, ",\"generated_tokens\":");
    if (result.telemetry.generated_tokens) |generated_tokens| {
        try appendIntJson(&buf, allocator, generated_tokens);
    } else {
        try buf.appendSlice(allocator, "null");
    }
    try buf.appendSlice(allocator, ",\"resident_decoder\":");
    try appendBoolJson(&buf, allocator, result.telemetry.resident_decoder);
    try buf.appendSlice(allocator, ",\"kv_cache\":");
    try appendBoolJson(&buf, allocator, result.telemetry.kv_cache);
    try buf.appendSlice(allocator, ",\"kv_cache_mode\":");
    if (result.telemetry.kv_cache_mode) |mode| {
        try jsonEncodeString(&buf, allocator, mode);
    } else {
        try buf.appendSlice(allocator, "null");
    }
    try buf.appendSlice(allocator, ",\"lm_head_path\":");
    if (result.telemetry.lm_head_path) |path| {
        try jsonEncodeString(&buf, allocator, path);
    } else {
        try buf.appendSlice(allocator, "null");
    }
    try buf.appendSlice(allocator, ",\"cuda_graph_replay\":");
    try appendBoolJson(&buf, allocator, result.telemetry.cuda_graph_replay);
    try buf.appendSlice(allocator, ",\"cuda_graph_capture_steps\":");
    try appendIntJson(&buf, allocator, result.telemetry.cuda_graph_capture_steps);
    try buf.appendSlice(allocator, ",\"cuda_graph_replay_steps\":");
    try appendIntJson(&buf, allocator, result.telemetry.cuda_graph_replay_steps);
    try buf.appendSlice(allocator, ",\"cuda_graph_fallback_reason\":");
    if (result.telemetry.cuda_graph_fallback_reason) |reason| {
        try jsonEncodeString(&buf, allocator, reason);
    } else {
        try buf.appendSlice(allocator, "null");
    }
    try buf.appendSlice(allocator, ",\"metal_generated_quant\":");
    try appendIntJson(&buf, allocator, result.metal_generated_quant.generatedTotal());
    const metal_generated_top = result.metal_generated_quant.topFamily();
    try buf.appendSlice(allocator, ",\"metal_generated_quant_family_count\":");
    try appendIntJson(&buf, allocator, result.metal_generated_quant.nonzeroFamilyCount());
    try buf.appendSlice(allocator, ",\"metal_generated_quant_top_family\":");
    try jsonEncodeString(&buf, allocator, metal_generated_top.name);
    try buf.appendSlice(allocator, ",\"metal_generated_quant_top_count\":");
    try appendIntJson(&buf, allocator, metal_generated_top.count);
    try buf.appendSlice(allocator, ",\"metal_generated_q2_k\":");
    try appendIntJson(&buf, allocator, result.metal_generated_quant.q2_k);
    try buf.appendSlice(allocator, ",\"metal_generated_q2_k_bias\":");
    try appendIntJson(&buf, allocator, result.metal_generated_quant.q2_k_bias);
    try buf.appendSlice(allocator, ",\"metal_generated_q2_k_bias_gelu\":");
    try appendIntJson(&buf, allocator, result.metal_generated_quant.q2_k_bias_gelu);
    try buf.appendSlice(allocator, ",\"metal_generated_q3_k\":");
    try appendIntJson(&buf, allocator, result.metal_generated_quant.q3_k);
    try buf.appendSlice(allocator, ",\"metal_generated_q3_k_bias\":");
    try appendIntJson(&buf, allocator, result.metal_generated_quant.q3_k_bias);
    try buf.appendSlice(allocator, ",\"metal_generated_q3_k_bias_gelu\":");
    try appendIntJson(&buf, allocator, result.metal_generated_quant.q3_k_bias_gelu);
    try buf.appendSlice(allocator, ",\"metal_generated_q4_0\":");
    try appendIntJson(&buf, allocator, result.metal_generated_quant.q4_0);
    try buf.appendSlice(allocator, ",\"metal_generated_q4_1\":");
    try appendIntJson(&buf, allocator, result.metal_generated_quant.q4_1);
    try buf.appendSlice(allocator, ",\"metal_generated_q5_0\":");
    try appendIntJson(&buf, allocator, result.metal_generated_quant.q5_0);
    try buf.appendSlice(allocator, ",\"metal_generated_q5_1\":");
    try appendIntJson(&buf, allocator, result.metal_generated_quant.q5_1);
    try buf.appendSlice(allocator, ",\"metal_generated_q4_k\":");
    try appendIntJson(&buf, allocator, result.metal_generated_quant.q4_k);
    try buf.appendSlice(allocator, ",\"metal_generated_q4_k_bias\":");
    try appendIntJson(&buf, allocator, result.metal_generated_quant.q4_k_bias);
    try buf.appendSlice(allocator, ",\"metal_generated_q4_k_bias_gelu\":");
    try appendIntJson(&buf, allocator, result.metal_generated_quant.q4_k_bias_gelu);
    try buf.appendSlice(allocator, ",\"metal_generated_q5_k\":");
    try appendIntJson(&buf, allocator, result.metal_generated_quant.q5_k);
    try buf.appendSlice(allocator, ",\"metal_generated_q6_k\":");
    try appendIntJson(&buf, allocator, result.metal_generated_quant.q6_k);
    try buf.appendSlice(allocator, ",\"metal_generated_q8_0\":");
    try appendIntJson(&buf, allocator, result.metal_generated_quant.q8_0);
    try buf.appendSlice(allocator, ",\"metal_generated_q8_1\":");
    try appendIntJson(&buf, allocator, result.metal_generated_quant.q8_1);
    try buf.appendSlice(allocator, ",\"metal_generated_q8_k\":");
    try appendIntJson(&buf, allocator, result.metal_generated_quant.q8_k);
    try buf.appendSlice(allocator, ",\"last_text\":");
    try jsonEncodeString(&buf, allocator, result.last_text);
    try buf.appendSlice(allocator, "}\n");

    if (opts.json_timing_path) |path| {
        try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = buf.items });
    }
    try writeToStdout(io, buf.items);
}

fn appendFloatJson(buf: *std.ArrayListUnmanaged(u8), allocator: std.mem.Allocator, value: anytype) !void {
    const value_str = try std.fmt.allocPrint(allocator, "{d}", .{value});
    defer allocator.free(value_str);
    try buf.appendSlice(allocator, value_str);
}

fn appendIntJson(buf: *std.ArrayListUnmanaged(u8), allocator: std.mem.Allocator, value: anytype) !void {
    const value_str = try std.fmt.allocPrint(allocator, "{d}", .{value});
    defer allocator.free(value_str);
    try buf.appendSlice(allocator, value_str);
}

fn appendBoolJson(buf: *std.ArrayListUnmanaged(u8), allocator: std.mem.Allocator, value: bool) !void {
    try buf.appendSlice(allocator, if (value) "true" else "false");
}

fn jsonEncodeString(buf: *std.ArrayListUnmanaged(u8), allocator: std.mem.Allocator, s: []const u8) !void {
    try buf.append(allocator, '"');
    for (s) |ch| {
        switch (ch) {
            '"' => try buf.appendSlice(allocator, "\\\""),
            '\\' => try buf.appendSlice(allocator, "\\\\"),
            '\n' => try buf.appendSlice(allocator, "\\n"),
            '\r' => try buf.appendSlice(allocator, "\\r"),
            '\t' => try buf.appendSlice(allocator, "\\t"),
            else => {
                if (ch < 0x20) {
                    const hex = try std.fmt.allocPrint(allocator, "\\u{x:0>4}", .{ch});
                    defer allocator.free(hex);
                    try buf.appendSlice(allocator, hex);
                } else {
                    try buf.append(allocator, ch);
                }
            },
        }
    }
    try buf.append(allocator, '"');
}

fn parseBackendChoice(value: []const u8) ?BackendChoice {
    if (std.mem.eql(u8, value, "xla") or std.mem.eql(u8, value, "pjrt")) return .xla;
    if (std.mem.eql(u8, value, "auto")) return .auto;
    if (std.mem.eql(u8, value, "native")) return .native;
    if (std.mem.eql(u8, value, "metal")) return .metal;
    if (std.mem.eql(u8, value, "cuda")) return .cuda;
    return null;
}

fn configureBackendPreference(session_manager: *backends.SessionManager, choice: BackendChoice) void {
    if (choice != .auto) {
        @import("native_backend_choice.zig").configureDirectSession(session_manager, @import("native_backend_choice.zig").parse(@tagName(choice)).?);
        return;
    }
    session_manager.preferred_backends = if (build_options.enable_cuda)
        &.{ backends.BackendType.cuda, backends.BackendType.native }
    else if (build_options.enable_metal)
        &.{ backends.BackendType.metal, backends.BackendType.native }
    else
        &.{backends.BackendType.native};
}

fn ensureRequestedBackendAvailable(choice: BackendChoice) !void {
    switch (choice) {
        .xla => if (!build_options.enable_pjrt) return error.PjrtNotEnabled,
        .auto, .native => return,
        .cuda => if (!build_options.enable_cuda) return error.BackendUnavailable,
        .metal => {
            if (native_backend_guard.checkMetal(build_options.enable_metal, metal_runtime.metalDeviceAvailable())) |failure| {
                native_backend_guard.printFailure(failure);
                return native_backend_guard.raise(failure);
            }
            return;
        },
    }
}

fn printUsage() void {
    print(
        \\usage: antfly inference read <model-dir> <image-path> [--backend auto|native|metal|cuda|xla] [--prompt <prompt>] [--max-tokens <n>] [--allow-incomplete] [--cache-dtype f16|f32|int8|fp8|int4|polar4|turbo3] [--warmup-iters <n>] [--measure-iters <n>] [--json-timing <path>]
        \\  Runs local document/image reading and prints a JSON response to stdout.
        \\  --allow-incomplete returns length-limited text and includes the completion status for generation readers.
        \\  With --measure-iters, keeps the model loaded and prints warm request latency JSON. --json-timing also writes that JSON to a file.
        \\
    , .{});
    print("{s}\n", .{@import("execution/pjrt_options.zig").usage});
}

test "parseArgs accepts backend, prompt, and max tokens" {
    const opts = try parseArgs(&.{
        "/tmp/model",
        "/tmp/image.jpg",
        "--backend",
        "metal",
        "--prompt",
        "<CAPTION>",
        "--max-tokens",
        "128",
        "--cache-dtype",
        "turbo3",
        "--allow-incomplete",
        "--warmup-iters",
        "2",
        "--measure-iters",
        "3",
        "--json-timing",
        "/tmp/read.json",
    });

    try std.testing.expectEqualStrings("/tmp/model", opts.model_dir);
    try std.testing.expectEqualStrings("/tmp/image.jpg", opts.image_path);
    try std.testing.expectEqual(BackendChoice.metal, opts.backend);
    try std.testing.expectEqualStrings("<CAPTION>", opts.prompt.?);
    try std.testing.expect(opts.allow_incomplete);
    try std.testing.expectEqual(@as(?usize, 128), opts.max_tokens);
    try std.testing.expectEqualStrings("turbo3", opts.cache_dtype.?);
    try std.testing.expectEqual(@as(usize, 2), opts.warmup_iters);
    try std.testing.expectEqual(@as(?usize, 3), opts.measure_iters);
    try std.testing.expectEqualStrings("/tmp/read.json", opts.json_timing_path.?);
}

test "parseArgs rejects zero max tokens" {
    try std.testing.expectError(error.InvalidMaxTokens, parseArgs(&.{
        "/tmp/model",
        "/tmp/image.jpg",
        "--max-tokens",
        "0",
    }));
}

test "parseBackendChoice rejects the removed onnx backend" {
    try std.testing.expect(parseBackendChoice("onnx") == null);
}

test "parseBackendChoice accepts cuda" {
    try std.testing.expectEqual(BackendChoice.cuda, parseBackendChoice("cuda").?);
}

test "benchmark telemetry equality detects drift" {
    const baseline = reading_pipeline.ReadTelemetry{
        .resident_decoder = true,
        .kv_cache = true,
        .kv_cache_mode = "preallocated",
        .generated_tokens = 8,
    };
    try std.testing.expect(readTelemetryEql(baseline, baseline));

    var drifted = baseline;
    drifted.generated_tokens = 7;
    try std.testing.expect(!readTelemetryEql(baseline, drifted));
}

test "Florence CUDA pinned OCR reads invoice fixture" {
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    try checkFlorencePinnedOcr(.cuda);
}

test "Florence Metal pinned OCR reads invoice fixture" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    try checkFlorencePinnedOcr(.metal);
}

fn checkFlorencePinnedOcr(backend: backends.BackendType) !void {
    const directory = platform.env.getenv("ANTFLY_FLORENCE2_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const image_data = try c_file.readFile(a, "../../lib/readers/src/testdata/apple-ocr.png");
    defer a.free(image_data);
    var sessions = backends.SessionManager.initWithIo(a, std.testing.io);
    sessions.preferred_backends = &.{backend};
    sessions.required_backend = backend;
    sessions.process_termination_available = true;
    var manager = model_manager_mod.ModelManager.init(a, sessions);
    defer manager.deinit();
    const watchdog = try @import("hard_cancellation_watchdog.zig").HardCancellationWatchdog.create(a);
    defer watchdog.destroy();
    try watchdog.start(std.testing.io);
    const control = @import("execution_control.zig").InferenceExecutionControl{
        .hard_cancellation = watchdog.boundary(),
        .deadline_ns = platform.time.monotonicNs() + 180 * std.time.ns_per_s,
    };
    var reader = try readers_mod.LoadedReader.loadFromDirWithControl(a, directory, &manager.session_manager, &manager, control);
    defer reader.deinit();
    var fence = (try readers_mod.LoadedReader.acquireExecutionFence(directory, &manager, control)) orelse return error.MissingFlorenceExecutionFence;
    defer fence.deinit();
    try std.testing.expectEqual(backend, fence.backend());
    var result = try reader.read(image_data, .{ .prompt = "<OCR>", .max_tokens = 128, .execution_control = control });
    defer result.deinit();
    const lower = try std.ascii.allocLowerString(a, result.text);
    defer a.free(lower);
    errdefer std.debug.print("Florence {s} invoice output: {s}\n", .{ @tagName(backend), result.text });
    for ([_][]const u8{ "invoice", "12345", "42.00" }) |text|
        try std.testing.expect(std.mem.indexOf(u8, lower, text) != null);
    // Match the complete CPU output, including the model's spelling of the brand.
    var cpu_sessions = backends.SessionManager.initWithIo(a, std.testing.io);
    cpu_sessions.preferred_backends = &.{.native};
    cpu_sessions.required_backend = .native;
    var cpu_manager = model_manager_mod.ModelManager.init(a, cpu_sessions);
    defer cpu_manager.deinit();
    var cpu_reader = try readers_mod.LoadedReader.loadFromDirWithControl(a, directory, &cpu_manager.session_manager, &cpu_manager, control);
    defer cpu_reader.deinit();
    var cpu_result = try cpu_reader.read(image_data, .{ .prompt = "<OCR>", .max_tokens = 128, .execution_control = control });
    defer cpu_result.deinit();
    try std.testing.expectEqualStrings(cpu_result.text, result.text);
    if (backend == .metal) {
        const batch = try reader.readBatchReported(&.{ image_data, image_data }, .{ .prompt = "<OCR>", .max_tokens = 128, .execution_control = control });
        defer {
            for (batch.results) |*item| item.deinit();
            a.free(batch.results);
        }
        try std.testing.expectEqual(.native, batch.mode);
        try std.testing.expectEqual(@as(usize, 2), batch.results.len);
        for (batch.results) |item| try std.testing.expectEqualStrings(cpu_result.text, item.text);
    }
}

test "standalone reader derives MIME from encoded bytes rather than filename" {
    try std.testing.expectEqualStrings("image/png", try encodedImageMime("\x89PNG\r\n\x1a\nrest"));
    try std.testing.expectEqualStrings("image/jpeg", try encodedImageMime("\xff\xd8\xffrest"));
    try std.testing.expectEqualStrings("image/webp", try encodedImageMime("RIFF1234WEBPrest"));
    try std.testing.expectError(error.UnsupportedImageFormat, encodedImageMime("not an image"));
}

test "standalone reader discovery skips vocabulary-sized tokenizer files" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = @embedFile("models/testdata/lightonocr3/config.json") });
    try tmp.dir.writeFile(io, .{ .sub_path = "model_manifest.json", .data = @import("readers/lightonocr3.zig").manifest_json });
    try tmp.dir.writeFile(io, .{ .sub_path = "model.safetensors", .data = "" });
    const tokenizer = try allocator.alloc(u8, 2 * 1024 * 1024);
    defer allocator.free(tokenizer);
    @memset(tokenizer, ' ');
    try tmp.dir.writeFile(io, .{ .sub_path = "tokenizer.json", .data = tokenizer });
    const path = try tmp.dir.realPathFileAlloc(io, ".", allocator);
    defer allocator.free(path);
    // Full discovery cannot even read this vocabulary within the budget.
    // Lightweight routing still succeeds and leaves validation to the loader.
    var bounded = @import("runtime/bounded_allocator.zig").BoundedAllocator{ .backing = allocator, .limit = 128 * 1024 };
    try std.testing.expect(try usesGenerativeReadExecutor(bounded.allocator(), path));
    try std.testing.expect(!bounded.denied);
}

test "task CLI accepts explicit PJRT device precision and memory policy" {
    const options = try parseArgs(&.{ "model", "image.png", "--backend", "xla", "--pjrt-device", "cuda", "--pjrt-capacity-bytes", "1024", "--pjrt-device-bytes", "4096", "--pjrt-precision", "bf16" });
    try std.testing.expectEqual(BackendChoice.xla, options.backend);
    const policy = try options.pjrt.sessionOptions();
    try std.testing.expect(policy.memory_policy.? == .cuda);
    try std.testing.expectEqual(@as(usize, 1024), policy.memory_policy.?.cuda.capacity_bytes);
    try std.testing.expectEqual(BackendChoice.xla, parseBackendChoice("pjrt").?);
}

test "task direct legacy reader honors explicit placement over inherited policy" {
    var manager = backends.SessionManager.init(std.testing.allocator);
    manager.required_backend = .pjrt;
    manager.required_backend_invalid = true;
    configureBackendPreference(&manager, .native);
    var storage: [1]backends.BackendType = undefined;
    const order = try manager.requiredBackendCandidates(&.{.pjrt}, &storage);
    try std.testing.expectEqualSlices(backends.BackendType, &.{.native}, order);
    try std.testing.expect(!manager.required_backend_invalid);
}

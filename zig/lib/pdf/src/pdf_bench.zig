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
const builtin = @import("builtin");
const pdf = @import("antfly_pdf");

const BenchError = error{
    InvalidArguments,
};

const max_pdf_input_bytes = 512 * 1024 * 1024;

const PdfBenchResult = struct {
    elapsed_ns: u64,
    total_output_bytes: usize,
};

pub fn main(init: std.process.Init) !void {
    const alloc = init.gpa;
    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, alloc);
    defer args.deinit();

    const argv0 = args.next() orelse "pdf_bench";
    const subcommand = args.next() orelse {
        printUsage(argv0);
        return BenchError.InvalidArguments;
    };

    if (std.mem.eql(u8, subcommand, "xref-open")) {
        const path = args.next() orelse return BenchError.InvalidArguments;
        const iterations = try parseIterations(args.next(), 25);
        if (iterations == 0 or args.next() != null) return BenchError.InvalidArguments;
        const bytes = try std.Io.Dir.cwd().readFileAlloc(init.io, path, alloc, .limited(max_pdf_input_bytes));
        defer alloc.free(bytes);
        var total_ns: u64 = 0;
        var entries: usize = 0;
        for (0..iterations) |_| {
            const start = monotonicNowNs();
            var document = try pdf.reader.Reader.init(alloc, bytes);
            total_ns += monotonicNowNs() - start;
            entries = document.xref_entries.len;
            document.deinit();
        }
        std.debug.print("entries={d} iterations={d} mean_open_ns={d}\n", .{ entries, iterations, total_ns / iterations });
        return;
    }

    if (std.mem.eql(u8, subcommand, "sampling-report")) {
        const path = args.next() orelse return BenchError.InvalidArguments;
        const dpi = std.math.cast(u16, try parseIterations(args.next(), 150)) orelse return BenchError.InvalidArguments;
        const iterations = try parseIterations(args.next(), 3);
        if (dpi == 0 or iterations == 0) return BenchError.InvalidArguments;
        const output_prefix = args.next();
        if (args.next() != null) return BenchError.InvalidArguments;
        try samplingReport(alloc, path, dpi, iterations, output_prefix);
        return;
    }

    if (std.mem.eql(u8, subcommand, "render-ocr-window")) {
        const path = args.next() orelse return BenchError.InvalidArguments;
        const policy = std.meta.stringToEnum(pdf.ImageSamplingPolicy, args.next() orelse "auto") orelse return BenchError.InvalidArguments;
        const limit = try parseIterations(args.next(), 8 * 1024 * 1024);
        const attempts = std.math.cast(u8, try parseIterations(args.next(), 1)) orelse return BenchError.InvalidArguments;
        const dimension = std.math.cast(u32, try parseIterations(args.next(), 0)) orelse return BenchError.InvalidArguments;
        const pages = try parseIterations(args.next(), 1);
        if (limit == 0 or attempts == 0 or pages == 0 or args.next() != null) return BenchError.InvalidArguments;
        return benchOcrWindow(alloc, path, policy, limit, attempts, dimension, pages);
    }
    if (std.mem.eql(u8, subcommand, "render-window") or std.mem.eql(u8, subcommand, "render-compare")) {
        const path = args.next() orelse return BenchError.InvalidArguments;
        const dimension = try parseIterations(args.next(), 0);
        try benchRenderWindow(alloc, path, dimension, try parseIterations(args.next(), 0), std.mem.eql(u8, subcommand, "render-compare"));
        return;
    }

    if (std.mem.eql(u8, subcommand, "suite")) {
        const path = args.next() orelse {
            printUsage(argv0);
            return BenchError.InvalidArguments;
        };
        const iterations = try parseIterations(args.next(), 25);
        try benchSuite(alloc, path, iterations);
        return;
    }

    if (std.mem.eql(u8, subcommand, "extract-text")) {
        const path = args.next() orelse {
            printUsage(argv0);
            return BenchError.InvalidArguments;
        };
        const iterations = try parseIterations(args.next(), 100);
        try benchExtractText(alloc, path, iterations);
        return;
    }

    if (std.mem.eql(u8, subcommand, "render-first-page")) {
        const path = args.next() orelse {
            printUsage(argv0);
            return BenchError.InvalidArguments;
        };
        const iterations = try parseIterations(args.next(), 10);
        try benchRenderFirstPage(alloc, path, iterations);
        return;
    }
    if (std.mem.eql(u8, subcommand, "render-pages")) {
        const path = args.next() orelse {
            printUsage(argv0);
            return BenchError.InvalidArguments;
        };
        const dpi: u16 = @intCast(try parseIterations(args.next(), 150));
        try renderAllPages(alloc, path, dpi);
        return;
    }

    if (std.mem.eql(u8, subcommand, "dump-text") or std.mem.eql(u8, subcommand, "dump-analysis")) {
        const path = args.next() orelse {
            printUsage(argv0);
            return BenchError.InvalidArguments;
        };
        const output_path = args.next() orelse {
            printUsage(argv0);
            return BenchError.InvalidArguments;
        };
        const policy = if (args.next()) |name|
            std.meta.stringToEnum(pdf.reader.TextExtractionPolicy, name) orelse return BenchError.InvalidArguments
        else
            .page;
        if (args.next() != null) return BenchError.InvalidArguments;
        try dumpExtraction(alloc, path, output_path, policy, std.mem.eql(u8, subcommand, "dump-analysis"));
        return;
    }

    printUsage(argv0);
    return BenchError.InvalidArguments;
}

fn printUsage(argv0: []const u8) void {
    std.debug.print(
        \\usage:
        \\  {s} xref-open <pdf-path> [iterations=25]
        \\  {s} suite <pdf-path> [iterations]
        \\  {s} extract-text <pdf-path> [iterations]
        \\  {s} sampling-report <pdf-path> [dpi=150] [iterations=3] [output-prefix]
        \\  {s} render-first-page <pdf-path> [iterations]
        \\  {s} render-pages <pdf-path> [dpi]
        \\  {s} render-ocr-window <pdf-path> [auto|pdf|smooth] [output-bytes=8388608] [attempts=1] [model-dimension=0] [pages=1]
        \\  {s} render-window <pdf-path> [model-image-dimension (0=requested DPI)] [scratch-bytes (0=estimate)]
        \\  {s} dump-text <pdf-path> <output-path> [source|page|visible]
        \\  {s} dump-analysis <pdf-path> <output-json-path> [source|page|visible]
        \\
    , .{ argv0, argv0, argv0, argv0, argv0, argv0, argv0, argv0, argv0, argv0 });
}

/// Deterministic CPU render/encode comparison; reader accuracy and HTTP/GPU
/// latency are deliberately measured separately using the exported PNGs.
fn samplingReport(alloc: std.mem.Allocator, path: []const u8, dpi: u16, iterations: usize, output_prefix: ?[]const u8) !void {
    var threaded = std.Io.Threaded.init(alloc, .{});
    defer threaded.deinit();
    const io = threaded.io();
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(max_pdf_input_bytes));
    defer alloc.free(bytes);
    var parsed = try pdf.reader.Reader.init(alloc, bytes);
    defer parsed.deinit();
    var source_hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &source_hash, .{});
    for ([_]pdf.ImageSamplingPolicy{ .auto, .pdf, .smooth }) |sampling| {
        var warm = try pdf.renderParsedPagePngAdaptiveWithProfileAlloc(alloc, &parsed, 1, dpi, 40_000_000, 4096, sampling.profile());
        defer warm.deinit(alloc);
        var expected: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(warm.png, &expected, .{});
        var elapsed: u64 = 0;
        for (0..iterations) |_| {
            const started = monotonicNowNs();
            var page = try pdf.renderParsedPagePngAdaptiveWithProfileAlloc(alloc, &parsed, 1, dpi, 40_000_000, 4096, sampling.profile());
            elapsed += monotonicNowNs() - started;
            defer page.deinit(alloc);
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(page.png, &digest, .{});
            if (!std.mem.eql(u8, &expected, &digest)) return error.NonDeterministicRender;
        }
        if (output_prefix) |prefix| {
            const filename = try std.fmt.allocPrint(alloc, "{s}-{s}.png", .{ prefix, @tagName(sampling) });
            defer alloc.free(filename);
            try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = filename, .data = warm.png });
        }
        const report = try std.json.Stringify.valueAlloc(alloc, .{ .source = path, .source_sha256 = std.fmt.bytesToHex(source_hash, .lower), .page = 1, .sampling = sampling, .quality = warm.quality, .dpi = dpi, .effective_dpi = warm.effective_dpi, .width = warm.width, .height = warm.height, .png_bytes = warm.png.len, .png_sha256 = std.fmt.bytesToHex(expected, .lower), .iterations = iterations, .mean_render_encode_ms = @as(f64, @floatFromInt(elapsed)) / @as(f64, @floatFromInt(iterations)) / std.time.ns_per_ms }, .{});
        defer alloc.free(report);
        std.debug.print("{s}\n", .{report});
    }
}

const InlineExecutor = struct {
    fn run(_: *anyopaque, contexts: []const *anyopaque, callback: *const fn (*anyopaque, std.mem.Allocator) void, _: usize) !pdf.PageRenderExecutor.BatchStats {
        for (contexts) |context| callback(context, std.heap.page_allocator);
        return .{ .peak_parallelism = 1 };
    }
};

fn benchOcrWindow(alloc: std.mem.Allocator, path: []const u8, policy: pdf.ImageSamplingPolicy, limit: usize, attempts: u8, dimension: u32, pages: usize) !void {
    var threaded = std.Io.Threaded.init(alloc, .{});
    defer threaded.deinit();
    const bytes = try std.Io.Dir.cwd().readFileAlloc(threaded.io(), path, alloc, .limited(max_pdf_input_bytes));
    defer alloc.free(bytes);
    var parsed = try pdf.reader.Reader.init(alloc, bytes);
    defer parsed.deinit();
    if (pages > try parsed.pageCount()) return BenchError.InvalidArguments;
    // Reuse the parsed source, releasing retained bytes after each page.
    for (0..pages) |index| {
        var batch = try pdf.renderParsedPagesBatchAlloc(alloc, &parsed, &.{.{
            .page_number = index + 1,
            .preferred_width = if (dimension == 0) null else dimension,
            .preferred_height = if (dimension == 0) null else dimension,
            .resolution_policy = if (dimension == 0) .requested_dpi else .model_input,
            .requested_dpi = 150,
            .sampling = policy,
            .max_output_bytes = limit,
            .min_output_dimension = 512,
            .max_output_attempts = attempts,
        }}, .{
            .max_inflight_bytes = 256 * 1024 * 1024,
            .max_retained_png_bytes = limit,
            .executor = .{ .ptr = &parsed, .concurrent_capacity = 1, .run_batch_fn = InlineExecutor.run },
            .concurrent_output_allocator = alloc,
            .profile = .ocr,
        });
        defer batch.deinit(alloc);
        if (batch.results[0].failure) |err| {
            std.debug.print("page={d} failure={s} denial={any} scratch_peak={d}\n", .{ index + 1, @errorName(err), batch.results[0].denial, batch.peak_worker_scratch_bytes });
            return err;
        }
        const page = batch.results[0].rendered.?;
        std.debug.print("ocr-window sampling={s} dpi={d} width={d} height={d} bytes={d} page={d} scratch_peak={d} elapsed_ns={d}\n", .{ @tagName(policy), page.effective_dpi, page.width, page.height, page.encoded.len, index + 1, batch.peak_worker_scratch_bytes, batch.results[0].render_elapsed_ns });
    }
}

/// Exercise one prepared, directly retained raster using the same estimated
/// scratch admission and exact output allowance as the document planner.
fn benchRenderWindow(alloc: std.mem.Allocator, path: []const u8, dimension: usize, scratch_override: usize, compare: bool) !void {
    var threaded = std.Io.Threaded.init(alloc, .{});
    defer threaded.deinit();
    const bytes = try std.Io.Dir.cwd().readFileAlloc(threaded.io(), path, alloc, .limited(max_pdf_input_bytes));
    defer alloc.free(bytes);
    var parsed = try pdf.reader.Reader.init(alloc, bytes);
    defer parsed.deinit();
    const plan = try pdf.prepareAdmittedPageRenderPlan(&parsed, .{
        .page_number = 1,
        .preferred_width = if (dimension == 0) null else @intCast(dimension),
        .preferred_height = if (dimension == 0) null else @intCast(dimension),
        .resolution_policy = if (dimension == 0) .requested_dpi else .model_input,
    }, .{ .max_inflight_bytes = 256 * 1024 * 1024 }, .raster);
    const scratch = if (scratch_override > 0) scratch_override else try pdf.estimatePreparedPageRenderWaveScratchBytes(&parsed, &.{plan}, 1, pdf.default_render_bytes_per_pixel_reserve);
    const output = plan.geometry().pixels * 4;
    std.debug.print("render-window geometry={} scratch={d} output={d}\n", .{ plan.geometry(), scratch, output });
    const started = monotonicNowNs();
    var batch = try pdf.renderPreparedPagesRasterBatchAlloc(alloc, &parsed, &.{plan}, .{
        .max_inflight_bytes = scratch,
        .max_retained_raster_bytes = @intCast(output),
        .executor = .{ .ptr = &parsed, .concurrent_capacity = 1, .run_batch_fn = InlineExecutor.run },
        .concurrent_output_allocator = alloc,
        .profile = .ocr,
    });
    defer batch.deinit(alloc);
    if (batch.results[0].failure) |err| return err;
    std.debug.print("render-window bytes={d} quality={s} elapsed_ms={d:.3} scratch_admitted={d} worker_scratch_peak={d}\n", .{ batch.results[0].rendered.?.bytes.len, @tagName(batch.results[0].rendered.?.quality), @as(f64, @floatFromInt(monotonicNowNs() - started)) / std.time.ns_per_ms, batch.peak_admitted_bytes, batch.peak_worker_scratch_bytes });
    if (compare) {
        const defaults = pdf.PageRenderRequest{ .page_number = 1 };
        var reference = try pdf.renderParsedPageRasterAdaptiveWithProfileAlloc(alloc, &parsed, 1, plan.geometry().effective_dpi, defaults.max_pixels, defaults.max_dimension, .ocr);
        defer reference.deinit(alloc);
        const rendered = batch.results[0].rendered.?;
        std.debug.print("render-compare reference_quality={s} pixels_equal={}\nreference_diagnostics={?}\nwindow_diagnostics={?}\n", .{ @tagName(reference.quality), std.mem.eql(u8, reference.bytes, rendered.bytes), reference.diagnostics, rendered.diagnostics });
        if (reference.quality != rendered.quality or !std.mem.eql(u8, reference.bytes, rendered.bytes)) return error.RenderPixelMismatch;
    }
}

fn parseIterations(maybe_value: ?[]const u8, default_value: usize) !usize {
    return if (maybe_value) |value|
        try std.fmt.parseInt(usize, value, 10)
    else
        default_value;
}

fn benchSuite(alloc: std.mem.Allocator, path: []const u8, iterations: usize) !void {
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();

    const bytes = try std.Io.Dir.cwd().readFileAlloc(io_impl.io(), path, alloc, .limited(max_pdf_input_bytes));
    defer alloc.free(bytes);

    const backend = pdf.Backend.native();
    const extract = try timeExtractText(alloc, backend, bytes, iterations);
    printBenchLine("pdf-extract-text", path, iterations, extract.elapsed_ns, bytes.len, extract.total_output_bytes);
    const render = try timeRenderFirstPage(alloc, backend, bytes, iterations);
    printBenchLine("pdf-render-first-page", path, iterations, render.elapsed_ns, bytes.len, render.total_output_bytes);
}

fn benchExtractText(alloc: std.mem.Allocator, path: []const u8, iterations: usize) !void {
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();

    const bytes = try std.Io.Dir.cwd().readFileAlloc(io_impl.io(), path, alloc, .limited(max_pdf_input_bytes));
    defer alloc.free(bytes);

    const backend = pdf.Backend.native();
    const result = try timeExtractText(alloc, backend, bytes, iterations);
    printBenchLine("pdf-extract-text", path, iterations, result.elapsed_ns, bytes.len, result.total_output_bytes);
}

fn benchRenderFirstPage(alloc: std.mem.Allocator, path: []const u8, iterations: usize) !void {
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();

    const bytes = try std.Io.Dir.cwd().readFileAlloc(io_impl.io(), path, alloc, .limited(max_pdf_input_bytes));
    defer alloc.free(bytes);

    const backend = pdf.Backend.native();
    const result = try timeRenderFirstPage(alloc, backend, bytes, iterations);
    printBenchLine("pdf-render-first-page", path, iterations, result.elapsed_ns, bytes.len, result.total_output_bytes);
}

fn renderAllPages(alloc: std.mem.Allocator, path: []const u8, dpi: u16) !void {
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io_impl.io(), path, alloc, .limited(max_pdf_input_bytes));
    defer alloc.free(bytes);
    var parsed = try pdf.reader.Reader.init(alloc, bytes);
    defer parsed.deinit();
    var total_output_bytes: usize = 0;
    const start_ns = monotonicNowNs();
    var page_number: usize = 1;
    while (page_number <= 100_000) : (page_number += 1) {
        const png = pdf.renderParsedPagePngAdaptiveAlloc(alloc, &parsed, page_number, dpi, 16_000_000, 4096) catch |err| switch (err) {
            error.InvalidPageNumber => break,
            else => return err,
        };
        total_output_bytes += png.png.len;
        alloc.free(png.png);
    }
    const page_count = page_number - 1;
    if (page_count == 0) return error.EmptyPdfPageTree;
    printBenchLine("pdf-render-pages", path, page_count, monotonicNowNs() - start_ns, bytes.len, total_output_bytes);
}
/// One-shot text dump for external scoring harnesses: no warmup, no timing
/// loop, output written to a file instead of stderr. Deliberately stricter
/// than `Backend.extractText` / `Reader.extractPlainTextAlloc`, whose per-page
/// `catch`/`continue` (reader.zig) silently drops pages that fail extraction;
/// here the first per-page error propagates so a corrupt page surfaces as a
/// nonzero exit and no output file instead of silently missing text. Uses the
/// production page-text/region API, with no OCR or raster rendering.
fn dumpExtraction(alloc: std.mem.Allocator, path: []const u8, output_path: []const u8, policy: pdf.reader.TextExtractionPolicy, structured: bool) !void {
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io_impl.io(), path, alloc, .limited(max_pdf_input_bytes));
    defer alloc.free(bytes);
    var parsed = try pdf.reader.Reader.init(alloc, bytes);
    defer parsed.deinit();
    parsed.text_extraction_policy = policy;
    const page_count = try parsed.pageCount();
    var out: std.Io.Writer.Allocating = .init(alloc);
    defer out.deinit();
    if (structured) {
        try out.writer.writeAll("{\"policy\":");
        try std.json.Stringify.value(policy, .{}, &out.writer);
        try out.writer.writeAll(",\"pages\":[");
    }
    for (1..page_count + 1) |page_num| {
        var analysis = try parsed.extractPageTextAnalysisAlloc(page_num);
        defer analysis.deinit(alloc);
        if (structured) {
            if (page_num > 1) try out.writer.writeByte(',');
            try dumpPageAnalysis(alloc, &out.writer, page_num, &analysis);
        } else try out.writer.writeAll(analysis.text);
    }
    if (structured) try out.writer.writeAll("]}\n");
    try std.Io.Dir.cwd().writeFile(io_impl.io(), .{ .sub_path = output_path, .data = out.written() });
}

fn dumpPageAnalysis(alloc: std.mem.Allocator, writer: *std.Io.Writer, page_num: usize, analysis: *const pdf.reader.PageTextAnalysis) !void {
    const blocks = try pdf.text_structure.blocksFromAnalysisAlloc(alloc, analysis.text, analysis.runs, analysis.semantic_spans, .{});
    defer alloc.free(blocks);
    try writer.writeAll("{\"page\":");
    try std.json.Stringify.value(page_num, .{}, writer);
    try writer.writeAll(",\"text\":");
    try std.json.Stringify.value(analysis.text, .{}, writer);
    try writer.writeAll(",\"diagnostics\":");
    try std.json.Stringify.value(analysis.diagnostics, .{}, writer);
    try writer.writeAll(",\"outline_fallback\":");
    try std.json.Stringify.value(analysis.outline_fallback, .{}, writer);
    try writer.writeAll(",\"has_nontext_visual\":");
    try std.json.Stringify.value(analysis.has_nontext_visual, .{}, writer);
    try writer.writeAll(",\"has_unrendered_annotations\":");
    try std.json.Stringify.value(analysis.has_unrendered_annotations, .{}, writer);
    try writer.writeAll(",\"blocks\":");
    try std.json.Stringify.value(blocks, .{}, writer);
    try writer.writeAll(",\"semantic_spans\":");
    try std.json.Stringify.value(analysis.semantic_spans, .{}, writer);
    try writer.writeAll(",\"runs\":[");
    for (analysis.runs, 0..) |run, index| {
        if (index > 0) try writer.writeByte(',');
        const box = run.bounds();
        try std.json.Stringify.value(.{
            .text = run.text,
            .span = run.output_span,
            .semantic_span_index = if (run.semantic_span_index == std.math.maxInt(usize)) null else @as(?usize, run.semantic_span_index),
            .raw_text = run.raw_text,
            .render_mode = run.render_mode,
            .fill_alpha = run.alpha,
            .stroke_alpha = run.stroke_alpha,
            .group_alpha = run.group_alpha,
            .ancestor_groups_visible = run.ancestor_groups_visible,
            .bbox = if (box) |b| @as(?[4]f64, .{ b.min_x, b.min_y, b.max_x, b.max_y }) else null,
            .font_size = @abs(run.font_size) * @sqrt(run.c * run.c + run.d * run.d),
            .source_font_size = run.font_size,
            .bold = run.bold,
            .italic = run.italic,
            .paint_order = run.paint_order,
        }, .{}, writer);
    }
    try writer.writeAll("]}");
}

fn timeExtractText(
    alloc: std.mem.Allocator,
    backend: pdf.Backend,
    bytes: []const u8,
    iterations: usize,
) !PdfBenchResult {
    const warmup = try backend.extractText(alloc, bytes);
    alloc.free(warmup);

    const start_ns = monotonicNowNs();
    var total_output_bytes: usize = 0;
    for (0..iterations) |_| {
        const text = try backend.extractText(alloc, bytes);
        total_output_bytes += text.len;
        alloc.free(text);
    }
    return .{
        .elapsed_ns = monotonicNowNs() - start_ns,
        .total_output_bytes = total_output_bytes,
    };
}

fn timeRenderFirstPage(
    alloc: std.mem.Allocator,
    backend: pdf.Backend,
    bytes: []const u8,
    iterations: usize,
) !PdfBenchResult {
    const warmup = try backend.renderFirstPagePng(alloc, bytes);
    alloc.free(warmup);

    const start_ns = monotonicNowNs();
    var total_output_bytes: usize = 0;
    for (0..iterations) |_| {
        const png = try backend.renderFirstPagePng(alloc, bytes);
        total_output_bytes += png.len;
        alloc.free(png);
    }
    return .{
        .elapsed_ns = monotonicNowNs() - start_ns,
        .total_output_bytes = total_output_bytes,
    };
}

fn printBenchLine(
    label: []const u8,
    path: []const u8,
    iterations: usize,
    elapsed_ns: u64,
    bytes_per_iter: usize,
    total_output_bytes: usize,
) void {
    std.debug.print(
        "{s} fixture={s} iterations={d} total_ns={d} ns_per_iter={d} input_bytes_per_sec={d} output_bytes_per_sec={d}\n",
        .{
            label,
            path,
            iterations,
            elapsed_ns,
            nsPerIter(elapsed_ns, iterations),
            ratePerSecond(bytes_per_iter * iterations, elapsed_ns),
            ratePerSecond(total_output_bytes, elapsed_ns),
        },
    );
}

fn nsPerIter(elapsed_ns: u64, iterations: usize) u64 {
    return if (iterations == 0) 0 else elapsed_ns / iterations;
}

fn ratePerSecond(units: usize, elapsed_ns: u64) u64 {
    if (elapsed_ns == 0) return 0;
    return @intCast((@as(u128, units) * std.time.ns_per_s) / elapsed_ns);
}

fn monotonicNowNs() u64 {
    const clock_id: std.posix.clockid_t = switch (builtin.os.tag) {
        .driverkit, .ios, .maccatalyst, .macos, .tvos, .visionos, .watchos => std.posix.CLOCK.UPTIME_RAW,
        else => std.posix.CLOCK.MONOTONIC,
    };
    var ts: std.posix.timespec = undefined;
    switch (std.posix.errno(std.posix.system.clock_gettime(clock_id, &ts))) {
        .SUCCESS => return @intCast(@as(u128, @intCast(ts.sec)) * std.time.ns_per_s + @as(u128, @intCast(ts.nsec))),
        else => return 0,
    }
}

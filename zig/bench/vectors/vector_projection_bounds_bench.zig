// Copyright 2026 Antfly, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

const std = @import("std");
const vector = @import("antfly_vector").vector;
const vector_block = @import("antfly_vector_index").vector_block;
const platform_time = @import("antfly_platform").time;

const Config = struct {
    vectors: usize = 4096,
    dims: usize = 768,
    samples: usize = 20,
};

fn baselineEncodeFloat16(source: []const f32, out: []f16) f32 {
    var max_abs: f32 = 0;
    for (source) |value| max_abs = @max(max_abs, @abs(value));
    const candidate_scale = if (max_abs > 65_000) max_abs / 65_000 else 1;
    for (source, out) |value, *encoded| encoded.* = @floatCast(value / candidate_scale);
    return candidate_scale;
}

fn parseArgs(proc_args: std.process.Args) !Config {
    var cfg: Config = .{};
    var args = std.process.Args.Iterator.init(proc_args);
    _ = args.skip();
    while (args.next()) |arg| {
        const value = args.next() orelse return error.InvalidArgument;
        const parsed = try std.fmt.parseInt(usize, value, 10);
        if (std.mem.eql(u8, arg, "--vectors")) cfg.vectors = parsed else if (std.mem.eql(u8, arg, "--dims")) cfg.dims = parsed else if (std.mem.eql(u8, arg, "--samples")) cfg.samples = parsed else return error.InvalidArgument;
    }
    if (cfg.vectors == 0 or cfg.dims == 0 or cfg.samples == 0) return error.InvalidArgument;
    return cfg;
}

/// Count the exact reads that a posting-local fp16 certificate could eliminate.
/// This analysis reads every source vector to validate the bound. It measures
/// the potential page footprint, excluding I/O for fetching the certificates.
fn inspectRetained(init: std.process.Init, plan_path: []const u8, packed_path: []const u8) !void {
    const Row = struct { id: u64, file: usize, offset: u64, packed_offset: u64 };
    const Query = struct { ordinal: usize, vector: [768]f32, rows: []Row };
    const Plan = struct { queries: []Query };
    const Range = struct { exact: f32, lower: f64, upper: f64 };
    const Page = struct { file: usize, page: u64 };
    const alloc = init.arena.allocator();
    const packed_file = try std.Io.Dir.cwd().openFile(init.io, packed_path, .{});
    defer packed_file.close(init.io);
    const raw = try std.Io.Dir.cwd().readFileAlloc(init.io, plan_path, alloc, .limited(64 * 1024 * 1024));
    const plan = try std.json.parseFromSliceLeaky(Plan, alloc, raw, .{ .ignore_unknown_fields = true });
    var all_pages = std.AutoHashMap(Page, void).init(alloc);
    var selected_pages = std.AutoHashMap(Page, void).init(alloc);
    // Model a separate flat projection file using the captured packed row
    // order. Each record contains fp16 coordinates and three float32 fields.
    const projection_stride = 768 * @sizeOf(f16) + 3 * @sizeOf(f32);
    var projection_pages = std.AutoHashMap(u64, void).init(alloc);
    var candidates: usize = 0;
    var kept: usize = 0;
    for (plan.queries) |q| {
        if (q.rows.len == 0) return error.EmptyShortlist;
        const k = @min(100, q.rows.len);
        const measure = vector.norm(&q.vector);
        const norm_upper = vector.projectionQueryNormUpper(&q.vector);
        const ranges = try alloc.alloc(Range, q.rows.len);
        const upper = try alloc.alloc(f64, q.rows.len);
        const exact = try alloc.alloc(f32, q.rows.len);
        for (q.rows, ranges, upper, exact) |r, *range, *u, *d| {
            var bytes: [768 * 4]u8 = undefined;
            if (try packed_file.readPositionalAll(init.io, &bytes, r.packed_offset) != bytes.len) return error.ShortRead;
            var source: [768]f32 = undefined;
            for (&source, 0..) |*x, j| x.* = @bitCast(std.mem.readInt(u32, bytes[4 * j ..][0..4], .little));
            var half: [768]f16 = undefined;
            const enc = try vector_block.encodeVectorIntoWithStats(.float16, &source, std.mem.asBytes(&half));
            const bound = vector.certifiedDistanceToQueryF16(&q.vector, measure, norm_upper, &half, enc.scale, enc.quantization.error_norm, enc.quantization.decoded_norm_lower_bound, .cosine);
            d.* = vector.distanceToQuery(&q.vector, measure, &source, .cosine);
            const distance: f64 = bound.distance;
            range.* = .{ .exact = d.*, .lower = distance - bound.error_bound, .upper = distance + bound.error_bound };
            if (!std.math.isFinite(d.*) or !(range.lower <= d.* and d.* <= range.upper)) return error.UnsoundDistanceBound;
            u.* = range.upper;
        }
        std.mem.sort(f64, upper, {}, std.sort.asc(f64));
        std.mem.sort(f32, exact, {}, std.sort.asc(f32));
        var selected: usize = 0;
        for (q.rows, ranges) |r, range| {
            const retain = range.lower <= upper[k - 1];
            // Check every true top-k member, including all ties at the cutoff.
            if (!retain and range.exact <= exact[k - 1]) return error.LostTopKMember;
            selected += @intFromBool(retain);
            if (r.packed_offset % (768 * 4) != 0) return error.UnalignedPackedRow;
            const projection = try std.math.mul(u64, r.packed_offset / (768 * 4), projection_stride);
            const projection_end = try std.math.add(u64, projection, projection_stride - 1);
            for (projection / 4096..projection_end / 4096 + 1) |page| try projection_pages.put(page, {});
            const end = try std.math.add(u64, r.offset, 768 * 4 - 1);
            for (r.offset / 4096..end / 4096 + 1) |page| {
                const key = Page{ .file = r.file, .page = page };
                try all_pages.put(key, {});
                if (retain) try selected_pages.put(key, {});
            }
        }
        std.debug.print("bounded_shortlist ordinal={d} candidates={d} retained={d}\n", .{ q.ordinal, q.rows.len, selected });
        kept += selected;
        candidates += q.rows.len;
    }
    if (candidates == 0) return error.EmptyShortlist;
    std.debug.print("bounded_shortlist_total candidates={d} retained={d} native_pages={d} retained_native_pages={d} flat_projection_pages={d}\n", .{ candidates, kept, all_pages.count(), selected_pages.count(), projection_pages.count() });
}

pub fn main(init: std.process.Init) !void {
    const argv = try init.minimal.args.toSlice(init.arena.allocator());
    const posting = @import("retained_projection.zig");
    if (argv.len > 1 and std.mem.eql(u8, argv[1], "--synthetic-posting-directory")) {
        if (argv.len != 4) return error.InvalidArgument;
        return posting.buildSynthetic(init, argv[2], argv[3]);
    }
    if (argv.len > 1 and std.mem.eql(u8, argv[1], "--build-posting-plane")) {
        if (argv.len != 6) return error.InvalidArgument;
        return posting.build(init, argv[2], argv[3], argv[4], argv[5]);
    }
    if (argv.len > 1 and std.mem.eql(u8, argv[1], "--measure-posting-plane")) {
        if (argv.len != 9) return error.InvalidArgument;
        return posting.measure(init, argv[2], argv[3], argv[4], argv[5], try std.fmt.parseInt(usize, argv[6], 10), std.meta.stringToEnum(posting.Placement, argv[7]) orelse return error.InvalidPlacement, std.meta.stringToEnum(posting.Advice, argv[8]) orelse return error.InvalidAdvice);
    }
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.skip();
    if (args.next()) |arg| if (std.mem.eql(u8, arg, "--retained")) {
        const plan = args.next() orelse return error.InvalidArgument;
        const packed_file = args.next() orelse return error.InvalidArgument;
        if (args.next() != null) return error.InvalidArgument;
        return inspectRetained(init, plan, packed_file);
    };
    const alloc = std.heap.c_allocator;
    const cfg = try parseArgs(init.minimal.args);
    const component_count = try std.math.mul(usize, cfg.vectors, cfg.dims);
    const sources = try alloc.alloc(f32, component_count);
    defer alloc.free(sources);
    const encoded = try alloc.alignedAlloc(f16, .of(f16), component_count);
    defer alloc.free(encoded);
    const baseline = try alloc.alignedAlloc(f16, .of(f16), component_count);
    defer alloc.free(baseline);
    const stats = try alloc.alloc(vector_block.QuantizationStats, cfg.vectors);
    defer alloc.free(stats);
    const scales = try alloc.alloc(f32, cfg.vectors);
    defer alloc.free(scales);
    const residual_stride = try vector_block.exactResidualMaxBytes(cfg.dims);
    const residuals = try alloc.alloc(u8, try std.math.mul(usize, cfg.vectors, residual_stride));
    defer alloc.free(residuals);
    const residual_lens = try alloc.alloc(usize, cfg.vectors);
    defer alloc.free(residual_lens);
    const exact_scratch = try alloc.alloc(f32, cfg.dims);
    defer alloc.free(exact_scratch);
    const query = try alloc.alloc(f32, cfg.dims);
    defer alloc.free(query);

    var state: u64 = 0x9e3779b97f4a7c15;
    for (sources) |*value| {
        state = state *% 6364136223846793005 +% 1442695040888963407;
        value.* = (@as(f32, @floatFromInt(state >> 40)) / 8_388_608.0 - 1.0) * 10;
    }
    for (query) |*value| {
        state = state *% 6364136223846793005 +% 1442695040888963407;
        value.* = (@as(f32, @floatFromInt(state >> 40)) / 8_388_608.0 - 1.0) * 10;
    }

    var baseline_encode_ns: u64 = 0;
    var metadata_encode_ns: u64 = 0;
    var residual_encode_ns: u64 = 0;
    for (0..cfg.samples) |_| {
        var start = platform_time.monotonicNs();
        for (0..cfg.vectors) |i| {
            const offset = i * cfg.dims;
            scales[i] = baselineEncodeFloat16(sources[offset..][0..cfg.dims], baseline[offset..][0..cfg.dims]);
        }
        baseline_encode_ns += platform_time.monotonicNs() - start;
        std.mem.doNotOptimizeAway(baseline.ptr);

        start = platform_time.monotonicNs();
        for (0..cfg.vectors) |i| {
            const offset = i * cfg.dims;
            const result = try vector_block.encodeVectorIntoWithStats(
                .float16,
                sources[offset..][0..cfg.dims],
                std.mem.sliceAsBytes(encoded[offset..][0..cfg.dims]),
            );
            scales[i] = result.scale;
            stats[i] = result.quantization;
        }
        metadata_encode_ns += platform_time.monotonicNs() - start;
        std.mem.doNotOptimizeAway(stats.ptr);

        start = platform_time.monotonicNs();
        for (0..cfg.vectors) |i| {
            const offset = i * cfg.dims;
            residual_lens[i] = try vector_block.encodeExactResidualInto(
                sources[offset..][0..cfg.dims],
                std.mem.sliceAsBytes(encoded[offset..][0..cfg.dims]),
                scales[i],
                residuals[i * residual_stride ..][0..residual_stride],
            );
        }
        residual_encode_ns += platform_time.monotonicNs() - start;
        std.mem.doNotOptimizeAway(residuals.ptr);
    }

    const query_norm = vector.projectionQueryNormUpper(query);
    var legacy_query_ns: u64 = 0;
    var metadata_query_ns: u64 = 0;
    var exact_decode_ns: u64 = 0;
    var checksum: f32 = 0;
    for (0..cfg.samples) |_| {
        var start = platform_time.monotonicNs();
        for (0..cfg.vectors) |i| {
            const offset = i * cfg.dims;
            const bounded = vector.distanceToQueryF16BoundedWithQueryNorm(
                query,
                0,
                query_norm,
                encoded[offset..][0..cfg.dims],
                scales[i],
                .inner_product,
            );
            checksum += bounded.distance + bounded.error_bound;
        }
        legacy_query_ns += platform_time.monotonicNs() - start;
        std.mem.doNotOptimizeAway(checksum);

        start = platform_time.monotonicNs();
        for (0..cfg.vectors) |i| {
            const offset = i * cfg.dims;
            // Compare equally certified paths: deriving reconstruction bounds
            // from the payload versus consuming the persisted metadata used
            // by production. Both include the SIMD arithmetic certificate.
            const bounded = vector.certifiedDistanceToQueryF16(
                query,
                0,
                query_norm,
                encoded[offset..][0..cfg.dims],
                scales[i],
                stats[i].error_norm,
                stats[i].decoded_norm_lower_bound,
                .inner_product,
            );
            checksum += bounded.distance + bounded.error_bound;
        }
        metadata_query_ns += platform_time.monotonicNs() - start;
        std.mem.doNotOptimizeAway(checksum);

        start = platform_time.monotonicNs();
        for (0..cfg.vectors) |i| {
            const offset = i * cfg.dims;
            const decoded = try vector_block.decodeExactResidualInto(
                std.mem.sliceAsBytes(encoded[offset..][0..cfg.dims]),
                cfg.dims,
                scales[i],
                residuals[i * residual_stride ..][0..residual_lens[i]],
                exact_scratch,
            );
            checksum += vector.distanceToQuery(query, 0, decoded, .inner_product);
        }
        exact_decode_ns += platform_time.monotonicNs() - start;
        std.mem.doNotOptimizeAway(checksum);
    }

    var residual_bytes: usize = 0;
    for (residual_lens) |len| residual_bytes += len;
    for (0..cfg.vectors) |i| {
        const offset = i * cfg.dims;
        const decoded = try vector_block.decodeExactResidualInto(
            std.mem.sliceAsBytes(encoded[offset..][0..cfg.dims]),
            cfg.dims,
            scales[i],
            residuals[i * residual_stride ..][0..residual_lens[i]],
            exact_scratch,
        );
        for (sources[offset..][0..cfg.dims], decoded) |expected, found| {
            if (@as(u32, @bitCast(expected)) != @as(u32, @bitCast(found))) return error.ExactResidualMismatch;
        }
    }

    const operations: f64 = @floatFromInt(cfg.vectors * cfg.samples);
    const baseline_encode_per_vector = @as(f64, @floatFromInt(baseline_encode_ns)) / operations;
    const metadata_encode_per_vector = @as(f64, @floatFromInt(metadata_encode_ns)) / operations;
    const residual_encode_per_vector = @as(f64, @floatFromInt(residual_encode_ns)) / operations;
    const legacy_query_per_vector = @as(f64, @floatFromInt(legacy_query_ns)) / operations;
    const metadata_query_per_vector = @as(f64, @floatFromInt(metadata_query_ns)) / operations;
    const exact_decode_per_vector = @as(f64, @floatFromInt(exact_decode_ns)) / operations;
    const residual_bytes_per_vector = @as(f64, @floatFromInt(residual_bytes)) / @as(f64, @floatFromInt(cfg.vectors));
    var stdout_buffer: [1024]u8 = undefined;
    var stdout_writer = std.Io.File.stdout().writer(init.io, &stdout_buffer);
    const out = &stdout_writer.interface;
    try out.print(
        "vector projection bounds vectors={d} dims={d} samples={d}\n" ++
            "encode baseline_ns_per_vector={d:.2} metadata_ns_per_vector={d:.2} ratio={d:.3}\n" ++
            "residual encode_ns_per_vector={d:.2} bytes_per_vector={d:.2} bytes_per_dimension={d:.3}\n" ++
            "query legacy_scan_ns_per_vector={d:.2} metadata_ns_per_vector={d:.2} speedup={d:.3}\n" ++
            "exact residual_decode_and_float32_score_ns_per_vector={d:.2}\n",
        .{
            cfg.vectors,
            cfg.dims,
            cfg.samples,
            baseline_encode_per_vector,
            metadata_encode_per_vector,
            metadata_encode_per_vector / baseline_encode_per_vector,
            residual_encode_per_vector,
            residual_bytes_per_vector,
            residual_bytes_per_vector / @as(f64, @floatFromInt(cfg.dims)),
            legacy_query_per_vector,
            metadata_query_per_vector,
            legacy_query_per_vector / metadata_query_per_vector,
            exact_decode_per_vector,
        },
    );
    try out.flush();
}

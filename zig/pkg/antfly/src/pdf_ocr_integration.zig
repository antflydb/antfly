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
const httpx = @import("httpx");
const readers = @import("antfly_readers");
const asset_producer_runtime = @import("antfly_local_sources").asset_producer_runtime;
const asset_producer = @import("antfly_local_sources").storage_db_enrichment_asset_producer;
const enrichment_runtime = @import("antfly_local_sources").storage_db_enrichment_enrichment_runtime;
const managed_embedder = @import("antfly_local_sources").inference_managed_embedder;
const inference_work = @import("antfly_inference_work");
const inference_types = @import("antfly_inference_types");
const embedder = @import("antfly_local_sources").storage_db_enrichment_embedder;
const document_extraction = @import("antfly_local_sources").storage_db_enrichment_document_extraction;
const template = @import("antfly_local_sources").template;
const fixture = @import("pdf_integration_fixture");

fn verifyEmptyRuledTables(alloc: std.mem.Allocator) !void {
    // Empty form with a footer in the image margin, faint mark, overlaid
    // native text, extra paint, white-out, annotation, a textless form, rotation, split content, and media clipping.
    const source = .{ .data = fixture.empty_ruled_grid_pdf, .content_type = "application/pdf" };
    const Observer = struct {
        alloc: std.mem.Allocator,
        seen: usize = 0,
        mode: document_extraction.OcrMode,
        fn begin(_: *anyopaque, _: document_extraction.StreamInfo) !void {}
        fn end(_: *anyopaque) !void {}
        fn unit(ptr: *anyopaque, u: *document_extraction.Unit) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const empty = self.mode == .auto and (self.seen == 0 or self.seen == 6 or self.seen == 7);
            if ((u.tables_json != null) != empty or !std.mem.eql(u8, std.mem.trim(u8, u.text, &std.ascii.whitespace), if (self.seen == 6 or self.seen == 8) "" else "ID") or
                !std.mem.eql(u8, u.method, if (empty) "pdf_text" else "pdf_ocr_pending")) return error.IntegrationWrongGridRoute;
            if (u.tables_json) |json| {
                const fingerprints = @import("antfly_local_sources").storage_db_enrichment_document_unit_fingerprint;
                const payload = @import("antfly_local_sources").storage_db_enrichment_document_unit_payload;
                const fp = try fingerprints.fingerprintAlloc(self.alloc, u.*);
                defer self.alloc.free(fp);
                if (!fingerprints.isCurrent(fp) or !std.mem.startsWith(u8, fp, "duf7:")) return error.IntegrationWrongGridFingerprint;
                const wire = try payload.encodeAlloc(self.alloc, "fixture", "pages", u.*, fp, "grid.pdf", "application/pdf", .{ .range_id = "r" });
                defer self.alloc.free(wire);
                var saved = try payload.decodeAlloc(self.alloc, wire, .{ .document = "fixture", .producer = "pages", .unit = u.unit_id, .fingerprint = fp });
                defer saved.deinit();
                if (self.seen == 0) {
                    var altered = try std.json.parseFromSlice(std.json.Value, self.alloc, wire, .{});
                    defer altered.deinit();
                    const format = &altered.value.object.getPtr("provenance").?.object.getPtr("format_provenance").?.object;
                    _ = format.orderedRemove("ocr_render_policy");
                    const invalid = try std.json.Stringify.valueAlloc(self.alloc, altered.value, .{});
                    defer self.alloc.free(invalid);
                    try std.testing.expectError(error.InvalidDocumentExtractionManifest, payload.decodeAlloc(self.alloc, invalid, .{ .document = "fixture", .producer = "pages", .unit = u.unit_id, .fingerprint = fp }));
                }
                if (!std.mem.eql(u8, saved.unit.tables_json orelse return error.IntegrationGridLost, json)) return error.IntegrationGridLost;
                var parsed = try std.json.parseFromSlice(std.json.Value, self.alloc, json, .{});
                defer parsed.deinit();
                const grid = parsed.value.array.items[0].object;
                const rotated = self.seen == 7;
                if (grid.contains("region_id") or grid.get("rows").?.integer != @as(i64, if (rotated) 2 else 3) or grid.get("columns").?.integer != @as(i64, if (rotated) 3 else 2) or grid.get("cells").?.array.items.len != 0) return error.IntegrationWrongGridGeometry;
            }
            if (u.tables_json == null) {
                const fingerprints = @import("antfly_local_sources").storage_db_enrichment_document_unit_fingerprint;
                const fp = try fingerprints.fingerprintAlloc(self.alloc, u.*);
                defer self.alloc.free(fp);
                if (!std.mem.startsWith(u8, fp, "duf6:")) return error.IntegrationOrdinaryUnitFingerprintChanged;
            }
            self.seen += 1;
        }
    };
    for ([_]document_extraction.OcrMode{ .auto, .always }) |mode| {
        const config = document_extraction.Config{ .ocr_enabled = true, .ocr_mode = mode };
        var observer = Observer{ .alloc = alloc, .mode = mode };
        var result = try document_extraction.extractDownloadedAlloc(alloc, source, "grid.pdf", config);
        defer result.deinit(alloc);
        for (result.units) |*u| try Observer.unit(&observer, u);
        if (observer.seen != 10) return error.IntegrationWrongGridPageCount;
        observer.seen = 0;
        try document_extraction.extractDownloadedStreaming(alloc, source, "grid.pdf", config, .{ .ptr = &observer, .on_begin = Observer.begin, .on_unit = Observer.unit, .on_end = Observer.end });
        if (observer.seen != 10) return error.IntegrationWrongGridPageCount;
        if (mode == .auto) {
            const client = @import("antfly_local_sources").storage_db_enrichment_document_extraction_client;
            observer.seen = 0;
            try client.extractDownloadedStreaming(alloc, source, "grid.pdf", "{\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"fixture\"}}}", "{}", .{ .ptr = &observer, .on_begin = Observer.begin, .on_unit = Observer.unit, .on_end = Observer.end });
            if (observer.seen != 10) return error.IntegrationWrongGridPageCount;
        }
    }
}

fn verifyIncrementalXref(alloc: std.mem.Allocator) !void {
    const source = .{ .data = fixture.incremental_xref_pdf, .content_type = "application/pdf" };
    const Collector = struct {
        seen: usize = 0,
        fn begin(_: *anyopaque, _: document_extraction.StreamInfo) !void {}
        fn end(_: *anyopaque) !void {}
        fn unit(ptr: *anyopaque, u: *document_extraction.Unit) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (!std.mem.eql(u8, std.mem.trim(u8, u.text, &std.ascii.whitespace), "CURRENT")) return error.UnexpectedRevisionText;
            const diagnostics = u.native_text_diagnostics orelse return error.MissingDiagnostics;
            const glyphs = diagnostics.glyph_mappings orelse return error.MissingGlyphMappings;
            if (glyphs.fallback != 7 or glyphs.direct != 0 or glyphs.unresolved != 0) return error.UnexpectedGlyphMappings;
            self.seen += 1;
        }
    };
    var observer = Collector{};
    var result = try document_extraction.extractDownloadedAlloc(alloc, source, "incremental.pdf", .{});
    defer result.deinit(alloc);
    for (result.units) |*u| try Collector.unit(&observer, u);
    if (observer.seen != 1) return error.UnexpectedPageCount;
    observer.seen = 0;
    try document_extraction.extractDownloadedStreaming(alloc, source, "incremental.pdf", .{}, .{ .ptr = &observer, .on_begin = Collector.begin, .on_end = Collector.end, .on_unit = Collector.unit });
    if (observer.seen != 1) return error.UnexpectedPageCount;
}

// Exercise a full-page alternate on an inherited /Rotate, with the real
// coordinator, renderer, PNG transport and review-only candidate writer.
const ReviewCase = enum { candidate, conflicting, stale_geometry };

fn verifyRotatedReview(alloc: std.mem.Allocator, bytes: []const u8, saved: document_extraction.Unit, primary: []const u8, alternate: []const u8, dpi: u16, expected: ReviewCase) !void {
    const Reader = struct {
        calls: usize = 0,
        width: u32,
        height: u32,
        model: []const u8,
        response: []const u8,

        fn read(ptr: *anyopaque, a: std.mem.Allocator, req: asset_producer.Request) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            if (req.media.len != 1 or std.mem.indexOf(u8, req.config_json, self.model) == null or std.mem.indexOf(u8, req.config_json, "grounding") != null) return error.WrongRecoveryRequest;
            const png = req.media[0].bytes;
            if (png.len < 24 or !std.mem.startsWith(u8, png, "\x89PNG") or std.mem.readInt(u32, png[16..20], .big) != self.width or std.mem.readInt(u32, png[20..24], .big) != self.height) return error.WrongRecoveryDimensions;
            return a.dupe(u8, self.response);
        }

        fn memory(_: *anyopaque, _: std.mem.Allocator, _: []const asset_producer.Request) !inference_work.InvocationMemoryPlan {
            return .{ .attachment_transport = .borrowed_binary, .fixed_bytes = 4096, .allocator_limit_bytes = 4096, .max_result_bytes_per_item = 4096, .max_result_bytes = 4096 };
        }
    };
    // The alternate must corroborate any trusted identifiers, even on a
    // rotated page. Limit this replay to the short primary fixture texts.
    if (saved.text.len > 1024) return error.InvalidReviewPage;
    const line = try std.fmt.allocPrint(alloc, "Additional table evidence for review\n{s}", .{if (expected == .conflicting) "ABCD00000013" else saved.text});
    defer alloc.free(line);
    const response = try std.json.Stringify.valueAlloc(alloc, .{.{ .text = line }}, .{});
    defer alloc.free(response);
    var reader = Reader{ .width = saved.ocr_rendered_width.?, .height = saved.ocr_rendered_height.?, .model = alternate, .response = response };
    const producer = asset_producer.Producer{ .ptr = &reader, .vtable = &.{ .produce = Reader.read, .invocation_memory_for_requests = Reader.memory } };
    const recipe = try std.json.Stringify.valueAlloc(alloc, .{ .provider = "antfly", .model = primary, .prompt = "grounding" }, .{});
    defer alloc.free(recipe);
    var unit = saved;
    unit.grounded_page_json = try alloc.dupe(u8, saved.grounded_page_json.?);
    defer alloc.free(unit.grounded_page_json.?);
    unit.extraction_warning = if (saved.extraction_warning) |w| try alloc.dupe(u8, w) else null;
    defer if (unit.extraction_warning) |w| alloc.free(w);
    try enrichment_runtime.runNativePdfReviewIntegration(alloc, bytes, producer, @import("storage/memory_budget.zig").smartResourceBudgets(0).options, .{
        .ocr_enabled = true,
        .ocr_mode = .auto,
        .content_aware = true,
        .pinned_ocr_reader = true,
        .ocr_model = primary,
        .ocr_prompt = "grounding",
        .ocr_executor = .reader,
        .ocr_config_json = recipe,
        .ocr_render_dpi = dpi,
        .ocr_render_resolution = .model_input,
        .ocr_max_rendered_dimension = 1600,
        .ocr_max_rendered_pixels = 2_000_000,
        .ocr_recovery_model = alternate,
        .max_ocr_recovery_regions = 4,
        .pdf_decode_limits = .{ .max_working_set_bytes = 32 * 1024 * 1024, .max_decoded_stream_bytes = 32 * 1024 * 1024 },
    }, &unit);
    if (!std.mem.eql(u8, saved.text, unit.text) or document_extraction.pageTasks(unit).?.ocr != .partial) return error.ChangedPrimary;
    var counts = document_extraction.QualityCounts{};
    counts.record(unit);
    if (counts.summary.needs_review != 1 or counts.summary.retryable_pages != 0) return error.InvalidReviewSelection;
    if (expected == .stale_geometry) {
        if (reader.calls != 0 or unit.ocr_recovery != null or
            !std.mem.eql(u8, unit.extraction_warning orelse "", "; region_recovery=unsupported_geometry; region_calls=0")) return error.MissingGeometryDiagnostic;
        return;
    }
    if (reader.calls != 1 or unit.ocr_recovery == null or unit.ocr_recovery.?.calls != 1 or unit.ocr_recovery.?.route != .quality_retry) {
        std.debug.print("Recovery calls {d}, diagnostic {s}\n", .{ reader.calls, unit.extraction_warning orelse "none" });
        return error.MissingRecoveryInvocation;
    }
    if (expected == .conflicting) {
        if (unit.ocr_recovery.?.outcome != .rejected or !std.mem.eql(u8, unit.grounded_page_json.?, saved.grounded_page_json.?)) return error.UnsafeReviewCandidate;
        return;
    }
    if (unit.ocr_recovery.?.outcome != .review or std.mem.indexOf(u8, unit.grounded_page_json.?, "Additional table evidence") == null) {
        std.debug.print("Recovery outcome {s}, diagnostic {s}\n", .{ @tagName(unit.ocr_recovery.?.outcome), unit.extraction_warning orelse "none" });
        return error.MissingRecoveryCandidate;
    }
}

fn verifyReviewFixtures(alloc: std.mem.Allocator, io: std.Io) !void {
    const pdf = fixture.empty_ruled_grid_pdf;
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(pdf, &digest, .{});
    var hex = std.fmt.bytesToHex(digest, .lower);
    var saved = document_extraction.Unit{
        .unit_id = @constCast("page:8"),
        .unit_type = @constCast("page"),
        .page_number = 8,
        .source_sha256 = &hex,
        .page_bbox = .{ 0, -18, 64, 64 },
        .page_rotation = 90,
        .ocr_rendered_width = 82,
        .ocr_rendered_height = 64,
        .text = @constCast("| partial |"),
        .method = @constCast("ocr_text"),
        .ocr_attempted = true,
        .ocr_used = true,
        .extraction_status = @constCast("completed"),
        .ocr_output_quality = @constCast("{}"),
        .grounded_page_json = @constCast("{\"width\":82,\"height\":64,\"reader\":\"primary\"}"),
    };
    try verifyRotatedReview(alloc, pdf, saved, "primary", "alternate", 72, .candidate);
    saved.native_text_diagnostics = .{ .has_nontext_visual = true };
    saved.text = @constCast("ABCD00000012");
    try verifyRotatedReview(alloc, pdf, saved, "primary", "alternate", 72, .conflicting);
    saved.ocr_rendered_width = 81;
    try verifyRotatedReview(alloc, pdf, saved, "primary", "alternate", 72, .stale_geometry);
    const path = std.c.getenv("ANTFLY_TEST_ROTATED_REVIEW") orelse return;
    const input = try std.Io.Dir.cwd().readFileAlloc(io, std.mem.span(path), alloc, .limited(16 * 1024 * 1024));
    defer alloc.free(input);
    const Row = struct { pdf: []const u8, unit: document_extraction.Unit, primary: []const u8, alternate: []const u8 };
    var rows = try std.json.parseFromSlice([]const Row, alloc, input, .{});
    defer rows.deinit();
    if (rows.value.len == 0) return error.MissingReviewFixtures;
    for (rows.value) |row| {
        const bytes = try std.Io.Dir.cwd().readFileAlloc(io, row.pdf, alloc, .limited(64 * 1024 * 1024));
        defer alloc.free(bytes);
        try verifyRotatedReview(alloc, bytes, row.unit, row.primary, row.alternate, 150, .candidate);
    }
    std.debug.print("Verified {d} rotated review fixtures\n", .{rows.value.len});
}

fn verifyPageOverlap(alloc: std.mem.Allocator, io: std.Io, pinned: bool) !void {
    const Fake = struct {
        pinned: bool,
        calls: std.atomic.Value(u32) = .init(0),
        started: std.atomic.Value(bool) = .init(false),
        recovery: std.atomic.Value(bool) = .init(false),

        fn produce(_: *anyopaque, _: std.mem.Allocator, _: asset_producer.Request) ![]u8 {
            return error.UnexpectedSerialCall;
        }
        fn single(_: *anyopaque, _: std.mem.Allocator, _: asset_producer.Request, _: asset_producer.InvocationContext) ![]u8 {
            return error.UnexpectedSerialCall;
        }
        fn caps(ptr: *anyopaque, _: std.mem.Allocator, _: []const asset_producer.Request, _: asset_producer.InvocationContext) !?inference_work.InferenceCapabilities {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{ .model_revision = if (self.pinned) @as([32]u8, @splat(1)) else null, .model_revision_pinning = self.pinned, .task = .read, .input_modalities = .{ .image = true }, .input_granularity = .page, .output = .read_result, .borrowed_attachments = true, .borrowed_rasters = true };
        }
        fn memory(_: *anyopaque, _: std.mem.Allocator, _: []const asset_producer.Request, _: asset_producer.InvocationContext) !inference_work.InvocationMemoryPlan {
            return .{ .attachment_transport = .borrowed_binary, .fixed_bytes = 131072, .allocator_limit_bytes = 65536, .max_result_bytes_per_item = 4096, .max_result_bytes = 4096 };
        }
        fn available(_: *anyopaque, _: std.mem.Allocator, _: []const asset_producer.Request, _: asset_producer.InvocationContext) !bool {
            return true;
        }
        fn batch(ptr: *anyopaque, a: std.mem.Allocator, requests: []const asset_producer.Request, rasters: []const @import("antfly_image").BorrowedRasterAttachment, ctx: asset_producer.InvocationContext) !asset_producer.ProducedBatch {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (requests.len != 1 or rasters.len != 1) return error.InvalidBatch;
            const r = requests[0];
            // Only the first page can need recovery, and the owner must
            // consume the prepared second result without dispatching it again.
            const alternate = std.mem.indexOf(u8, r.config_json, "test/recovery") != null;
            if (alternate and r.page_number != 1) return error.UnexpectedRecoveryPage;
            if (alternate or r.page_number == 2) {
                if (alternate) self.recovery.store(true, .release) else self.started.store(true, .release);
                const until = @import("antfly_platform").time.monotonicNs() + 10 * std.time.ns_per_s;
                while (!self.recovery.load(.acquire) or !self.started.load(.acquire)) {
                    try ctx.check();
                    if (@import("antfly_platform").time.monotonicNs() >= until) return error.MissingOverlap;
                    @import("antfly_platform").time.yieldNow();
                }
            }
            _ = self.calls.fetchAdd(1, .monotonic);
            const items = try a.alloc(asset_producer.ProducedItem, 1);
            errdefer a.free(items);
            items[0] = .{ .identity = .{ .item_id = r.item_id, .source_fingerprint = r.source_fingerprint, .page_number = r.page_number }, .result = if (!alternate and r.page_number == 1) .{ .item_error = .{ .cause = error.ReadOutputTruncated } } else .{ .value = try a.dupe(u8, "[{\"text\":\"Invoice reference 12345 and total USD 42.00. This is the complete readable document text needed for the review regression.\"}]") } };
            return .{ .items = items, .execution = inference_work.ExecutionReport.serial(1), .executed_model_revision = if (self.pinned) @as([32]u8, @splat(1)) else null, .executed_selector = !self.pinned };
        }
    };
    var fake: Fake = .{ .pinned = pinned };
    const producer: asset_producer.Producer = .{ .ptr = &fake, .vtable = &.{ .produce = Fake.produce, .produce_with_context = Fake.single, .foreground_bounded = true, .reports_selector = true, .produce_borrowed_raster_batch_reported_with_context = Fake.batch, .borrowed_raster_batch_available_with_context = Fake.available, .capabilities_for_requests_with_context = Fake.caps, .invocation_memory_for_requests_with_context = Fake.memory } };
    try enrichment_runtime.runNativePageOverlapIntegration(alloc, io, fixture.two_page_pdf, producer);
    if (!fake.recovery.load(.acquire) or !fake.started.load(.acquire) or fake.calls.load(.acquire) != 3)
        return error.IntegrationPageOverlapFailed;
}

pub fn main(init: std.process.Init) !void {
    var gpa: std.heap.SafeAllocator = .init(std.heap.page_allocator, .{});
    defer std.debug.assert(gpa.deinit() == 0);
    const alloc = gpa.allocator();
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var client = httpx.Client.initWithConfig(alloc, io_impl.io(), .{ .keep_alive = false });
    defer client.deinit();

    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, alloc);
    defer args.deinit();
    _ = args.next();
    if (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--qualify-apple")) {
            var runtime = asset_producer_runtime.Runtime.init(alloc, &client);
            defer runtime.deinit();
            return enrichment_runtime.runApplePdfOcrGroundingIntegration(alloc, fixture.reader_two_lines_scanned_pdf, runtime.producer(), @import("storage/memory_budget.zig").smartResourceBudgets(0).options);
        }
        if (!std.mem.eql(u8, arg, "--qualify-real")) return error.InvalidIntegrationArgument;
        return try runRealModelQualification(alloc, &client);
    }

    try verifyEmptyRuledTables(alloc);
    try verifyReviewFixtures(alloc, io_impl.io());
    try verifyIncrementalXref(alloc);
    const LocalReaderBoundary = struct {
        read_calls: std.atomic.Value(usize) = .init(0),
        generator_calls: usize = 0,
        embed_calls: usize = 0,
        revisioned: bool = false,
        exercise_overlap: bool = false,
        webp_only: bool = false,
        prefetch_entered: std.atomic.Value(usize) = .init(0),
        detector_entered: std.atomic.Value(usize) = .init(0),
        const detector = "integration/detector";

        fn provider(self: *@This()) managed_embedder.AntflyProvider {
            return .{
                .ptr = self,
                .owns_invocation_admission = true,
                .embed_dense_texts = embedDense,
                .embed_sparse_texts = embedSparse,
                .embed_dense_parts = embedParts,
                .read_encoded_images = readEncodedImages,
                .read_encoded_images_reported = readEncodedImagesReported,
                .checks_reader_publication = true,
                .read_encoded_images_reported_with_context = readEncodedImagesReportedWithContext,
                .model_capabilities_with_context = modelCapabilitiesWithContext,
                .generate_messages_with_attachments = generateMessagesWithAttachments,
                .model_capabilities = modelCapabilities,
            };
        }

        fn modelCapabilitiesWithContext(ptr: *anyopaque, result_alloc: std.mem.Allocator, model: []const u8, task: inference_work.Task, context: managed_embedder.RequestContext) !inference_work.InferenceCapabilities {
            try context.check();
            return modelCapabilities(ptr, result_alloc, model, task);
        }
        fn readEncodedImagesReportedWithContext(ptr: *anyopaque, result_alloc: std.mem.Allocator, model: []const u8, request: readers.EncodedRequest, context: managed_embedder.RequestContext) !readers.BatchResult {
            try context.check();
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.exercise_overlap) {
                const actual: [32]u8 = @splat(if (request.task == .detect) 2 else 1);
                if (self.revisioned) {
                    if (!std.meta.eql(context.expected_reader_publication orelse return error.MissingReaderGuard, actual)) return error.ModelArtifactsChanging;
                } else if (context.expected_reader_publication != null) return error.UnexpectedReaderGuard;
                if (request.task == .detect) {
                    _ = self.detector_entered.fetchAdd(1, .acq_rel);
                } else {
                    _ = self.prefetch_entered.fetchAdd(1, .acq_rel);
                }
                const deadline = @import("antfly_platform").time.monotonicNs() + 10 * std.time.ns_per_s;
                // One slot must reach the primary while the other is still
                // detecting. A serial refill or stand-alone reader cannot pass.
                while (self.prefetch_entered.load(.acquire) < @as(usize, if (request.task == .detect) 1 else 2) or self.detector_entered.load(.acquire) == 0) {
                    try context.check();
                    if (@import("antfly_platform").time.monotonicNs() >= deadline) return error.IntegrationPrefetchNotOverlapped;
                    @import("antfly_platform").time.yieldNow();
                }
            }
            return readEncodedImagesReported(ptr, result_alloc, model, request);
        }

        fn modelCapabilities(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            model: []const u8,
            task: inference_work.Task,
        ) !inference_work.InferenceCapabilities {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{
                .model_revision = if (self.revisioned) @as([32]u8, @splat(if (std.mem.eql(u8, model, detector)) 2 else 1)) else null,
                .model_revision_pinning = self.revisioned,
                .task = task,
                .input_modalities = switch (task) {
                    .read => .{ .image = true },
                    .generate => .{ .text = true, .image = true },
                    .embed => .{ .text = true, .image = true },
                    else => return error.UnexpectedIntegrationRoute,
                },
                .accepted_mime_types = .{
                    .text_plain = task != .read,
                    .image_png = !self.webp_only,
                    .image_webp = self.webp_only,
                    .image_jpeg = true,
                },
                .input_granularity = .page,
                .batch = .{
                    .mode = if (task == .generate) .serial_compatibility else .native,
                    .preferred_items = 2,
                    .max_items = 8,
                    .max_encoded_media_bytes = 64 * 1024 * 1024,
                    .max_decoded_pixels = 80_000_000,
                    .max_media_parts_per_item = 1,
                    .per_item_failures = true,
                },
                .output = switch (task) {
                    .read => .read_result,
                    .generate => .generated_text,
                    .embed => .embedding,
                    else => return error.UnexpectedIntegrationRoute,
                },
                .result_cardinality = .one_per_item,
                .prompt_policy = .explicit,
                .borrowed_attachments = true,
            };
        }

        fn embedDense(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.UnexpectedIntegrationRoute;
        }

        fn embedSparse(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) ![]embedder.SparseEmbedding {
            return error.UnexpectedIntegrationRoute;
        }

        fn embedParts(
            ptr: *anyopaque,
            result_alloc: std.mem.Allocator,
            model: []const u8,
            parts: []const template.ContentPart,
        ) ![][]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.embed_calls += 1;
            if (!std.mem.eql(u8, model, "clipclap-integration") or parts.len != 2)
                return error.InvalidIntegrationEmbeddingBatch;
            const vectors = try result_alloc.alloc([]f32, parts.len);
            var initialized: usize = 0;
            errdefer {
                for (vectors[0..initialized]) |vector| result_alloc.free(vector);
                result_alloc.free(vectors);
            }
            for (parts, vectors, 0..) |part, *vector, i| {
                if (part != .binary or !std.mem.eql(u8, part.binary.mime_type, "image/png"))
                    return error.InvalidIntegrationEmbeddingInput;
                vector.* = try result_alloc.dupe(f32, &.{ @as(f32, @floatFromInt(i + 1)), 0.5 });
                initialized += 1;
            }
            return vectors;
        }

        fn generateMessagesWithAttachments(
            ptr: *anyopaque,
            result_alloc: std.mem.Allocator,
            model: []const u8,
            _: []const inference_types.ChatMessage,
            attachments: []const inference_work.Attachment,
        ) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.generator_calls += 1;
            if (!std.mem.eql(u8, model, "gemma4-integration") or attachments.len != 1)
                return error.InvalidIntegrationGeneratorInput;
            try attachments[0].validate();
            if (!std.mem.eql(u8, attachments[0].content_type, "image/png"))
                return error.InvalidIntegrationGeneratorInput;
            return try result_alloc.dupe(u8, "generated page OCR");
        }

        fn readEncodedImages(
            ptr: *anyopaque,
            result_alloc: std.mem.Allocator,
            model: []const u8,
            request: readers.EncodedRequest,
        ) ![]readers.Result {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.read_calls.fetchAdd(1, .monotonic);
            const detecting = request.task == .detect;
            if (detecting != std.mem.eql(u8, model, detector)) return error.InvalidIntegrationDetectorModel;
            if (!detecting and !std.mem.eql(u8, model, "multistage-integration") and
                !std.mem.eql(u8, model, "integration/multistage-integration"))
                return error.InvalidIntegrationReaderModel;
            if (request.images.len == 0 or request.images.len > 8 or
                (if (detecting) request.prompt != null else !std.mem.eql(u8, request.prompt orelse "", "<OCR>")))
                return error.InvalidIntegrationReaderBatch;
            for (request.images) |image| {
                if (self.webp_only) {
                    if (!std.mem.eql(u8, image.mime_type, "image/webp") or image.bytes.len < 25 or !std.mem.eql(u8, image.bytes[8..16], "WEBPVP8L") or image.bytes[20] != 0x2f)
                        return error.InvalidIntegrationReaderImage;
                } else if (!std.mem.eql(u8, image.mime_type, "image/png") or image.bytes.len < 24 or !std.mem.eql(u8, image.bytes[0..8], "\x89PNG\r\n\x1a\n"))
                    return error.InvalidIntegrationReaderImage;
            }
            const results = try result_alloc.alloc(readers.Result, request.images.len);
            var initialized: usize = 0;
            errdefer {
                for (results[0..initialized]) |*result| readers.deinitResult(result_alloc, result);
                result_alloc.free(results);
            }
            for (request.images, results) |image, *result| {
                const dimensions = if (self.webp_only) std.mem.readInt(u32, image.bytes[21..25], .little) else 0;
                const width = if (self.webp_only) 1 + (dimensions & 0x3fff) else std.mem.readInt(u32, image.bytes[16..20], .big);
                const height = if (self.webp_only) 1 + ((dimensions >> 14) & 0x3fff) else std.mem.readInt(u32, image.bytes[20..24], .big);
                if (width < 20 or height < 20) return error.InvalidIntegrationReaderImage;
                const text = try result_alloc.dupe(
                    u8,
                    if (detecting) "" else "First line: native document reading.\nSecond line: invoice total 123.45.",
                );
                errdefer result_alloc.free(text);
                const regions = try readers.cloneRegions(result_alloc, if (detecting) &.{
                    .{ .text = "", .bbox = .{ 3, 4, 12, 16 }, .coordinate_space = "image_pixels_top_left", .confidence = 0.98 },
                } else &.{
                    .{ .text = "First line: native document reading.", .bbox = .{ @floatFromInt(width / 20), @floatFromInt(height / 10), @floatFromInt(width - width / 20), @floatFromInt(height / 5 * 2) }, .coordinate_space = "image_pixels_top_left" },
                    .{ .text = "Second line: invoice total 123.45.", .bbox = .{ @floatFromInt(width / 20), @floatFromInt(height - height / 5 * 2), @floatFromInt(width - width / 20), @floatFromInt(height - height / 10) }, .coordinate_space = "image_pixels_top_left" },
                });
                errdefer readers.freeRegions(result_alloc, regions);
                const item_id = if (image.item_id.len > 0) try result_alloc.dupe(u8, image.item_id) else "";
                errdefer if (item_id.len > 0) result_alloc.free(@constCast(item_id));
                const source_fingerprint = if (image.source_fingerprint) |value| try result_alloc.dupe(u8, value) else null;
                errdefer if (source_fingerprint) |value| result_alloc.free(value);
                result.* = .{
                    .text = text,
                    .regions = regions,
                    .item_id = item_id,
                    .source_fingerprint = source_fingerprint,
                    .page_number = image.page_number,
                };
                initialized += 1;
            }
            return results;
        }

        fn readEncodedImagesReported(
            ptr: *anyopaque,
            result_alloc: std.mem.Allocator,
            model: []const u8,
            request: readers.EncodedRequest,
        ) !readers.BatchResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const items = try readEncodedImages(ptr, result_alloc, model, request);
            if (self.read_calls.load(.monotonic) == 3) return .{
                .items = items,
                .execution = .{
                    .requested_items = request.images.len,
                    .serial_items = request.images.len,
                    .fallback_items = request.images.len,
                    .fallback_reason = "integration_fallback",
                },
            };
            return .{
                .items = items,
                .execution = .{
                    .requested_items = request.images.len,
                    .native_batches = 1,
                    .native_items = request.images.len,
                },
            };
        }
    };

    var local = LocalReaderBoundary{};
    var runtime = asset_producer_runtime.Runtime.initWithOptions(
        alloc,
        &client,
        .{ .antfly_provider = local.provider() },
    );
    defer runtime.deinit();
    try enrichment_runtime.runNativePdfOcrCoordinatorIntegration(
        alloc,
        fixture.two_page_pdf,
        runtime.producer(),
    );
    if (local.read_calls.load(.monotonic) != 1) return error.IntegrationReaderWasNotBatched;

    // Exercise the same bounded rendered-page window through the other two
    // task contracts. Gemma remains a generator; ClipClap receives one
    // independently addressable embedding item per rendered page.
    var session = try document_extraction.PdfRenderSession.init(alloc, fixture.two_page_pdf);
    defer session.deinit();
    try session.prepareForBatchRendering();
    var rendered = try session.renderPagesBatchAlloc(alloc, &.{
        .{ .page_number = 1, .max_pixels = 1024 * 1024, .max_output_bytes = 4 * 1024 * 1024 },
        .{ .page_number = 2, .max_pixels = 1024 * 1024, .max_output_bytes = 4 * 1024 * 1024 },
    }, .{
        .max_batch_pages = 2,
        .max_parallel_pages = 1,
        .max_inflight_pixels = 100_000_000,
        .max_inflight_bytes = 512 * 1024 * 1024,
        .max_retained_png_bytes = 8 * 1024 * 1024,
    });
    defer rendered.deinit(alloc);

    const producer = runtime.producer();
    var mixed_reader_media: [9][1]asset_producer.EncodedMedia = undefined;
    var mixed_reader_requests: [9]asset_producer.Request = undefined;
    for (&mixed_reader_requests, 0..) |*request, i| {
        const png = rendered.results[i % rendered.results.len].rendered orelse return error.IntegrationPageRenderFailed;
        mixed_reader_media[i][0] = .{ .bytes = png.encoded, .mime_type = png.mime() };
        request.* = .{
            .producer_type = .reader,
            .config_json = "{\"provider\":\"antfly\",\"model\":\"multistage-integration\"}",
            .source_text = "",
            .source_parts_json = "[{\"type\":\"text\",\"text\":\"<OCR>\"}]",
            .content_type = "text/plain",
            .inline_media_trusted = true,
            .item_id = "mixed-page",
            .source_fingerprint = if (i < 4) "mixed-doc-a" else "mixed-doc-b",
            .page_number = @intCast(i + 1),
            .media = &mixed_reader_media[i],
        };
    }
    var mixed_reader = try producer.produceBatchReported(alloc, &mixed_reader_requests);
    defer mixed_reader.deinit(alloc);
    if (mixed_reader.execution.native_batches != 1 or mixed_reader.execution.native_items != 8 or
        mixed_reader.execution.serial_items != 1 or mixed_reader.execution.fallback_items != 1 or
        mixed_reader.execution.fallback_reason == null or
        !std.mem.eql(u8, mixed_reader.execution.fallback_reason.?, "integration_fallback"))
    {
        return error.InvalidIntegrationMixedReaderExecutionReport;
    }

    var generator_media: [2][1]asset_producer.EncodedMedia = undefined;
    var generator_requests: [2]asset_producer.Request = undefined;
    for (rendered.results, 0..) |page, i| {
        const png = page.rendered orelse return page.failure orelse error.IntegrationPageRenderFailed;
        generator_media[i][0] = .{ .bytes = png.encoded, .mime_type = png.mime() };
        generator_requests[i] = .{
            .producer_type = .generator,
            .config_json = "{\"provider\":\"antfly\",\"model\":\"gemma4-integration\"}",
            .source_text = "",
            .source_parts_json = "[{\"type\":\"text\",\"text\":\"Transcribe exactly\"}]",
            .inline_media_trusted = true,
            .item_id = if (i == 0) "page-1" else "page-2",
            .page_number = @intCast(i + 1),
            .media = &generator_media[i],
        };
    }
    var generated = try producer.produceBatchReported(alloc, &generator_requests);
    defer generated.deinit(alloc);
    if (generated.execution.serial_items != 2 or generated.execution.native_items != 0)
        return error.InvalidIntegrationGeneratorExecutionReport;
    for (generated.items) |item| switch (item.result) {
        .value => |output| if (!std.mem.eql(u8, output, "generated page OCR"))
            return error.InvalidIntegrationGeneratorOutput,
        .item_error => return error.InvalidIntegrationGeneratorOutput,
    };
    if (local.generator_calls != 2) return error.IntegrationGeneratorWasNotInvoked;

    const indexes_json =
        \\{"visual":{"type":"embeddings","field":"body","dimension":2,"embedder":{"provider":"antfly","model":"clipclap-integration","multimodal":true}}}
    ;
    var managed = try managed_embedder.ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(alloc, indexes_json, local.provider());
    defer managed.deinit();
    var page_embeddings = try enrichment_runtime.embedRenderedPdfPageBatch(
        alloc,
        managed.denseInterface(),
        "visual",
        rendered,
        2,
    );
    defer page_embeddings.deinit(alloc);
    if (page_embeddings.results.len != 2 or local.embed_calls != 1)
        return error.IntegrationEmbedderWasNotBatched;
    for (page_embeddings.results, 1..) |page, expected_page| {
        if (page.failure != null or page.vector == null or page.page_number != expected_page)
            return error.InvalidIntegrationEmbeddingOutput;
    }
    try enrichment_runtime.runNativePdfOcrGroundingIntegration(
        alloc,
        fixture.reader_two_lines_scanned_pdf,
        producer,
        @import("storage/memory_budget.zig").smartResourceBudgets(0).options,
    );
    if (local.read_calls.load(.monotonic) != 4) return error.IntegrationGroundingReaderWasNotInvoked;
    // Force WebP through capability discovery, speculative rendering and the
    // encoded reader. The preceding runs cover the PNG-only contract.
    local.webp_only = true;
    local.exercise_overlap = true;
    for ([_]bool{ true, false }) |revisioned| {
        local.revisioned = revisioned;
        local.prefetch_entered.store(0, .release);
        local.detector_entered.store(0, .release);
        const prior = local.read_calls.load(.monotonic);
        const bounded_runtime = try asset_producer_runtime.Runtime.createOwned(alloc, io_impl.io(), .{ .antfly_provider = local.provider() });
        const bounded_producer = bounded_runtime.ownedProducer();
        defer bounded_producer.deinit(alloc);
        try verifyPageOverlap(alloc, io_impl.io(), revisioned);
        try enrichment_runtime.runNativeDocumentPreparationIntegration(alloc, io_impl.io(), fixture.reader_two_lines_scanned_pdf, bounded_producer);
        // Documents two and four share pixels. Reuse only the validated
        // detection, keeping all four independent primary reads.
        if (local.read_calls.load(.monotonic) != prior + 5 or local.prefetch_entered.load(.acquire) != 4 or local.detector_entered.load(.acquire) != 1)
            return error.IntegrationPrefetchRepeatedInference;
    }
}

fn requiredEnv(name: [*:0]const u8) ![]const u8 {
    return if (std.c.getenv(name)) |value| std.mem.span(value) else error.MissingPdfQualificationEnvironment;
}

fn runRealModelQualification(alloc: std.mem.Allocator, client: *httpx.Client) !void {
    const inference_url = try requiredEnv("ANTFLY_PDF_QUALIFICATION_URL");
    const reader_model = try requiredEnv("ANTFLY_PDF_QUALIFICATION_READER_MODEL");
    const generator_model = try requiredEnv("ANTFLY_PDF_QUALIFICATION_GENERATOR_MODEL");
    const embedder_model = try requiredEnv("ANTFLY_PDF_QUALIFICATION_EMBEDDER_MODEL");
    const dims = try std.fmt.parseUnsigned(u32, try requiredEnv("ANTFLY_PDF_QUALIFICATION_EMBED_DIMS"), 10);

    var session = try document_extraction.PdfRenderSession.init(alloc, fixture.two_page_pdf);
    defer session.deinit();
    try session.prepareForBatchRendering();
    var rendered = try session.renderPagesBatchAlloc(alloc, &.{
        .{ .page_number = 1, .max_pixels = 2 * 1024 * 1024, .max_output_bytes = 8 * 1024 * 1024 },
        .{ .page_number = 2, .max_pixels = 2 * 1024 * 1024, .max_output_bytes = 8 * 1024 * 1024 },
    }, .{
        .max_batch_pages = 2,
        .max_parallel_pages = 1,
        .max_inflight_pixels = 100_000_000,
        .max_inflight_bytes = 512 * 1024 * 1024,
        .max_retained_png_bytes = 16 * 1024 * 1024,
    });
    defer rendered.deinit(alloc);

    var runtime = asset_producer_runtime.Runtime.initWithOptions(alloc, client, .{});
    defer runtime.deinit();
    const producer = runtime.producer();
    const reader_config = try std.json.Stringify.valueAlloc(alloc, .{
        .provider = "antfly",
        .model = reader_model,
        .url = inference_url,
        .prompt = "<OCR>",
    }, .{});
    defer alloc.free(reader_config);
    var reader_media: [2][1]asset_producer.EncodedMedia = undefined;
    var reader_requests: [2]asset_producer.Request = undefined;
    for (rendered.results, 0..) |page, i| {
        const png = page.rendered orelse return page.failure orelse error.IntegrationPageRenderFailed;
        reader_media[i][0] = .{ .bytes = png.encoded, .mime_type = png.mime() };
        reader_requests[i] = .{
            .producer_type = .reader,
            .config_json = reader_config,
            .source_text = "",
            .source_parts_json = "[{\"type\":\"text\",\"text\":\"<OCR>\"}]",
            .content_type = "text/plain",
            .inline_media_trusted = true,
            .item_id = if (i == 0) "page-1" else "page-2",
            .page_number = @intCast(i + 1),
            .media = &reader_media[i],
        };
    }
    var read = try producer.produceBatchReported(alloc, &reader_requests);
    defer read.deinit(alloc);
    if (read.items.len != 2) return error.InvalidQualificationReaderCardinality;
    for (read.items) |item| switch (item.result) {
        .value => |value| if (std.mem.trim(u8, value, &std.ascii.whitespace).len == 0)
            return error.EmptyQualificationReaderOutput,
        .item_error => return error.EmptyQualificationReaderOutput,
    };

    const generator_config = try std.json.Stringify.valueAlloc(alloc, .{
        .provider = "antfly",
        .model = generator_model,
        .url = inference_url,
    }, .{});
    defer alloc.free(generator_config);
    var generator_media: [2][1]asset_producer.EncodedMedia = undefined;
    var generator_requests: [2]asset_producer.Request = undefined;
    for (rendered.results, 0..) |page, i| {
        const png = page.rendered orelse return page.failure orelse error.IntegrationPageRenderFailed;
        generator_media[i][0] = .{ .bytes = png.encoded, .mime_type = png.mime() };
        generator_requests[i] = .{
            .producer_type = .generator,
            .config_json = generator_config,
            .source_text = "",
            .source_parts_json = "[{\"type\":\"text\",\"text\":\"Transcribe the page exactly.\"}]",
            .content_type = "text/plain",
            .inline_media_trusted = true,
            .item_id = if (i == 0) "page-1" else "page-2",
            .page_number = @intCast(i + 1),
            .media = &generator_media[i],
        };
    }
    var generated = try producer.produceBatchReported(alloc, &generator_requests);
    defer generated.deinit(alloc);
    if (generated.items.len != 2) return error.InvalidQualificationGeneratorCardinality;
    for (generated.items) |item| switch (item.result) {
        .value => |value| if (std.mem.trim(u8, value, &std.ascii.whitespace).len == 0)
            return error.EmptyQualificationGeneratorOutput,
        .item_error => return error.EmptyQualificationGeneratorOutput,
    };

    const indexes_json = try std.json.Stringify.valueAlloc(alloc, .{
        .visual = .{
            .type = "embeddings",
            .field = "body",
            .dimension = dims,
            .embedder = .{
                .provider = "antfly",
                .model = embedder_model,
                .url = inference_url,
                .multimodal = true,
            },
        },
    }, .{});
    defer alloc.free(indexes_json);
    var managed = try managed_embedder.ManagedEmbedder.initFromIndexesJson(alloc, indexes_json);
    defer managed.deinit();
    var embeddings = try enrichment_runtime.embedRenderedPdfPageBatch(
        alloc,
        managed.denseInterface(),
        "visual",
        rendered,
        dims,
    );
    defer embeddings.deinit(alloc);
    if (embeddings.results.len != 2) return error.InvalidQualificationEmbeddingCardinality;
    for (embeddings.results) |page| {
        if (page.failure != null or page.vector == null or page.vector.?.len != dims)
            return error.InvalidQualificationEmbeddingOutput;
    }
}

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};

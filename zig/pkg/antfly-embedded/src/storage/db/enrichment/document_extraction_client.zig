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

//! Contract-only consumer for the separately compiled media compute unit.

const std = @import("std");
const abi = @import("enrichment_compute_abi");
const error_identity = @import("kernel_error_identity");
const extraction = @import("document_extraction.zig");

const Allocator = std.mem.Allocator;

const Context = struct {
    alloc: Allocator,
    sink: extraction.UnitSink,
    error_relay: error_identity.CallbackErrorRelay = .{},

    fn onBegin(
        ptr: ?*anyopaque,
        content_type: abi.BorrowedBytes,
        route_type: abi.BorrowedBytes,
        unsupported_reason: abi.BorrowedBytes,
    ) callconv(.c) abi.Status {
        const self: *@This() = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
        self.sink.on_begin(self.sink.ptr, .{
            .content_type = content_type.slice(),
            .route_type = route_type.slice(),
            .unsupported_reason = unsupported_reason.slice(),
        }) catch |err| return self.error_relay.capture(err);
        return .ok;
    }

    fn onUnitsJson(ptr: ?*anyopaque, encoded: abi.BorrowedBytes) callconv(.c) abi.Status {
        const self: *@This() = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
        var parsed = std.json.parseFromSlice([]extraction.Unit, self.alloc, encoded.slice(), .{
            .allocate = .alloc_always,
            .ignore_unknown_fields = false,
        }) catch |err| return self.error_relay.capture(err);
        defer parsed.deinit();
        for (parsed.value) |unit| {
            var owned = cloneUnit(self.alloc, unit) catch |err| return self.error_relay.capture(err);
            defer owned.deinit(self.alloc);
            self.sink.on_unit(self.sink.ptr, &owned) catch |err| return self.error_relay.capture(err);
        }
        return .ok;
    }
};

fn dupeOptional(alloc: Allocator, value: ?[]u8) !?[]u8 {
    return if (value) |bytes| try alloc.dupe(u8, bytes) else null;
}

fn cloneUnit(alloc: Allocator, unit: extraction.Unit) !extraction.Unit {
    var out = extraction.Unit{
        .unit_id = try alloc.dupe(u8, unit.unit_id),
        .unit_type = undefined,
        .text = undefined,
        .method = undefined,
    };
    errdefer alloc.free(out.unit_id);
    out.unit_type = try alloc.dupe(u8, unit.unit_type);
    errdefer alloc.free(out.unit_type);
    out.text = try alloc.dupe(u8, unit.text);
    errdefer alloc.free(out.text);
    out.method = try alloc.dupe(u8, unit.method);
    errdefer alloc.free(out.method);
    out.source_path = try dupeOptional(alloc, unit.source_path);
    errdefer if (out.source_path) |value| alloc.free(value);
    out.extraction_status = try dupeOptional(alloc, unit.extraction_status);
    errdefer if (out.extraction_status) |value| alloc.free(value);
    out.source_sha256 = try dupeOptional(alloc, unit.source_sha256);
    errdefer if (out.source_sha256) |value| alloc.free(value);
    out.reader_model = try dupeOptional(alloc, unit.reader_model);
    errdefer if (out.reader_model) |value| alloc.free(value);
    out.reader_revision = try dupeOptional(alloc, unit.reader_revision);
    errdefer if (out.reader_revision) |value| alloc.free(value);
    out.reader_provenance_json = try dupeOptional(alloc, unit.reader_provenance_json);
    errdefer if (out.reader_provenance_json) |value| alloc.free(value);
    out.ocr_failure_stage = try dupeOptional(alloc, unit.ocr_failure_stage);
    errdefer if (out.ocr_failure_stage) |value| alloc.free(value);
    out.ocr_trigger_reasons = try dupeOptional(alloc, unit.ocr_trigger_reasons);
    errdefer if (out.ocr_trigger_reasons) |value| alloc.free(value);
    out.ocr_embedded_quality = try dupeOptional(alloc, unit.ocr_embedded_quality);
    errdefer if (out.ocr_embedded_quality) |value| alloc.free(value);
    out.ocr_output_quality = try dupeOptional(alloc, unit.ocr_output_quality);
    errdefer if (out.ocr_output_quality) |value| alloc.free(value);
    out.extraction_warning = try dupeOptional(alloc, unit.extraction_warning);
    errdefer if (out.extraction_warning) |value| alloc.free(value);
    if (unit.page_review) |review| out.page_review = try review.clone(alloc);
    errdefer if (out.page_review) |review| alloc.free(review.reviewer);
    out.tables_json = try dupeOptional(alloc, unit.tables_json);
    errdefer if (out.tables_json) |value| alloc.free(value);
    out.page_label = try dupeOptional(alloc, unit.page_label);
    errdefer if (out.page_label) |value| alloc.free(value);
    out.transcript_spans = if (unit.transcript_spans.len == 0) &.{} else try alloc.dupe(extraction.TranscriptSpan, unit.transcript_spans);
    errdefer if (out.transcript_spans.len > 0) alloc.free(out.transcript_spans);
    out.text_regions = if (unit.text_regions.len == 0) &.{} else try alloc.dupe(extraction.TextRegion, unit.text_regions);
    errdefer if (out.text_regions.len > 0) alloc.free(out.text_regions);
    out.text_blocks = if (unit.text_blocks.len == 0) &.{} else try alloc.dupe(extraction.TextBlock, unit.text_blocks);
    out.byte_length = unit.byte_length;
    out.native_text_quality = unit.native_text_quality;
    out.native_text_diagnostics = unit.native_text_diagnostics;
    out.ocr_used = unit.ocr_used;
    out.ocr_attempted = unit.ocr_attempted;
    out.ocr_render_dpi = unit.ocr_render_dpi;
    out.ocr_render_policy = unit.ocr_render_policy;
    out.grounded_page_json = try dupeOptional(alloc, unit.grounded_page_json);
    errdefer if (out.grounded_page_json) |value| alloc.free(value);
    out.ocr_recovery = unit.ocr_recovery;
    out.ocr_effective_render_dpi = unit.ocr_effective_render_dpi;
    out.ocr_rendered_width = unit.ocr_rendered_width;
    out.ocr_rendered_height = unit.ocr_rendered_height;
    out.ocr_rendered_bytes = unit.ocr_rendered_bytes;
    out.ocr_failure_retryable = unit.ocr_failure_retryable;
    out.ocr_confidence = unit.ocr_confidence;
    out.ocr_bbox = unit.ocr_bbox;
    out.transcript_used = unit.transcript_used;
    out.transcript_confidence = unit.transcript_confidence;
    out.page_number = unit.page_number;
    out.page_bbox = unit.page_bbox;
    out.page_rotation = unit.page_rotation;
    out.char_start = unit.char_start;
    out.char_end = unit.char_end;
    return out;
}

const ResultCollector = struct {
    alloc: Allocator,
    content_type: ?[]u8 = null,
    route_type: ?[]u8 = null,
    unsupported_reason: ?[]u8 = null,
    units: std.ArrayListUnmanaged(extraction.Unit) = .empty,

    fn sink(self: *@This()) extraction.UnitSink {
        return .{
            .ptr = self,
            .on_begin = onBegin,
            .on_unit = onUnit,
            .on_end = onEnd,
        };
    }

    pub fn deinit(self: *@This()) void {
        if (self.content_type) |value| self.alloc.free(value);
        if (self.route_type) |value| self.alloc.free(value);
        if (self.unsupported_reason) |value| self.alloc.free(value);
        for (self.units.items) |*unit| unit.deinit(self.alloc);
        self.units.deinit(self.alloc);
    }

    fn onBegin(ptr: *anyopaque, info: extraction.StreamInfo) anyerror!void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.content_type != null or self.route_type != null) return error.InvalidDocumentExtractionState;
        self.content_type = try self.alloc.dupe(u8, info.content_type);
        errdefer {
            self.alloc.free(self.content_type.?);
            self.content_type = null;
        }
        self.route_type = try self.alloc.dupe(u8, info.route_type);
        errdefer {
            self.alloc.free(self.route_type.?);
            self.route_type = null;
        }
        if (info.unsupported_reason.len > 0) {
            self.unsupported_reason = try self.alloc.dupe(u8, info.unsupported_reason);
        }
    }

    fn onUnit(ptr: *anyopaque, unit: *extraction.Unit) anyerror!void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const owned = try cloneUnit(self.alloc, unit.*);
        errdefer {
            var doomed = owned;
            doomed.deinit(self.alloc);
        }
        try self.units.append(self.alloc, owned);
    }

    fn onEnd(_: *anyopaque) anyerror!void {}

    fn finish(self: *@This()) !extraction.Result {
        const content_type = self.content_type orelse return error.InvalidDocumentExtractionState;
        const route_type = self.route_type orelse return error.InvalidDocumentExtractionState;
        const units = try self.units.toOwnedSlice(self.alloc);
        self.content_type = null;
        self.route_type = null;
        const unsupported_reason: []u8 = self.unsupported_reason orelse &.{};
        self.unsupported_reason = null;
        return .{
            .content_type = content_type,
            .route_type = route_type,
            .unsupported_reason = unsupported_reason,
            .units = units,
        };
    }
};

pub fn extractDownloadedStreaming(
    alloc: Allocator,
    downloaded: anytype,
    source_url: []const u8,
    config_json: []const u8,
    raw_document_json: []const u8,
    sink: extraction.UnitSink,
) !void {
    var failure: abi.FailureIdentity = .{};
    return extractDownloadedStreamingWithFailure(
        alloc,
        downloaded,
        source_url,
        config_json,
        raw_document_json,
        sink,
        &failure,
    );
}

pub fn extractDownloadedStreamingWithFailure(
    alloc: Allocator,
    downloaded: anytype,
    source_url: []const u8,
    config_json: []const u8,
    raw_document_json: []const u8,
    sink: extraction.UnitSink,
    out_failure: *abi.FailureIdentity,
) !void {
    return extractDownloadedStreamingWithLimitsWithFailure(
        alloc,
        downloaded,
        source_url,
        config_json,
        raw_document_json,
        (extraction.Config{}).pdf_decode_limits,
        sink,
        out_failure,
    );
}

pub fn extractDownloadedStreamingWithLimitsWithFailure(
    alloc: Allocator,
    downloaded: anytype,
    source_url: []const u8,
    config_json: []const u8,
    raw_document_json: []const u8,
    pdf_decode_limits: @TypeOf((extraction.Config{}).pdf_decode_limits),
    sink: extraction.UnitSink,
    out_failure: *abi.FailureIdentity,
) !void {
    return extractDownloadedStreamingControlled(alloc, downloaded, source_url, config_json, raw_document_json, pdf_decode_limits, sink, out_failure, null);
}

fn extractDownloadedStreamingControlled(
    alloc: Allocator,
    downloaded: anytype,
    source_url: []const u8,
    config_json: []const u8,
    raw_document_json: []const u8,
    pdf_decode_limits: @TypeOf((extraction.Config{}).pdf_decode_limits),
    sink: extraction.UnitSink,
    out_failure: *abi.FailureIdentity,
    control: ?@import("antfly_inference_execution_context").RequestContext,
) !void {
    out_failure.* = .{};
    var context = Context{ .alloc = alloc, .sink = sink };
    var failure: abi.FailureIdentity = .{};
    const allocator = abi.Allocator.fromStd(&alloc);
    const Control = struct {
        fn canceled(raw: ?*const anyopaque) callconv(.c) u8 {
            const ctx: *const ?@import("antfly_inference_execution_context").RequestContext = @ptrCast(@alignCast(raw.?));
            if (ctx.*) |value| value.check() catch return 1;
            return 0;
        }
    };
    if (control) |value| try value.check();
    const status = abi.antfly_enrichment_extract_stream(&.{
        .cancellation = .{ .context = &control, .is_cancelled = Control.canceled },
        .allocator = &allocator,
        .downloaded = .fromSlice(downloaded.data),
        .downloaded_content_type = .fromSlice(downloaded.content_type),
        .source_url = .fromSlice(source_url),
        .config_json = .fromSlice(config_json),
        .raw_document_json = .fromSlice(raw_document_json),
        .callback_ctx = &context,
        .on_begin = Context.onBegin,
        .on_units_json = Context.onUnitsJson,
        .max_decoded_stream_bytes = @intCast(pdf_decode_limits.max_decoded_stream_bytes),
        .max_working_set_bytes = @intCast(pdf_decode_limits.max_working_set_bytes),
    }, &failure);
    // Callback failures originate in this consumer. Preserve their exact Zig
    // identity and do not confuse the provider's unwind sentinel with a
    // provider failure envelope.
    if (context.error_relay.exact_error) |err| return err;
    try acceptProviderFailure(
        status,
        failure,
        .validate_extract_response,
        out_failure,
    );
    error_identity.statusToError(status) catch |err| {
        if (status == .internal) logProviderFailure("enrichment compute", failure);
        return err;
    };
    try sink.on_end(sink.ptr);
}

pub fn extractDownloadedAlloc(
    alloc: Allocator,
    downloaded: anytype,
    source_url: []const u8,
    config_json: []const u8,
    raw_document_json: []const u8,
) !extraction.Result {
    var failure: abi.FailureIdentity = .{};
    return extractDownloadedAllocWithFailure(
        alloc,
        downloaded,
        source_url,
        config_json,
        raw_document_json,
        &failure,
    );
}

pub fn extractDownloadedAllocWithFailure(
    alloc: Allocator,
    downloaded: anytype,
    source_url: []const u8,
    config_json: []const u8,
    raw_document_json: []const u8,
    out_failure: *abi.FailureIdentity,
) !extraction.Result {
    return extractDownloadedAllocWithLimitsWithFailure(alloc, downloaded, source_url, config_json, raw_document_json, (extraction.Config{}).pdf_decode_limits, out_failure);
}

pub fn extractDownloadedAllocWithLimitsWithFailure(
    alloc: Allocator,
    downloaded: anytype,
    source_url: []const u8,
    config_json: []const u8,
    raw_document_json: []const u8,
    pdf_decode_limits: @TypeOf((extraction.Config{}).pdf_decode_limits),
    out_failure: *abi.FailureIdentity,
) !extraction.Result {
    var collector = ResultCollector{ .alloc = alloc };
    defer collector.deinit();
    try extractDownloadedStreamingWithLimitsWithFailure(
        alloc,
        downloaded,
        source_url,
        config_json,
        raw_document_json,
        pdf_decode_limits,
        collector.sink(),
        out_failure,
    );
    return try collector.finish();
}

pub fn extractDownloadedControlledAlloc(alloc: Allocator, downloaded: anytype, source_url: []const u8, config_json: []const u8, raw_document_json: []const u8, limits: @TypeOf((extraction.Config{}).pdf_decode_limits), out_failure: *abi.FailureIdentity, control: ?@import("antfly_inference_execution_context").RequestContext) !extraction.Result {
    var collector = ResultCollector{ .alloc = alloc };
    defer collector.deinit();
    extractDownloadedStreamingControlled(alloc, downloaded, source_url, config_json, raw_document_json, limits, collector.sink(), out_failure, control) catch |err| {
        if (control) |value| try value.check();
        return err;
    };
    return collector.finish();
}

pub fn renderPdfPagePngAdaptiveAlloc(
    alloc: Allocator,
    pdf_bytes: []const u8,
    page_number: usize,
    dpi: u16,
    max_pixels: u64,
    max_dimension: u32,
    max_decoded_stream_bytes: usize,
    max_working_set_bytes: usize,
) !extraction.RenderedPdfPage {
    var failure: abi.FailureIdentity = .{};
    return renderPdfPagePngAdaptiveAllocWithFailure(alloc, pdf_bytes, page_number, dpi, max_pixels, max_dimension, max_decoded_stream_bytes, max_working_set_bytes, &failure);
}

pub fn renderPdfPagePngAdaptiveAllocWithFailure(
    alloc: Allocator,
    pdf_bytes: []const u8,
    page_number: usize,
    dpi: u16,
    max_pixels: u64,
    max_dimension: u32,
    max_decoded_stream_bytes: usize,
    max_working_set_bytes: usize,
    out_failure: *abi.FailureIdentity,
) !extraction.RenderedPdfPage {
    return renderPdfPagePngAdaptiveControlledAllocWithFailure(alloc, alloc, pdf_bytes, page_number, dpi, max_pixels, max_dimension, max_decoded_stream_bytes, max_working_set_bytes, 0, .auto, out_failure);
}

pub fn renderPdfPagePngAdaptiveControlledAllocWithFailure(
    alloc: Allocator,
    decoder_alloc: Allocator,
    pdf_bytes: []const u8,
    page_number: usize,
    dpi: u16,
    max_pixels: u64,
    max_dimension: u32,
    max_decoded_stream_bytes: usize,
    max_working_set_bytes: usize,
    render_timeout_ms: u64,
    sampling: extraction.ImageSamplingPolicy,
    out_failure: *abi.FailureIdentity,
) !extraction.RenderedPdfPage {
    out_failure.* = .{};
    const allocator = abi.Allocator.fromStd(&decoder_alloc);
    var provider_png: abi.OwnedBytes = .{};
    defer abi.antfly_enrichment_buffer_destroy(&provider_png);
    var provider_page: abi.EnrichmentRenderedPdfPage = .{};
    var failure: abi.FailureIdentity = .{};
    const status = abi.antfly_enrichment_render_pdf_page_png(&.{
        .allocator = &allocator,
        .render_timeout_ms = render_timeout_ms,
        .pdf_bytes = .fromSlice(pdf_bytes),
        .page_number = @intCast(page_number),
        .dpi = dpi,
        .sampling = @backingInt(sampling),
        .max_pixels = max_pixels,
        .max_dimension = max_dimension,
        .max_decoded_stream_bytes = @intCast(max_decoded_stream_bytes),
        .max_working_set_bytes = @intCast(max_working_set_bytes),
    }, &provider_png, &provider_page, &failure);
    try acceptProviderFailure(
        status,
        failure,
        .validate_render_response,
        out_failure,
    );
    error_identity.statusToError(status) catch |err| {
        if (status == .internal) logProviderFailure("enrichment PDF render", failure);
        return err;
    };
    return .{
        .png = try alloc.dupe(u8, provider_png.slice()),
        .requested_dpi = provider_page.requested_dpi,
        .effective_dpi = provider_page.effective_dpi,
        .width = provider_page.width,
        .height = provider_page.height,
    };
}

pub fn acceptProviderFailure(
    status: abi.Status,
    failure: abi.FailureIdentity,
    validation_operation: abi.EnrichmentOperation,
    out_failure: *abi.FailureIdentity,
) !void {
    error_identity.validateFailureEnvelope(status, &failure, abi.abi_version) catch |err| {
        std.log.err(
            "enrichment returned inconsistent failure identity status={s} identity_status={s} identity_boundary={s} identity_version={d} operation={d} identity_error={s} identity_hash={x}",
            .{
                @tagName(status),
                @tagName(failure.status),
                @tagName(failure.boundary),
                failure.boundary_version,
                failure.operation,
                failure.boundedErrorName(),
                failure.error_name_hash,
            },
        );
        out_failure.* = error_identity.failureFromError(
            err,
            .storage_owner,
            abi.abi_version,
            @backingInt(validation_operation),
        );
        return err;
    };
    if (status != .ok and failure.boundary != .enrichment_compute) {
        std.log.err("enrichment returned failure from unexpected boundary={s}", .{@tagName(failure.boundary)});
        out_failure.* = error_identity.failureFromError(
            error.InvalidBoundaryFailureIdentity,
            .storage_owner,
            abi.abi_version,
            @backingInt(validation_operation),
        );
        return error.InvalidBoundaryFailureIdentity;
    }
    out_failure.* = failure;
}

fn logProviderFailure(label: []const u8, failure: abi.FailureIdentity) void {
    if (failure.error_name_len == 0) return;
    std.log.err("{s} failed boundary={s} operation={d} provider_error={s} hash={x}", .{
        label,
        @tagName(failure.boundary),
        failure.operation,
        failure.errorName(),
        failure.error_name_hash,
    });
}

test "document extraction client clone owns native metadata arrays" {
    const Check = struct {
        fn run(alloc: Allocator) !void {
            var spans = [_]extraction.TranscriptSpan{.{ .char_start = 0, .char_end = 4, .start_ms = 1, .end_ms = 2 }};
            var regions = [_]extraction.TextRegion{.{ .span = .{ 0, 4 }, .bbox = .{ 1, 2, 3, 4 }, .font_size = 9, .italic = true }};
            var blocks = [_]extraction.TextBlock{.{ .span = .{ 0, 4 }, .bbox = .{ 1, 2, 3, 4 }, .reading_order = 0, .font_size = 9, .italic = true }};
            const source = extraction.Unit{
                .unit_id = @constCast("page:000001"),
                .unit_type = @constCast("page"),
                .text = @constCast("text"),
                .method = @constCast("pdf_text"),
                .source_path = @constCast("page/1"),
                .native_text_quality = .{ .trimmed_len = 4, .non_whitespace_chars = 4 },
                .native_text_diagnostics = .{ .policy = .visible, .source_run_count = 1, .emitted_run_count = 1 },
                .ocr_trigger_reasons = @constCast("too_short"),
                .transcript_spans = &spans,
                .text_regions = &regions,
                .text_blocks = &blocks,
            };
            var cloned = try cloneUnit(alloc, source);
            defer cloned.deinit(alloc);
            try std.testing.expectEqualDeep(source, cloned);
            try std.testing.expect(source.text.ptr != cloned.text.ptr);
            try std.testing.expect(source.text_regions.ptr != cloned.text_regions.ptr);
            try std.testing.expect(source.text_blocks.ptr != cloned.text_blocks.ptr);
            try std.testing.expect(source.transcript_spans.ptr != cloned.transcript_spans.ptr);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

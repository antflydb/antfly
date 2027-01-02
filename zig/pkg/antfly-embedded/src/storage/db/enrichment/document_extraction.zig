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
const stable_sort = @import("../../../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
const Crc32 = @import("antfly_hash").Crc32;
const builtin = @import("builtin");
const build_options = @import("build_options");
const platform_time = @import("antfly_platform").time;
const documents = @import("antfly_documents");
const reader_config = @import("antfly_reader_config");
// The PDF package has a dedicated test artifact. Keeping it out of the already
// large Antfly unit-test root prevents the Zig compiler and test process from
// approaching the 15 GiB CI runner limit. Production builds and the PDF/OCR
// E2E binary still use the full implementation.
const pdf = if (builtin.os.tag == .freestanding or builtin.os.tag == .wasi or builtin.is_test or build_options.bench_minimal_deps)
    struct {
        pub const text_structure = struct {
            pub const Block = struct {
                span: [2]u32,
                bbox: [4]f64,
                reading_order: u32,
                font_size: ?f64 = null,
                bold: ?bool = null,
                italic: ?bool = null,
            };

            pub fn blocksFromAnalysisAlloc(alloc: Allocator, text: []const u8, runs: []const reader.TextRun, _: []const reader.SemanticTextSpan, cancellation: reader.CancellationProbe) ![]Block {
                try cancellation.check();
                return blocksFromRunsAlloc(alloc, text, runs);
            }

            pub fn blocksFromRunsAlloc(alloc: Allocator, text: []const u8, runs: []const reader.TextRun) ![]Block {
                var blocks = std.ArrayListUnmanaged(Block).empty;
                defer blocks.deinit(alloc);
                for (runs) |run| {
                    const span = run.output_span orelse continue;
                    if (span.start >= span.end or span.end > text.len) continue;
                    const start = std.math.cast(u32, span.start) orelse return error.Overflow;
                    const end = std.math.cast(u32, span.end) orelse return error.Overflow;
                    const bounds = render.textRunBounds(run);
                    const font_size = @abs(run.font_size) * std.math.sqrt(run.c * run.c + run.d * run.d);
                    try blocks.append(alloc, .{
                        .span = .{ start, end },
                        .bbox = .{ bounds.min_x, bounds.min_y, bounds.max_x, bounds.max_y },
                        .reading_order = std.math.cast(u32, blocks.items.len) orelse return error.Overflow,
                        .font_size = if (std.math.isFinite(font_size) and font_size > 0) font_size else null,
                        .bold = run.bold,
                        .italic = run.italic,
                    });
                }
                return blocks.toOwnedSlice(alloc);
            }
        };

        pub const render = struct {
            pub fn textRunBounds(run: reader.TextRun) struct { min_x: f64, max_x: f64, min_y: f64, max_y: f64 } {
                return .{
                    .min_x = run.x,
                    .max_x = run.x + run.advance_width,
                    .min_y = run.y - run.descent,
                    .max_y = run.y + run.ascent,
                };
            }
        };

        pub const reader = struct {
            pub const TextExtractionPolicy = enum { source, page, visible };

            pub const GlyphMappings = @import("antfly_pdf").reader.GlyphMappings;
            pub const NativeTextDiagnostics = struct {
                startxref_corrected: bool = false,
                glyph_mappings: ?GlyphMappings = null,
                actual_text_replacements: usize = 0,
                outside_page_runs: usize = 0,
                invisible_runs: usize = 0,
                unaligned_runs: usize = 0,
                unsupported_ordering_runs: usize = 0,
                source_run_count: usize = 0,
                emitted_run_count: usize = 0,
                outside_page_spans: usize = 0,
                invisible_spans: usize = 0,
                unpositioned_spans: usize = 0,
                actual_text_incomplete: bool = false,
            };

            pub const DecodeLimits = struct {
                max_decoded_stream_bytes: usize = 64 * 1024 * 1024,
                max_working_set_bytes: usize = 128 * 1024 * 1024,
            };

            pub const CancellationProbe = struct {
                context: ?*const anyopaque = null,
                is_cancelled_fn: ?*const fn (?*const anyopaque) bool = null,

                cancellation_error_fn: ?*const fn (?*const anyopaque, anyerror) anyerror = null,

                pub fn classifyError(self: CancellationProbe, err: anyerror) anyerror {
                    if (err != error.Canceled and err != error.Cancelled) return err;
                    const classify = self.cancellation_error_fn orelse return err;
                    return classify(self.context, err);
                }

                pub fn check(self: CancellationProbe) !void {
                    if (self.is_cancelled_fn) |is_cancelled| if (is_cancelled(self.context)) return error.Canceled;
                }
            };

            pub const RenderForkTemplate = struct {
                pub fn instantiate(_: *const RenderForkTemplate, _: Allocator, _: CancellationProbe) anyerror!Reader {
                    return .{};
                }

                pub fn deinit(_: *RenderForkTemplate) void {}

                pub fn refreshFrom(_: *RenderForkTemplate, _: *Reader, _: CancellationProbe) anyerror!void {}
            };

            pub const Reader = struct {
                text_extraction_policy: TextExtractionPolicy = .source,
                pub fn allocator(_: *const Reader) Allocator {
                    return std.heap.page_allocator;
                }

                pub fn cancellationProbe(_: *const Reader) CancellationProbe {
                    return .{};
                }

                pub fn init(_: Allocator, _: []const u8) anyerror!Reader {
                    return error.PdfExtractionUnavailable;
                }

                pub fn initWithDecodeLimits(_: Allocator, _: []const u8, _: DecodeLimits) anyerror!Reader {
                    return error.PdfExtractionUnavailable;
                }

                pub fn initWithDecodeLimitsAndCancellation(_: Allocator, _: []const u8, _: DecodeLimits, _: CancellationProbe) anyerror!Reader {
                    return error.PdfExtractionUnavailable;
                }

                pub fn prepareRenderForkTemplate(_: *Reader, _: Allocator, _: CancellationProbe) anyerror!RenderForkTemplate {
                    return .{};
                }

                pub fn deinit(_: *Reader) void {}

                pub fn setCancellationProbe(_: *Reader, _: CancellationProbe) void {}
                pub fn setTextExtractionPolicy(self: *Reader, policy: TextExtractionPolicy) void {
                    self.text_extraction_policy = policy;
                }

                pub fn setDecodeLimits(_: *Reader, _: DecodeLimits) anyerror!void {}

                pub fn pageCount(_: *Reader) anyerror!usize {
                    return 0;
                }

                pub fn wasStartXrefCorrected(_: *Reader) !bool {
                    return false;
                }

                pub fn extractPageTextAlloc(_: *Reader, _: usize) anyerror![]u8 {
                    return error.PdfExtractionUnavailable;
                }

                pub fn extractPageTextAnalysisAlloc(_: *Reader, _: usize) anyerror!PageTextAnalysis {
                    return error.PdfExtractionUnavailable;
                }

                pub fn extractPageTextRunsAlloc(_: *const Reader, _: usize) anyerror![]TextRun {
                    return error.PdfExtractionUnavailable;
                }

                pub fn extractPageBox(_: *Reader, _: usize) anyerror!struct { min_x: f64, min_y: f64, max_x: f64, max_y: f64 } {
                    return error.PdfExtractionUnavailable;
                }

                pub fn pageMayHaveVisuals(_: *Reader, _: usize) anyerror!bool {
                    return error.UnsupportedFormat;
                }
                pub fn extractPageRotation(_: *const Reader, _: usize) anyerror!?i32 {
                    return error.PdfExtractionUnavailable;
                }
            };

            pub const PageBox = @import("antfly_pdf").reader.PageBox;

            pub const TextOutputSpan = struct {
                start: usize,
                end: usize,
            };

            pub const TextRun = struct {
                text: []const u8,
                x: f64 = 0,
                y: f64 = 0,
                font_size: f64 = 0,
                a: f64 = 1,
                b: f64 = 0,
                c: f64 = 0,
                d: f64 = 1,
                advance_width: f64 = 0,
                ascent: f64 = 0,
                descent: f64 = 0,
                output_span: ?TextOutputSpan = null,
                semantic_span_index: usize = std.math.maxInt(usize),
                bold: ?bool = null,
                italic: ?bool = null,

                pub fn deinit(_: *TextRun, _: Allocator) void {}
            };

            pub const SemanticTextSpan = struct {
                text: []const u8,
                run_start: usize,
                run_end: usize,
                output_span: ?TextOutputSpan = null,
                output_bounds: ?PageBox = null,
                font_size: ?f64 = null,
                bold: ?bool = null,
                italic: ?bool = null,
                pub fn deinit(self: *@This(), alloc: Allocator) void {
                    alloc.free(self.text);
                }
            };

            pub const PageTextAnalysis = struct {
                text: []u8,
                runs: []TextRun,
                semantic_spans: []SemanticTextSpan = &.{},
                outline_fallback: bool = false,
                has_nontext_visual: bool = false,
                has_unrendered_annotations: bool = false,
                diagnostics: reader.NativeTextDiagnostics = .{},

                pub fn deinit(self: *PageTextAnalysis, alloc: Allocator) void {
                    alloc.free(self.text);
                    alloc.free(self.runs);
                    for (self.semantic_spans) |*span| span.deinit(alloc);
                    if (self.semantic_spans.len > 0) alloc.free(self.semantic_spans);
                }
            };
        };

        pub fn renderPagePngAlloc(_: Allocator, _: []const u8, _: usize, _: u16, _: u64) anyerror![]u8 {
            return error.PdfRenderingUnavailable;
        }

        pub fn renderParsedPagePngAlloc(_: Allocator, _: *reader.Reader, _: usize, _: u16, _: u64) anyerror![]u8 {
            return error.PdfRenderingUnavailable;
        }

        pub const RenderedPagePng = @import("antfly_pdf").RenderedPagePng;
        pub const RenderedPageRaster = @import("antfly_pdf").RenderedPageRaster;
        pub const RenderedPageRasterBatch = @import("antfly_pdf").RenderedPageRasterBatch;

        pub const RenderQuality = @import("antfly_pdf").RenderQuality;
        pub const nativeRasterBboxToPagePoints = @import("antfly_pdf").nativeRasterBboxToPagePoints;
        pub const RenderProfile = @import("antfly_pdf").RenderProfile;
        pub const ImageSamplingPolicy = @import("antfly_pdf").ImageSamplingPolicy;
        pub const RenderPolicy = @import("antfly_pdf").RenderPolicy;
        // Keep the erased executor ABI identical in unit/minimal builds even
        // though the rendering functions themselves are stubbed.
        pub const PageRenderExecutor = @import("antfly_pdf").PageRenderExecutor;
        pub const RenderResolutionPolicy = @import("antfly_pdf").RenderResolutionPolicy;
        pub const RenderScratchGrowth = @import("antfly_pdf").RenderScratchGrowth;
        pub const PageRenderRequest = @import("antfly_pdf").PageRenderRequest;
        pub const PageRenderGeometry = struct {
            effective_dpi: u16,
            width: u32,
            height: u32,
            pixels: u64,
        };
        pub const PreparedPageRenderPlan = struct {
            request_value: PageRenderRequest,
            geometry_value: PageRenderGeometry,
            failure: ?anyerror = null,

            pub fn request(self: @This()) PageRenderRequest {
                return self.request_value;
            }

            pub fn geometry(self: @This()) PageRenderGeometry {
                return self.geometry_value;
            }

            pub fn withMaxOutputBytes(self: @This(), max_output_bytes: ?usize) @This() {
                var updated = self;
                updated.request_value.max_output_bytes = max_output_bytes;
                return updated;
            }
        };
        pub const PageRenderBatchOptions = struct {
            max_batch_pages: usize = 8,
            max_parallel_pages: usize = 1,
            max_inflight_pixels: u64 = 50_000_000,
            max_inflight_bytes: usize = 512 * 1024 * 1024,
            scratch_growth: ?RenderScratchGrowth = null,
            max_retained_png_bytes: usize = 64 * 1024 * 1024,
            max_retained_raster_bytes: usize = 256 * 1024 * 1024,
            bytes_per_pixel_reserve: usize = 12,
            profile: RenderProfile = .ocr,
            cancellation: reader.CancellationProbe = .{},
            executor: ?PageRenderExecutor = null,
            fork_template: ?*reader.RenderForkTemplate = null,
            concurrent_output_allocator: ?Allocator = null,
            executor_io: ?std.Io = null,
        };

        pub const default_render_bytes_per_pixel_reserve: usize = 12;
        pub const PageRenderResult = @import("antfly_pdf").PageRenderResult;
        pub const RenderedPageBatch = struct {
            results: []PageRenderResult,
            requested_parallelism: usize,
            peak_launched_workers: usize,
            peak_parallelism: usize,
            peak_admitted_pixels: u64,
            peak_admitted_bytes: usize,
            peak_worker_scratch_bytes: usize = 0,
            thread_spawn_fallbacks: usize,

            pub fn deinit(self: *RenderedPageBatch, alloc: Allocator) void {
                for (self.results) |result| {
                    if (result.rendered) |rendered| alloc.free(rendered.encoded);
                }
                alloc.free(self.results);
                self.* = undefined;
            }
        };
        pub const TextFallbackReason = enum {
            missing_font,
            unsupported_font,
            missing_text_data,
            missing_glyph,
            invalid_font_program,
            outline_too_complex,
            unsupported_resource,
            materialization_limit,
            vector_work_limit,
            font_work_limit,
            other,
        };
        pub const PageRenderDiagnostics = struct {
            fallback_text_groups: u32 = 0,
            first_fallback_reason: ?TextFallbackReason = null,
        };

        pub fn renderParsedPagePngAdaptiveAlloc(_: Allocator, _: *reader.Reader, _: usize, _: u16, _: u64, _: u32) anyerror!RenderedPagePng {
            return error.PdfRenderingUnavailable;
        }

        pub fn renderParsedPagePngAdaptiveWithProfileAlloc(_: Allocator, _: *reader.Reader, _: usize, _: u16, _: u64, _: u32, _: RenderProfile) anyerror!RenderedPagePng {
            return error.PdfRenderingUnavailable;
        }

        pub fn renderParsedPagesBatchAlloc(_: Allocator, _: *reader.Reader, _: []const PageRenderRequest, _: PageRenderBatchOptions) anyerror!RenderedPageBatch {
            return error.PdfRenderingUnavailable;
        }

        pub fn renderPreparedPagesBatchAlloc(_: Allocator, _: *reader.Reader, _: []const PreparedPageRenderPlan, _: PageRenderBatchOptions) anyerror!RenderedPageBatch {
            return error.PdfRenderingUnavailable;
        }

        pub fn renderPreparedPagesRasterBatchAlloc(_: Allocator, _: *reader.Reader, _: []const PreparedPageRenderPlan, _: PageRenderBatchOptions) anyerror!RenderedPageRasterBatch {
            return error.PdfRenderingUnavailable;
        }

        pub fn estimatePreparedPageRenderWaveScratchBytes(_: *const reader.Reader, _: []const PreparedPageRenderPlan, _: usize, _: usize) anyerror!usize {
            return error.PdfRenderingUnavailable;
        }

        pub fn planParsedPageRenderGeometry(_: *reader.Reader, _: PageRenderRequest) anyerror!PageRenderGeometry {
            return error.PdfRenderingUnavailable;
        }

        pub fn prepareParsedPageRenderPlan(_: *reader.Reader, _: PageRenderRequest) anyerror!PreparedPageRenderPlan {
            return error.PdfRenderingUnavailable;
        }

        pub const RenderBatchOutputKind = enum { png, raster };

        pub fn prepareAdmittedPageRenderPlan(_: *reader.Reader, _: PageRenderRequest, _: PageRenderBatchOptions, _: RenderBatchOutputKind) anyerror!PreparedPageRenderPlan {
            return error.PdfRenderingUnavailable;
        }
    }
else
    @import("antfly_pdf");
const scraping = if (builtin.os.tag == .freestanding or builtin.os.tag == .wasi or build_options.bench_minimal_deps)
    @import("../scraping_stub.zig")
else
    @import("antfly_scraping");
const template_remote = if (builtin.os.tag == .freestanding or builtin.os.tag == .wasi or builtin.is_test or build_options.bench_minimal_deps)
    @import("../template_remote_stub.zig")
else
    @import("../../../template_remote.zig");

const Allocator = std.mem.Allocator;

pub const pdf_runtime_available = builtin.os.tag != .freestanding and builtin.os.tag != .wasi and !builtin.is_test and !build_options.bench_minimal_deps;

pub fn effectiveRemoteContentMaxDownloadSize(remote_content: ?*const scraping.RemoteContentConfig) !u64 {
    if (comptime builtin.os.tag != .freestanding and builtin.os.tag != .wasi and !build_options.bench_minimal_deps) {
        if (remote_content) |remote| {
            var snapshot = try remote.acquire();
            defer snapshot.deinit();
            if (snapshot.config.security) |security| {
                if (security.max_download_size_bytes) |value| return value;
            }
        }
    }
    return template_remote.default_remote_fetch_max_download_size_bytes;
}

pub fn inlineDataUriSourceTooLarge(remote_content: ?*const scraping.RemoteContentConfig, source_text: []const u8) !bool {
    if (!scraping.data_uri.hasScheme(source_text)) return false;
    const decoded_len = scraping.dataUriDecodedSize(source_text) catch return false;
    return @as(u64, @intCast(decoded_len)) > try effectiveRemoteContentMaxDownloadSize(remote_content);
}

pub fn validateInlineSourceSize(remote_content: ?*const scraping.RemoteContentConfig, source_text: []const u8) !void {
    if (try inlineDataUriSourceTooLarge(remote_content, source_text)) return error.StreamTooLong;
}

/// HTTP statuses that are safe to retry without changing the request. Non-
/// success 3xx/4xx responses are permanent except for standardized timeout,
/// early-data, and throttling codes.
pub fn remoteHttpStatusIsTransient(status: u16) bool {
    return status == 408 or status == 425 or status == 429 or (status >= 500 and status <= 599);
}

/// Configuration, policy, and input errors cannot be repaired by retrying the
/// same remote fetch. Unknown transport/backend errors remain retryable so new
/// downloader errors cannot silently park documents without using the worker
/// retry budget.
pub fn remoteContentErrorIsPermanent(err: anyerror) bool {
    return switch (err) {
        error.InvalidUri,
        error.UnexpectedCharacter,
        error.InvalidFormat,
        error.InvalidPort,
        error.InvalidHostName,
        error.UnsupportedUrlScheme,
        error.InvalidDataUri,
        error.InvalidBase64,
        error.StreamTooLong,
        error.MissingS3Credentials,
        error.MissingAccessKeyId,
        error.MissingSecretAccessKey,
        error.InvalidS3Url,
        error.InvalidGcsUrl,
        error.GcsConnectionNotFoundOrOutOfScope,
        error.AmbiguousGcsConnection,
        error.InvalidAzureUrl,
        error.AzureConnectionNotFoundOrOutOfScope,
        error.AmbiguousAzureConnection,
        error.InvalidConnectionCredentials,
        error.InvalidRequest,
        error.Unauthorized,
        error.AccessDenied,
        error.FileNotFound,
        error.PreconditionFailed,
        error.MissingEndpoint,
        error.InvalidHost,
        error.HostNotAllowed,
        error.PrivateIpBlocked,
        error.PathNotAllowed,
        error.PeerAddressVerificationUnavailable,
        error.UnsupportedRemoteContentCredential,
        error.CredentialDestinationNotAllowed,
        => true,
        else => false,
    };
}

/// Stable pipeline stage used by terminal extraction manifests. Callers pass a
/// route-level fallback for errors that are not specific to PDF internals.
pub fn failureStage(err: anyerror, fallback: []const u8) []const u8 {
    return failureStageFromErrorName(@errorName(err), fallback);
}

/// Resolve the same stable stage from an error identity received across a
/// compiled boundary. Provider-private errors may map to `InternalFailure` for
/// control flow while their bounded exact name remains available for durable
/// diagnostics.
pub fn failureStageFromErrorName(error_name: []const u8, fallback: []const u8) []const u8 {
    if (std.mem.eql(u8, error_name, "PdfInspectionTimeout")) return "pdf_inspection";
    if (std.mem.eql(u8, error_name, "PdfPreparationTimeout")) return "pdf_preparation";
    if (std.mem.eql(u8, error_name, "PdfRenderTimeout")) return "pdf_page_render";
    return deterministicPdfFailureStage(error_name, fallback);
}

pub fn deterministicPdfFailureStage(error_name: []const u8, fallback: []const u8) []const u8 {
    const stream_decode_errors = [_][]const u8{
        "InvalidFlateStream",          "MalformedLzw",         "MalformedPredictorData",
        "MalformedRunLength",          "MalformedAscii85",     "MalformedAsciiHex",
        "UnsupportedStreamFilter",     "UnsupportedPredictor", "DecodedStreamTooLarge",
        "PdfDecodeWorkingSetTooLarge",
    };
    inline for (stream_decode_errors) |name| if (std.mem.eql(u8, error_name, name)) return "pdf_stream_decode";

    const page_render_errors = [_][]const u8{ "UnsupportedPdfRendering", "RenderedPageTooLarge", "InvalidPageBox" };
    inline for (page_render_errors) |name| if (std.mem.eql(u8, error_name, name)) return "pdf_page_render";

    const font_outline_errors = [_][]const u8{ "InvalidType1", "TruncatedType1", "UnsupportedType1" };
    inline for (font_outline_errors) |name| if (std.mem.eql(u8, error_name, name)) return "pdf_font_outline";

    const structure_errors = [_][]const u8{
        "InvalidPdfHeader",    "MissingPdfEof",       "MissingStartXref",   "MissingTrailer",
        "InvalidStartXref",    "InvalidXref",         "CyclicXref",         "UnsupportedXrefFormat",
        "ExpectedTrailerDict", "MalformedXrefStream", "MalformedXrefTable", "InvalidObjectStream",
        "InvalidPageTree",     "MissingRoot",         "MissingPages",       "EmptyPdfPageTree",
        "InvalidPdf",
    };
    inline for (structure_errors) |name| if (std.mem.eql(u8, error_name, name)) return "pdf_structure";
    return fallback;
}

test "remote fetch classification retries only transient failures" {
    try std.testing.expect(remoteHttpStatusIsTransient(408));
    try std.testing.expect(remoteHttpStatusIsTransient(425));
    try std.testing.expect(remoteHttpStatusIsTransient(429));
    try std.testing.expect(remoteHttpStatusIsTransient(500));
    try std.testing.expect(remoteHttpStatusIsTransient(503));
    try std.testing.expect(!remoteHttpStatusIsTransient(301));
    try std.testing.expect(!remoteHttpStatusIsTransient(400));
    try std.testing.expect(!remoteHttpStatusIsTransient(404));
    try std.testing.expect(!remoteHttpStatusIsTransient(700));

    try std.testing.expect(remoteContentErrorIsPermanent(error.HostNotAllowed));
    for ([_]anyerror{ error.InvalidAzureUrl, error.AzureConnectionNotFoundOrOutOfScope, error.AmbiguousAzureConnection }) |err|
        try std.testing.expect(remoteContentErrorIsPermanent(err));
    try std.testing.expect(remoteContentErrorIsPermanent(error.StreamTooLong));
    try std.testing.expect(remoteContentErrorIsPermanent(error.InvalidFormat));
    try std.testing.expect(remoteContentErrorIsPermanent(error.AccessDenied));
    try std.testing.expect(remoteContentErrorIsPermanent(error.PreconditionFailed));
    try std.testing.expect(remoteContentErrorIsPermanent(error.FileNotFound));
    try std.testing.expect(!remoteContentErrorIsPermanent(error.RateLimited));
    try std.testing.expect(!remoteContentErrorIsPermanent(error.RemoteUnavailable));
    try std.testing.expect(!remoteContentErrorIsPermanent(error.ConnectionResetByPeer));
    try std.testing.expect(!remoteContentErrorIsPermanent(error.TimedOut));

    try std.testing.expectEqualStrings("pdf_structure", failureStage(error.InvalidPdfHeader, "document_extraction"));
    try std.testing.expectEqualStrings("pdf_structure", failureStageFromErrorName("InvalidPdfHeader", "document_extraction"));
    try std.testing.expectEqualStrings("pdf_stream_decode", failureStage(error.InvalidFlateStream, "document_extraction"));
    try std.testing.expectEqualStrings("document_extraction", failureStage(error.InvalidDocumentExtractionConfig, "document_extraction"));
}

/// The configured OCR reader or generator. There is no implicit model: OCR
/// runs only when the `ocr` block names one.
pub fn effectiveOcrConfigJson(config: Config) []const u8 {
    return config.ocr_config_json;
}

pub const OcrExecutor = @import("execution_policy.zig").OutputAdapter;

pub fn ocrProducerType(config: Config) @import("asset_producer.zig").ProducerType {
    return switch (config.ocr_executor) {
        .reader => .reader,
        .generator => .generator,
    };
}

pub fn ocrEnabledForRoute(config: Config, route_type: []const u8) bool {
    _ = route_type;
    return config.ocr_enabled;
}

pub const ocr_not_configured_status = "ocr_not_configured";
pub const transcription_not_configured_status = "transcription_not_configured";

/// Marks a unit that needs OCR or transcription when the configuration has no
/// reader, generator or transcriber for it. Without this the unit would stay
/// `pending_*` with no producer ever completing it.
pub fn markUnconfiguredGeneratedUnit(alloc: Allocator, unit: *Unit, ocr_enabled: bool, transcription_enabled: bool) !void {
    const status = unit.extraction_status orelse return;
    const replacement: []const u8 = if (!ocr_enabled and std.mem.eql(u8, status, "pending_ocr"))
        ocr_not_configured_status
    else if (!transcription_enabled and std.mem.eql(u8, status, "pending_transcription"))
        transcription_not_configured_status
    else
        return;
    const owned_status = try alloc.dupe(u8, replacement);
    errdefer alloc.free(owned_status);
    // PDF pages keep their native text; record it as such.
    const owned_method: ?[]u8 = if (std.mem.eql(u8, unit.method, "pdf_ocr_pending")) try alloc.dupe(u8, "pdf_text") else null;
    if (owned_method) |method| {
        alloc.free(unit.method);
        unit.method = method;
    }
    alloc.free(status);
    unit.extraction_status = owned_status;
}

pub fn markUnconfiguredGeneratedUnits(alloc: Allocator, units: []Unit, config: Config, route_type: []const u8) !void {
    const ocr_enabled = ocrEnabledForRoute(config, route_type);
    for (units) |*unit| try markUnconfiguredGeneratedUnit(alloc, unit, ocr_enabled, config.transcription_enabled);
}

/// Wraps a sink so streamed units needing an unconfigured producer are marked
/// as they pass through.
pub const UnconfiguredGeneratedTextSink = struct {
    alloc: Allocator,
    config: *const Config,
    inner: UnitSink,
    ocr_enabled: bool = false,

    pub fn sink(self: *UnconfiguredGeneratedTextSink) UnitSink {
        return .{ .ptr = self, .on_begin = onBegin, .on_unit = onUnit, .on_end = onEnd };
    }

    fn onBegin(ptr: *anyopaque, info: StreamInfo) anyerror!void {
        const self: *UnconfiguredGeneratedTextSink = @ptrCast(@alignCast(ptr));
        self.ocr_enabled = ocrEnabledForRoute(self.config.*, info.route_type);
        try self.inner.on_begin(self.inner.ptr, info);
    }

    fn onUnit(ptr: *anyopaque, unit: *Unit) anyerror!void {
        const self: *UnconfiguredGeneratedTextSink = @ptrCast(@alignCast(ptr));
        try markUnconfiguredGeneratedUnit(self.alloc, unit, self.ocr_enabled, self.config.transcription_enabled);
        try self.inner.on_unit(self.inner.ptr, unit);
    }

    fn onEnd(ptr: *anyopaque) anyerror!void {
        const self: *UnconfiguredGeneratedTextSink = @ptrCast(@alignCast(ptr));
        try self.inner.on_end(self.inner.ptr);
    }
};

pub fn renderPdfPagePngAlloc(alloc: Allocator, pdf_bytes: []const u8, page_number: usize, dpi: u16, max_pixels: u64) ![]u8 {
    return try pdf.renderPagePngAlloc(alloc, pdf_bytes, page_number, dpi, max_pixels);
}

pub const RenderedPdfPage = pdf.RenderedPagePng;
pub const RenderedPdfPageRaster = pdf.RenderedPageRaster;
pub const PdfPageRenderRequest = pdf.PageRenderRequest;
pub const PdfPageRenderGeometry = pdf.PageRenderGeometry;
pub const PreparedPdfPageRenderPlan = pdf.PreparedPageRenderPlan;
pub const PdfPageRenderExecutor = pdf.PageRenderExecutor;
pub const PdfPageRenderBatchOptions = pdf.PageRenderBatchOptions;
pub const default_pdf_render_bytes_per_pixel_reserve = pdf.default_render_bytes_per_pixel_reserve;
pub const RenderedPdfPageBatch = pdf.RenderedPageBatch;
pub const RenderedPdfPageRasterBatch = pdf.RenderedPageRasterBatch;
pub const PdfCancellationProbe = pdf.reader.CancellationProbe;
pub const PdfDecodeLimits = pdf.reader.DecodeLimits;

/// A stack-owned monotonic deadline suitable for synchronous native PDF
/// parsing and rendering. The owner must keep this value alive for as long as
/// a reader holds the returned probe.
pub const PdfOperationDeadline = struct {
    deadline_ns: u64,
    timeout_error: anyerror = error.PdfRenderTimeout,
    inspection_page: ?usize = null,
    owner: PdfCancellationProbe = .{},

    pub fn init(timeout_ms: u64) @This() {
        const timeout_ns = std.math.mul(u64, @max(timeout_ms, 1), std.time.ns_per_ms) catch std.math.maxInt(u64);
        return .{ .deadline_ns = platform_time.monotonicNs() +| timeout_ns };
    }

    fn isCancelled(context: ?*const anyopaque) bool {
        const self: *const @This() = @ptrCast(@alignCast(context orelse return true));
        self.owner.check() catch return true;
        return platform_time.monotonicNs() >= self.deadline_ns;
    }

    pub fn classifyError(self: *const @This(), err: anyerror) anyerror {
        if (err != error.Canceled and err != error.Cancelled) return err;
        const owner_outcome = self.owner.classifyError(err);
        if (owner_outcome != err) return owner_outcome;
        // A cancellation that outlived its operation must keep the owner's
        // identity even when both clocks are now expired.
        self.owner.check() catch return err;
        return if (platform_time.monotonicNs() >= self.deadline_ns) self.timeout_error else err;
    }

    fn checkOwner(self: *const @This()) !void {
        self.owner.check() catch |err| return self.owner.classifyError(err);
    }

    fn beginDownstream(self: *const @This()) !u64 {
        try self.checkOwner();
        const now = platform_time.monotonicNs();
        if (now >= self.deadline_ns) return self.timeout_error;
        return now;
    }

    fn endDownstream(self: *@This(), started_ns: u64) !void {
        self.excludeDownstreamTime(started_ns, platform_time.monotonicNs());
        try self.checkOwner();
    }

    fn excludeDownstreamTime(self: *@This(), started_ns: u64, finished_ns: u64) void {
        // Keep the total inspection budget across pages. Only time spent
        // outside the reader (e.g. in OCR) is excluded from that budget.
        if (started_ns < self.deadline_ns)
            self.deadline_ns +|= finished_ns -| started_ns;
    }

    fn cancellationError(raw: ?*const anyopaque, err: anyerror) anyerror {
        const self: *const @This() = @ptrCast(@alignCast(raw orelse return err));
        return self.classifyError(err);
    }

    pub fn probe(self: *const @This()) PdfCancellationProbe {
        return .{ .context = self, .is_cancelled_fn = isCancelled, .cancellation_error_fn = cancellationError };
    }
};

test "PDF inspection budget excludes downstream time without replenishing work" {
    var budget: PdfOperationDeadline = .{ .deadline_ns = 110, .timeout_error = error.PdfInspectionTimeout };
    budget.excludeDownstreamTime(104, 204);
    try std.testing.expectEqual(@as(u64, 210), budget.deadline_ns);
    budget.excludeDownstreamTime(208, 308);
    try std.testing.expectEqual(@as(u64, 310), budget.deadline_ns);
    budget.excludeDownstreamTime(311, 411);
    try std.testing.expectEqual(@as(u64, 310), budget.deadline_ns);
}

pub fn recordPdfRenderQualityWarningAlloc(alloc: Allocator, unit: *Unit, rendered: anytype) !void {
    if (rendered.quality == .native) return;
    const fallback_groups = if (rendered.diagnostics) |diagnostics| diagnostics.fallback_text_groups else 0;
    const fallback_reason = if (rendered.diagnostics) |diagnostics|
        if (diagnostics.first_fallback_reason) |reason| @tagName(reason) else "none"
    else
        "none";
    const quality_name = @tagName(rendered.quality);
    const warning = if (unit.extraction_warning) |existing|
        try std.fmt.allocPrint(alloc, "{s};pdf_render_quality:{s}:fallback_groups={d}:reason={s}", .{ existing, quality_name, fallback_groups, fallback_reason })
    else
        try std.fmt.allocPrint(alloc, "pdf_render_quality:{s}:fallback_groups={d}:reason={s}", .{ quality_name, fallback_groups, fallback_reason });
    if (unit.extraction_warning) |existing| alloc.free(existing);
    unit.extraction_warning = warning;
}

pub const PdfRenderSession = struct {
    parsed: pdf.reader.Reader,
    render_fork_template: ?pdf.reader.RenderForkTemplate = null,
    /// A document-local high-water hint, not a new limit or a global cache.
    /// Includes actual allocator backing/fragmentation, fonts and page work.
    render_worker_scratch_hint: usize = 0,

    pub fn init(alloc: Allocator, pdf_bytes: []const u8) !PdfRenderSession {
        return try initWithDecodeLimits(alloc, pdf_bytes, .{});
    }

    pub fn initWithDecodeLimits(alloc: Allocator, pdf_bytes: []const u8, decode_limits: pdf.reader.DecodeLimits) !PdfRenderSession {
        return .{ .parsed = try pdf.reader.Reader.initWithDecodeLimits(alloc, pdf_bytes, decode_limits) };
    }

    pub fn initWithDecodeLimitsAndCancellation(alloc: Allocator, pdf_bytes: []const u8, decode_limits: pdf.reader.DecodeLimits, cancellation: PdfCancellationProbe) !PdfRenderSession {
        return .{ .parsed = try pdf.reader.Reader.initWithDecodeLimitsAndCancellation(alloc, pdf_bytes, decode_limits, cancellation) };
    }

    /// Fork a session that the owner may still use for serial rendering.
    /// Refresh its template before taking the snapshot for this reader.
    fn initFromPrepared(alloc: Allocator, source: *PdfRenderSession, cancellation: PdfCancellationProbe) !PdfRenderSession {
        try source.ensureRenderForkTemplate(cancellation);
        return initFromFrozen(alloc, source, cancellation);
    }

    /// Fork a published source without refreshing its shared metadata. The
    /// owner must prepare the template before publication and keep the source
    /// alive and immutable until all readers release their borrows.
    pub fn initFromFrozen(alloc: Allocator, source: *const PdfRenderSession, cancellation: PdfCancellationProbe) !PdfRenderSession {
        const template = if (source.render_fork_template) |*value| value else return error.PdfSourceNotPrepared;
        return .{ .parsed = try template.instantiate(alloc, cancellation) };
    }

    pub fn deinit(self: *PdfRenderSession) void {
        if (self.render_fork_template) |*template| template.deinit();
        self.parsed.deinit();
        self.* = undefined;
    }

    pub fn setCancellationProbe(self: *PdfRenderSession, probe: PdfCancellationProbe) void {
        self.parsed.setCancellationProbe(probe);
    }

    pub fn setDecodeLimits(self: *PdfRenderSession, decode_limits: pdf.reader.DecodeLimits) !void {
        if (self.render_fork_template) |*template| template.deinit();
        self.render_fork_template = null;
        try self.parsed.setDecodeLimits(decode_limits);
    }

    pub fn prepareForBatchRendering(self: *PdfRenderSession) !void {
        try self.ensureRenderForkTemplate(self.parsed.cancellationProbe());
    }

    pub fn pageCount(self: *PdfRenderSession) !usize {
        return try self.parsed.pageCount();
    }

    pub fn planPageRenderGeometry(self: *PdfRenderSession, request: PdfPageRenderRequest) !PdfPageRenderGeometry {
        return try pdf.planParsedPageRenderGeometry(&self.parsed, request);
    }

    pub fn preparePageRenderPlan(self: *PdfRenderSession, request: PdfPageRenderRequest) !PreparedPdfPageRenderPlan {
        return try pdf.prepareParsedPageRenderPlan(&self.parsed, request);
    }

    pub fn prepareAdmittedPageRenderPlan(self: *PdfRenderSession, request: PdfPageRenderRequest, options: PdfPageRenderBatchOptions, raster: bool) !PreparedPdfPageRenderPlan {
        return try pdf.prepareAdmittedPageRenderPlan(&self.parsed, request, options, if (raster) .raster else .png);
    }

    pub fn estimatePreparedWaveScratchBytes(
        self: *const PdfRenderSession,
        plans: []const PreparedPdfPageRenderPlan,
        max_parallel_pages: usize,
        bytes_per_pixel_reserve: usize,
    ) !usize {
        const geometry_estimate = try pdf.estimatePreparedPageRenderWaveScratchBytes(
            &self.parsed,
            plans,
            max_parallel_pages,
            bytes_per_pixel_reserve,
        );
        const learned_estimate = std.math.mul(usize, self.render_worker_scratch_hint, @min(plans.len, max_parallel_pages)) catch return error.RenderBatchAdmissionExceeded;
        return @max(geometry_estimate, learned_estimate);
    }

    pub fn renderPagePngAlloc(self: *PdfRenderSession, alloc: Allocator, page_number: usize, dpi: u16, max_pixels: u64) ![]u8 {
        return try pdf.renderParsedPagePngAlloc(alloc, &self.parsed, page_number, dpi, max_pixels);
    }

    pub fn renderPagePngAdaptiveAlloc(self: *PdfRenderSession, alloc: Allocator, page_number: usize, dpi: u16, max_pixels: u64, max_dimension: u32) !RenderedPdfPage {
        return self.renderPagePngAdaptiveWithSamplingAlloc(alloc, page_number, dpi, max_pixels, max_dimension, .auto);
    }

    pub fn renderPagePngAdaptiveWithSamplingAlloc(self: *PdfRenderSession, alloc: Allocator, page_number: usize, dpi: u16, max_pixels: u64, max_dimension: u32, sampling: pdf.ImageSamplingPolicy) !RenderedPdfPage {
        return try pdf.renderParsedPagePngAdaptiveWithProfileAlloc(alloc, &self.parsed, page_number, dpi, max_pixels, max_dimension, sampling.profile());
    }

    pub fn renderPagesBatchAlloc(self: *PdfRenderSession, alloc: Allocator, requests: []const PdfPageRenderRequest, options: PdfPageRenderBatchOptions) !RenderedPdfPageBatch {
        try self.ensureRenderForkTemplate(options.cancellation);
        var cached_options = options;
        cached_options.fork_template = &self.render_fork_template.?;
        const batch = try pdf.renderParsedPagesBatchAlloc(alloc, &self.parsed, requests, cached_options);
        self.recordRenderScratch(batch.peak_worker_scratch_bytes);
        return batch;
    }

    pub fn renderPreparedPagesBatchAlloc(self: *PdfRenderSession, alloc: Allocator, plans: []const PreparedPdfPageRenderPlan, options: PdfPageRenderBatchOptions) !RenderedPdfPageBatch {
        try self.ensureRenderForkTemplate(options.cancellation);
        var cached_options = options;
        cached_options.fork_template = &self.render_fork_template.?;
        const batch = try pdf.renderPreparedPagesBatchAlloc(alloc, &self.parsed, plans, cached_options);
        self.recordRenderScratch(batch.peak_worker_scratch_bytes);
        return batch;
    }

    pub fn renderPreparedPagesRasterBatchAlloc(self: *PdfRenderSession, alloc: Allocator, plans: []const PreparedPdfPageRenderPlan, options: PdfPageRenderBatchOptions) !RenderedPdfPageRasterBatch {
        try self.ensureRenderForkTemplate(options.cancellation);
        var cached_options = options;
        cached_options.fork_template = &self.render_fork_template.?;
        const batch = try pdf.renderPreparedPagesRasterBatchAlloc(alloc, &self.parsed, plans, cached_options);
        self.recordRenderScratch(batch.peak_worker_scratch_bytes);
        return batch;
    }

    fn recordRenderScratch(self: *PdfRenderSession, peak: usize) void {
        self.render_worker_scratch_hint = @max(self.render_worker_scratch_hint, peak +| (peak / 8));
    }

    fn ensureRenderForkTemplate(self: *PdfRenderSession, cancellation: PdfCancellationProbe) !void {
        if (self.render_fork_template) |*template|
            try template.refreshFrom(&self.parsed, cancellation)
        else
            self.render_fork_template = try self.parsed.prepareRenderForkTemplate(self.parsed.allocator(), cancellation);
    }
};

pub fn ocrPagePartsJsonAlloc(alloc: Allocator, config: Config, route_type: []const u8, source_content_type: []const u8, unit: Unit, png: []const u8) ![]u8 {
    const encoded_len = std.base64.standard.Encoder.calcSize(png.len);
    const encoded = try alloc.alloc(u8, encoded_len);
    defer alloc.free(encoded);
    _ = std.base64.standard.Encoder.encode(encoded, png);
    const prompt = effectiveOcrPrompt(config);
    return try std.json.Stringify.valueAlloc(alloc, .{
        .{ .type = "text", .text = prompt },
        .{ .type = "media", .mime_type = "image/png", .data = encoded },
        .{ .type = "metadata", .schema = "antfly.document_generated_text_request.v1", .route_type = route_type, .source_content_type = source_content_type, .unit_id = unit.unit_id, .page_number = unit.page_number, .page_label = unit.page_label, .page_bbox = unit.page_bbox, .page_rotation = unit.page_rotation },
    }, .{});
}

pub fn ocrPagePartsMetadataJsonAlloc(alloc: Allocator, config: Config, route_type: []const u8, source_content_type: []const u8, unit: Unit) ![]u8 {
    const prompt = effectiveOcrPrompt(config);
    return try std.json.Stringify.valueAlloc(alloc, .{
        .{ .type = "text", .text = prompt },
        .{ .type = "metadata", .schema = "antfly.document_generated_text_request.v1", .route_type = route_type, .source_content_type = source_content_type, .unit_id = unit.unit_id, .page_number = unit.page_number, .page_label = unit.page_label, .page_bbox = unit.page_bbox, .page_rotation = unit.page_rotation },
    }, .{});
}

pub fn rebaseUnitCharOffsets(units: []Unit) void {
    var cursor: usize = 0;
    for (units) |*unit| {
        unit.char_start = std.math.cast(u32, cursor);
        cursor += unit.text.len;
        unit.char_end = std.math.cast(u32, cursor);
    }
}

pub const TextRegion = struct {
    span: [2]u32,
    bbox: [4]f64,
    font_size: ?f64 = null,
    bold: ?bool = null,
    italic: ?bool = null,
};

pub const TextBlock = pdf.text_structure.Block;
pub const NativeTextPolicy = pdf.reader.TextExtractionPolicy;

pub const NativeTextSemanticCoverage = enum {
    text_only,
    partial,
    unknown,
};

/// Native extraction completion is independent of semantic alignment and
/// content heuristics. Policy-excluded runs remain reflected in the counters.
pub const NativeTextDiagnostics = struct {
    startxref_corrected: bool = false,
    glyph_mappings: ?pdf.reader.GlyphMappings = null,
    policy: NativeTextPolicy = .page,
    extraction_complete: bool = true,
    semantic_coverage: NativeTextSemanticCoverage = .text_only,
    actual_text_replacements: usize = 0,
    outside_page_runs: usize = 0,
    invisible_runs: usize = 0,
    unaligned_runs: usize = 0,
    unsupported_ordering_runs: usize = 0,
    source_run_count: usize = 0,
    emitted_run_count: usize = 0,
    outside_page_spans: usize = 0,
    invisible_spans: usize = 0,
    unpositioned_spans: usize = 0,
    actual_text_incomplete: bool = false,
    outline_fallback: bool = false,
    has_nontext_visual: bool = false,
    has_unrendered_annotations: bool = false,
};

pub const OcrRegionCoordinateSpace = enum {
    unknown,
    image_pixels_top_left,
};

/// Borrowed Reader region metadata. The runtime parser owns `text`; this type
/// only defines the validated handoff into document coordinates.
pub const OcrReaderRegion = struct {
    text: []const u8,
    bbox: ?[4]f64 = null,
    coordinate_space: OcrRegionCoordinateSpace = .unknown,
};

const speaker_mask = @import("../../../chunking/speaker_mask.zig");

/// One transcript phrase: the byte range it occupies in the unit text and
/// its offsets in the recording, so chunks cut from the text can carry the
/// moment they came from.
pub const TranscriptSpan = struct {
    char_start: u32,
    char_end: u32,
    start_ms: u64,
    end_ms: u64,
    /// Which speaker said this, when the provider diarized the recording:
    /// an index into the speakers of this transcript, numbered in order of
    /// first appearance. Providers label speakers differently (`SPEAKER_00`
    /// locally, a bare number from Vertex), so the index is what is stored
    /// and `speakerLabel` renders it; keeping the span free of owned text
    /// also keeps every caller that copies or frees spans unchanged.
    speaker_index: ?u8 = null,
    speakers: u8 = 0,
    extra_speakers: ?speaker_mask.Extra = null,

    pub fn speakerBits(self: *const TranscriptSpan) u256 {
        return speaker_mask.bits(self.speakers, self.extra_speakers);
    }
};

fn speakerBit(index: ?u8) u256 {
    return @as(u256, 1) << (index orelse return 0);
}

/// The stable label for a speaker index: `SPEAKER_00`, `SPEAKER_01`, ...
/// The buffer must hold at least 11 bytes.
pub fn speakerLabel(buf: []u8, index: u8) []const u8 {
    return std.fmt.bufPrint(buf, "SPEAKER_{d:0>2}", .{index}) catch unreachable;
}

/// Speakers named in `spans`, as a count: indexes run 0..count-1.
pub fn transcriptSpeakerCount(spans: []const TranscriptSpan) u8 {
    var count: u8 = 0;
    for (spans) |span| {
        if (span.speaker_index) |index| count = @max(count, index +| 1);
        const mask = span.speakerBits();
        if (mask != 0) count = @max(count, @as(u8, @intCast(@min(255, 256 - @clz(mask)))));
    }
    return count;
}

/// A word as a provider reports it inside a phrase, with its offsets.
pub const TranscriptWordInput = struct {
    text: []const u8,
    start_ms: u64,
    end_ms: u64,
};

/// A transcript phrase as a provider reports it: text plus its offsets, and
/// the timed words inside it when the provider has them.
pub const TranscriptSegmentInput = struct {
    text: []const u8,
    start_ms: u64,
    end_ms: u64,
    words: []const TranscriptWordInput = &.{},
    /// The provider's speaker label for this phrase, if it diarized.
    speaker: ?[]const u8 = null,
    /// Every speaker label heard during the phrase, for overlapping speech.
    /// `speaker`'s label need not be repeated here.
    speakers: []const []const u8 = &.{},
};

/// Locates each phrase inside the transcript text, in order, and returns the
/// spans found. Providers join phrases with single spaces, so a sequential
/// search from the previous phrase's end recovers the byte ranges without
/// assuming exact join rules; the walk stops at the first phrase that cannot
/// be found, since later offsets would be unreliable.
///
/// A phrase that carries timed words is split at sentence ends (`.`, `?`,
/// `!`) into finer spans, each timed by its first and last word. Whisper
/// often returns one phrase for a whole 30 s window, and a chunk cut from the
/// middle of it would otherwise inherit the entire window's range.
pub fn transcriptSpansFromSegmentsAlloc(alloc: Allocator, text: []const u8, segments: []const TranscriptSegmentInput) ![]TranscriptSpan {
    var spans = std.ArrayListUnmanaged(TranscriptSpan).empty;
    errdefer spans.deinit(alloc);
    var speakers = SpeakerIndexer{};
    var cursor: usize = 0;
    // The cursor is a verified position only while every phrase so far has
    // been found: it is the end of the last one. A phrase the provider
    // worded differently from the transcript breaks that, because the text
    // it covered is still ahead of the cursor and nothing says how much.
    var cursor_verified = true;
    for (segments) |segment| {
        const phrase = std.mem.trim(u8, segment.text, " \t\r\n");
        if (phrase.len == 0) continue;
        const found = std.mem.indexOfPos(u8, text, cursor, phrase) orelse {
            // Skipping costs this phrase its timing; abandoning the walk
            // would cost every later phrase too.
            cursor_verified = false;
            continue;
        };
        if (!cursor_verified) {
            // With the cursor adrift, the first match may belong to text the
            // skipped phrase covered. Only a phrase that occurs once in
            // what is left is certainly the right one; anything repeated
            // stays untimed rather than being pinned to the wrong moment.
            if (std.mem.indexOfPos(u8, text, found + 1, phrase) != null) continue;
            cursor_verified = true;
        }
        const start = found;
        const end = start + phrase.len;
        // Consume even an untimed phrase so a later repetition cannot
        // inherit its offsets. Keep the text, but never invent a clock.
        if (segment.end_ms <= segment.start_ms) {
            cursor = end;
            continue;
        }
        const segment_end_ms = segment.end_ms;
        const speaker_index = speakers.indexOf(segment.speaker);
        var speaker_bits = speakerBit(speaker_index);
        for (segment.speakers) |label| speaker_bits |= speakerBit(speakers.indexOf(label));
        if (!try appendWordSentenceSpans(alloc, &spans, text[0..end], start, segment, segment_end_ms, speaker_index, speaker_bits)) {
            try spans.append(alloc, .{
                .char_start = std.math.cast(u32, start) orelse break,
                .char_end = std.math.cast(u32, end) orelse break,
                .start_ms = segment.start_ms,
                .end_ms = segment_end_ms,
                .speaker_index = speaker_index,
                .speakers = @truncate(speaker_bits),
                .extra_speakers = speaker_mask.extra(speaker_bits),
            });
        }
        cursor = end;
    }
    return try spans.toOwnedSlice(alloc);
}

/// Numbers speaker labels in order of first appearance. The labels
/// themselves are borrowed from the provider's response, which outlives the
/// call, and only the resulting index is stored.
const SpeakerIndexer = struct {
    labels: [max_speakers][]const u8 = undefined,
    count: u8 = 0,

    /// A transcript with more distinct speakers than this is a provider
    /// fault, not a meeting; the rest go unlabelled rather than growing the
    /// table without bound.
    const max_speakers: u8 = 64;

    fn indexOf(self: *SpeakerIndexer, label: ?[]const u8) ?u8 {
        const raw = label orelse return null;
        const trimmed = std.mem.trim(u8, raw, " \t\r\n");
        if (trimmed.len == 0) return null;
        for (self.labels[0..self.count], 0..) |known, i| {
            if (std.mem.eql(u8, known, trimmed)) return @intCast(i);
        }
        if (self.count == max_speakers) return null;
        self.labels[self.count] = trimmed;
        self.count += 1;
        return self.count - 1;
    }
};

/// Splits one phrase into sentence spans using its timed words. Returns
/// false, appending nothing, when the phrase has no usable words, so the
/// caller falls back to a single span for the whole phrase.
fn appendWordSentenceSpans(
    alloc: Allocator,
    spans: *std.ArrayListUnmanaged(TranscriptSpan),
    text: []const u8,
    phrase_start: usize,
    segment: TranscriptSegmentInput,
    segment_end_ms: u64,
    speaker_index: ?u8,
    speaker_bits: u256,
) !bool {
    if (segment.words.len == 0) return false;
    const first_len = spans.items.len;
    errdefer spans.shrinkRetainingCapacity(first_len);
    var cursor = phrase_start;
    var group_start: ?usize = null;
    var group_start_ms: u64 = 0;
    var group_end: usize = 0;
    var group_end_ms: u64 = 0;
    var previous_start_ms = segment.start_ms;
    for (segment.words, 0..) |word, index| {
        const spelled = std.mem.trim(u8, word.text, " \t\r\n");
        if (spelled.len == 0) continue;
        // Word timing is usable only when it covers the complete phrase.
        // Searching ahead can silently attach a repeated word to the wrong time.
        const remaining = std.mem.trimStart(u8, text[cursor..], &std.ascii.whitespace);
        if (!std.mem.startsWith(u8, remaining, spelled) or word.end_ms <= word.start_ms or word.start_ms < previous_start_ms) {
            spans.shrinkRetainingCapacity(first_len);
            return false;
        }
        previous_start_ms = word.start_ms;
        const start = text.len - remaining.len;
        const end = start + spelled.len;
        if (group_start == null) {
            group_start = start;
            group_start_ms = @min(@max(word.start_ms, segment.start_ms), segment_end_ms);
        }
        group_end = end;
        group_end_ms = @min(@max(word.end_ms, group_start_ms), segment_end_ms);
        cursor = end;
        const last = index + 1 == segment.words.len;
        if (last or endsSentence(spelled)) {
            try spans.append(alloc, .{
                .char_start = std.math.cast(u32, group_start.?) orelse return error.Overflow,
                .char_end = std.math.cast(u32, group_end) orelse return error.Overflow,
                .start_ms = group_start_ms,
                .end_ms = group_end_ms,
                .speaker_index = speaker_index,
                .speakers = @truncate(speaker_bits),
                .extra_speakers = speaker_mask.extra(speaker_bits),
            });
            group_start = null;
        }
    }
    if (group_start) |start| {
        try spans.append(alloc, .{
            .char_start = std.math.cast(u32, start) orelse return error.Overflow,
            .char_end = std.math.cast(u32, group_end) orelse return error.Overflow,
            .start_ms = group_start_ms,
            .end_ms = group_end_ms,
            .speaker_index = speaker_index,
            .speakers = @truncate(speaker_bits),
            .extra_speakers = speaker_mask.extra(speaker_bits),
        });
    }
    // If the word clock collapsed, use the actual phrase interval
    // for the entire phrase. Do not leave a mix of both resolutions.
    for (spans.items[first_len..]) |span| {
        if (span.end_ms <= span.start_ms) {
            spans.shrinkRetainingCapacity(first_len);
            return false;
        }
    }
    if (cursor != text.len) {
        spans.shrinkRetainingCapacity(first_len);
        return false;
    }
    return true;
}

fn endsSentence(word: []const u8) bool {
    var i = word.len;
    while (i > 0) : (i -= 1) {
        switch (word[i - 1]) {
            '"', '\'', ')', ']' => continue,
            '.', '?', '!' => return true,
            else => return false,
        }
    }
    return false;
}

/// Gives every chunk cut from a transcribed unit the recording offsets of
/// the phrases it overlaps: the start of the first overlapping phrase and
/// the end of the last. Chunks without byte offsets, and units without
/// spans, are left untouched.
pub fn applyTranscriptTiming(alloc: Allocator, unit: Unit, chunks: anytype) !void {
    if (unit.transcript_spans.len == 0) return;
    for (chunks) |*chunk| {
        const start = chunk.start_offset orelse continue;
        const end = chunk.end_offset orelse continue;
        if (end <= start) continue;
        var first: ?u64 = null;
        var last: ?u64 = null;
        // Every speaker heard in a span the chunk overlaps, dense index bits.
        var heard: @import("speaker_times.zig").Times = .{};
        // False when the chunk straddles a turn (more than one speaker
        // heard), or holds speech no span claims: a phrase the provider
        // worded differently is skipped when spans are built, and crediting
        // the chunk to the speakers on either side of it would put words in
        // their mouths. `_speakers` is unaffected by either: everyone heard
        // in a span the chunk covers is listed, coverage gaps or not.
        var coverage_ok = true;
        var covered_to = start;
        // Spans are disjoint and ordered in text coordinates. Seek directly
        // to this chunk so long recordings do not scan every phrase per chunk.
        var low: usize = 0;
        var high: usize = unit.transcript_spans.len;
        while (low < high) {
            const mid = low + (high - low) / 2;
            if (unit.transcript_spans[mid].char_end <= start) low = mid + 1 else high = mid;
        }
        for (unit.transcript_spans[low..]) |span| {
            if (span.char_start >= end) break;
            if (span.char_end <= start or span.char_start >= end) continue;
            if (first == null) first = span.start_ms;
            last = span.end_ms;
            if (span.char_start > covered_to and
                !isBlankRange(unit.text, covered_to, span.char_start)) coverage_ok = false;
            covered_to = @max(covered_to, span.char_end);
            const span_bits = speakerBit(span.speaker_index) | span.speakerBits();
            if (span_bits == 0) {
                coverage_ok = false;
            } else {
                heard.add(span_bits, span.end_ms -| span.start_ms);
            }
        }
        if (covered_to < end and !isBlankRange(unit.text, covered_to, end)) coverage_ok = false;
        if (first) |value| chunk.start_time_ms = @floatFromInt(value);
        if (last) |value| chunk.end_time_ms = @floatFromInt(value);
        try heard.stamp(alloc, chunk, coverage_ok);
    }
}

/// Whether `text[from..to)` holds nothing but whitespace. Offsets past the
/// end of the text count as blank: there is no speech there to attribute.
fn isBlankRange(text: []const u8, from: u32, to: u32) bool {
    if (to <= from or from >= text.len) return true;
    const limit = @min(@as(usize, to), text.len);
    for (text[from..limit]) |byte| {
        if (!std.ascii.isWhitespace(byte)) return false;
    }
    return true;
}
pub const RenderPolicy = pdf.RenderPolicy;
pub const ImageSamplingPolicy = pdf.ImageSamplingPolicy;
pub const PageReview = struct {
    reviewer: []const u8,
    source_generation: u64,
    base_text_bytes: u32,
    base_region_count: u32,
    coverage: enum { partial } = .partial,

    pub fn clone(self: PageReview, a: Allocator) !PageReview {
        var copy = self;
        copy.reviewer = try a.dupe(u8, self.reviewer);
        return copy;
    }
};

/// Request provenance, separate from the attribution of the selected text.
/// One recovery pass uses the same configured selector for all of its crops.
pub const Recovery = struct {
    configured_model_sha256: [64]u8,
    calls: u8,
    outcome: enum { recovered, partial, rejected, failed, review },
    route: enum { regions, photo, contact_sheet, quality_retry, detected },

    pub fn init(model: []const u8, calls: u8, route: @FieldType(Recovery, "route"), outcome: @FieldType(Recovery, "outcome")) Recovery {
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(model, &digest, .{});
        return .{ .configured_model_sha256 = std.fmt.bytesToHex(digest, .lower), .calls = calls, .route = route, .outcome = outcome };
    }
};

pub const Unit = struct {
    grounded_page_json: ?[]u8 = null,
    ocr_recovery: ?Recovery = null,
    page_review: ?PageReview = null,
    /// Canonical JSON for the native grid. Owned like the other unit payloads.
    tables_json: ?[]u8 = null,
    unit_id: []u8,
    unit_type: []u8,
    text: []u8,
    method: []u8,
    source_path: ?[]u8 = null,
    extraction_status: ?[]u8 = null,
    source_sha256: ?[]u8 = null,
    byte_length: ?u64 = null,
    native_text_quality: ?TextQuality = null,
    native_text_diagnostics: ?NativeTextDiagnostics = null,
    ocr_used: bool = false,
    ocr_attempted: bool = false,
    ocr_render_dpi: ?u16 = null,
    ocr_render_policy: ?pdf.RenderPolicy = null,
    ocr_effective_render_dpi: ?u16 = null,
    ocr_rendered_width: ?u32 = null,
    ocr_rendered_height: ?u32 = null,
    ocr_rendered_bytes: ?u64 = null,
    ocr_failure_stage: ?[]u8 = null,
    reader_model: ?[]u8 = null,
    reader_revision: ?[]u8 = null,
    /// Canonical accepted reader spans for text with several contributors.
    reader_provenance_json: ?[]u8 = null,
    ocr_failure_retryable: ?bool = null,
    ocr_trigger_reasons: ?[]u8 = null,
    ocr_embedded_quality: ?[]u8 = null,
    ocr_output_quality: ?[]u8 = null,
    ocr_confidence: ?f64 = null,
    ocr_bbox: ?[4]f64 = null,
    transcript_used: bool = false,
    transcript_confidence: ?f64 = null,
    /// Phrase timing for transcribed units; empty for everything else.
    transcript_spans: []TranscriptSpan = &.{},
    extraction_warning: ?[]u8 = null,
    page_number: ?u32 = null,
    page_label: ?[]u8 = null,
    page_bbox: ?[4]f64 = null,
    page_rotation: ?i32 = null,
    text_regions: []TextRegion = &.{},
    text_blocks: []TextBlock = &.{},
    char_start: ?u32 = null,
    char_end: ?u32 = null,

    // One owner contract for the provider, client, staging and retry cache.
    // All direct slices are owned. Nested owners require an explicit case.
    pub fn clone(alloc: Allocator, unit: Unit) !Unit {
        var out = Unit{ .unit_id = &.{}, .unit_type = &.{}, .method = &.{}, .text = &.{} };
        errdefer out.deinit(alloc);
        inline for (@typeInfo(Unit).@"struct".field_names, @typeInfo(Unit).@"struct".field_types) |name, T| {
            const value = @field(unit, name);
            @field(out, name) = switch (@typeInfo(T)) {
                .pointer => |ptr| try alloc.dupe(ptr.child, value),
                .optional => |op| if (value) |v| switch (@typeInfo(op.child)) {
                    .pointer => |ptr| try alloc.dupe(ptr.child, v),
                    else => if (op.child == PageReview) try v.clone(alloc) else v,
                } else null,
                else => value,
            };
        }
        return out;
    }

    pub fn ownedBytes(unit: Unit) usize {
        var total: usize = 0;
        inline for (@typeInfo(Unit).@"struct".field_names, @typeInfo(Unit).@"struct".field_types) |name, T| {
            const value = @field(unit, name);
            switch (@typeInfo(T)) {
                .pointer => |ptr| total +|= value.len *| @sizeOf(ptr.child),
                .optional => |op| if (value) |v| switch (@typeInfo(op.child)) {
                    .pointer => |ptr| {
                        total +|= v.len *| @sizeOf(ptr.child);
                    },
                    else => {
                        if (op.child == PageReview) total +|= v.reviewer.len;
                    },
                },
                else => {},
            }
        }
        return total;
    }

    pub fn deinit(self: *Unit, alloc: Allocator) void {
        inline for (@typeInfo(Unit).@"struct".field_names, @typeInfo(Unit).@"struct".field_types) |name, T| {
            const value = @field(self, name);
            switch (@typeInfo(T)) {
                .pointer => alloc.free(value),
                .optional => |op| if (value) |v| switch (@typeInfo(op.child)) {
                    .pointer => alloc.free(v),
                    else => {
                        if (op.child == PageReview) alloc.free(v.reviewer);
                    },
                },
                else => {},
            }
        }
        self.* = undefined;
    }
};

test "content aware OCR copies and charges owned evidence across the compute boundary" {
    const Case = struct {
        fn run(a: Allocator) !void {
            var bytes = "evidence".*;
            var regions = [_]TextRegion{.{ .span = .{ 0, 3 }, .bbox = .{ 1, 2, 3, 4 } }};
            var unit = Unit{ .unit_id = @constCast("page:1"), .unit_type = @constCast("page"), .text = @constCast("one"), .method = @constCast("ocr"), .reader_model = @constCast("reader"), .grounded_page_json = &bytes, .text_regions = &regions };
            var cloned = try Unit.clone(a, unit);
            defer cloned.deinit(a);
            try std.testing.expectEqualDeep(unit, cloned);
            bytes[0] = 'E';
            regions[0].span[1] = 2;
            unit.grounded_page_json = null;
            try std.testing.expectEqualStrings("evidence", cloned.grounded_page_json.?);
            try std.testing.expectEqual(@as(u32, 3), cloned.text_regions[0].span[1]);
            try std.testing.expectEqual(unit.ownedBytes() + bytes.len, cloned.ownedBytes());
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

/// Align known Reader regions to OCR UTF-8 text and invert the exact native PDF
/// raster transform. Unknown Reader conventions and compatibility-renderer
/// pixels deliberately remain ungrounded rather than receiving guessed boxes.
///
/// `grounded_text_len` limits alignment to a byte-identical OCR prefix. The
/// numeric-row hybrid uses this to leave appended embedded rows ungrounded.
pub fn mapOcrReaderRegionsAlloc(
    alloc: Allocator,
    final_text: []const u8,
    grounded_text_len: usize,
    regions: []const OcrReaderRegion,
    unit: Unit,
) ![]TextRegion {
    if (regions.len == 0 or grounded_text_len == 0 or grounded_text_len > final_text.len or
        !std.unicode.utf8ValidateSlice(final_text) or !isUtf8Boundary(final_text, grounded_text_len))
        return &.{};
    if (unit.extraction_warning) |warning| {
        if (std.mem.indexOf(u8, warning, "pdf_render_quality:compatibility_backend:") != null)
            return &.{};
    }
    const page_bbox = unit.page_bbox orelse return &.{};
    const effective_dpi = unit.ocr_effective_render_dpi orelse return &.{};
    const raster_width = unit.ocr_rendered_width orelse return &.{};
    const raster_height = unit.ocr_rendered_height orelse return &.{};
    const page_box = pdf.reader.PageBox{
        .min_x = page_bbox[0],
        .min_y = page_bbox[1],
        .max_x = page_bbox[2],
        .max_y = page_bbox[3],
    };

    var mapped = std.ArrayListUnmanaged(TextRegion).empty;
    defer mapped.deinit(alloc);
    var search_offset: usize = 0;
    const grounded_text = final_text[0..grounded_text_len];
    for (regions) |region| {
        if (region.text.len == 0 or !std.unicode.utf8ValidateSlice(region.text)) continue;
        const start = std.mem.indexOfPos(u8, grounded_text, search_offset, region.text) orelse continue;
        const end = start + region.text.len;
        if (!isUtf8Boundary(grounded_text, start) or !isUtf8Boundary(grounded_text, end)) continue;
        // A rejected box must still consume its text occurrence. Otherwise a
        // later repeated line would attach its box to an earlier ungrounded line.
        search_offset = end;
        if (region.coordinate_space != .image_pixels_top_left) continue;
        const page_region = pdf.nativeRasterBboxToPagePoints(
            page_box,
            effective_dpi,
            raster_width,
            raster_height,
            unit.page_rotation,
            region.bbox orelse continue,
        ) orelse continue;
        const span_start = std.math.cast(u32, start) orelse continue;
        const span_end = std.math.cast(u32, end) orelse continue;
        try mapped.append(alloc, .{ .span = .{ span_start, span_end }, .bbox = page_region });
    }
    return try mapped.toOwnedSlice(alloc);
}

fn isUtf8Boundary(text: []const u8, offset: usize) bool {
    return offset <= text.len and
        (offset == 0 or offset == text.len or text[offset] & 0xc0 != 0x80);
}

// Read only the final, machine-written suffix. A warning can also contain
// arbitrary text or barcode evidence, which must survive a continuation.
pub const RecoveryDiagnostic = struct {
    start: usize,
    cause: []const u8,
    calls: u8,
    preflight: bool,

    pub fn terminalSkip(self: @This()) bool {
        if (self.calls != 0) return false;
        inline for (.{ "unsupported_geometry", "unsupported_reader_media", "attachment_limit", "unpinned_reader", "missing_reference" }) |reason| {
            if (std.mem.eql(u8, self.cause, reason)) return true;
        }
        return false;
    }

    pub fn parse(warning: []const u8) ?@This() {
        const prefix = "; region_recovery=";
        const start = std.mem.lastIndexOf(u8, warning, prefix) orelse return null;
        const tail = warning[start + prefix.len ..];
        const mark = std.mem.indexOfScalar(u8, tail, ';') orelse return null;
        const preflight = "; region_preflight=true";
        const pending = std.mem.startsWith(u8, tail[mark..], preflight);
        const count_at = if (pending) mark + preflight.len else mark;
        const separator = "; region_calls=";
        if (mark == 0 or !std.mem.startsWith(u8, tail[count_at..], separator)) return null;
        const digits = tail[count_at + separator.len ..];
        if (digits.len != 1 or !std.ascii.isDigit(digits[0])) return null;
        return .{ .start = start, .cause = tail[0..mark], .calls = digits[0] - '0', .preflight = pending };
    }
};

// A failed invocation consumed its slot. Expiry between invocations
// leaves the next slot untouched. The receipt counts logical crop slots
// across attempts so repeated retries never shift a later box back to zero.
pub fn retryRegion(warning: []const u8, calls: u8) ?u8 {
    if (calls == 0 or calls > @import("ocr_region_recovery.zig").max_regions) return null;
    const diagnostic = RecoveryDiagnostic.parse(warning) orelse return null;
    if (diagnostic.calls != calls) return null;
    if (std.mem.eql(u8, diagnostic.cause, "RecoveryWindowElapsed")) return calls;
    inline for (.{ error.Timeout, error.ReadRequestTimeout, error.ReadExecutionTimeout, error.ReadModelLoadTimeout, error.InferenceCapacityUnavailable, error.InferenceUpstreamRateLimited }) |err|
        if (std.mem.eql(u8, diagnostic.cause, @errorName(err))) return if (diagnostic.preflight) calls else calls - 1;
    return null;
}

pub fn sameRotation(left: ?i32, right: ?i32) bool {
    return @mod(left orelse 0, 360) == @mod(right orelse 0, 360);
}

pub fn validRecoveryGeometry(unit: Unit) bool {
    const box = unit.page_bbox orelse return false;
    for (box) |v| if (!std.math.isFinite(v)) return false;
    return box[0] < box[2] and box[1] < box[3] and @mod(unit.page_rotation orelse 0, 90) == 0;
}

// The review histogram is a selection policy, independent of the persisted
// quality taxonomy. Earlier publications counted even completed alternates.
pub const review_selection_version = 2;

/// Derived exclusively from retained unit evidence. No model result grants
/// human verification, and a partial fragment review is never page approval.
pub const PageQuality = struct {
    version: u8 = 1,
    status: enum { unknown, accepted, recovered, needs_review, unresolved, failed } = .unknown,
    reasons: []const []const u8 = &.{},
    partial_review: bool = false,
    human_verified: bool = false,
    pub fn retryReason(self: @This(), u: Unit) ?@import("../types.zig").ReviewReason {
        if (self.status != .needs_review or self.partial_review or u.tables_json != null or !u.ocr_attempted or u.page_number == null or self.reasons.len == 0) return null;
        return std.meta.stringToEnum(@import("../types.zig").ReviewReason, self.reasons[0]);
    }

    // Matching the only visible stamp on a solid panel can avoid an
    // automatic second read. The page is still partial and needs review.
    fn matchedPanel(self: @This(), u: Unit) bool {
        return self.retryReason(u) == .footer_only and !u.ocr_used and u.extraction_warning == null and u.grounded_page_json != null and
            std.mem.startsWith(u8, u.ocr_trigger_reasons orelse "", @import("ocr_routing.zig").panel_prefix) and
            hasStampReceipt(u, "panel_footer_match");
    }

    pub fn plainReviewReason(self: @This(), u: Unit) bool {
        if (self.matchedPanel(u)) return false;
        return switch (self.retryReason(u) orelse return false) {
            .footer_only, .garbled_text, .table_fragment => true,
            .uncovered_text_regions => hasSheetGap(u),
            else => false,
        };
    }

    pub fn reviewReason(self: @This(), u: Unit, version: u8) ?@import("../types.zig").ReviewReason {
        const reason = self.retryReason(u) orelse return null;
        if (version == 1) return reason;
        if (self.matchedPanel(u)) return null;
        if (@import("pdf_corroboration.zig").requested(u) or std.mem.eql(u8, u.method, "ocr_retained")) return null;
        // Legacy photo candidates still need one local projection against
        // the verified native stamp. Quarantined prose alone cannot trigger
        // a fresh reader guess, even when the original had no grounding.
        if (std.mem.eql(u8, u.method, "ocr_photo_candidate") and !hasUncoveredDetection(u))
            return if (legacyPhotoFooter(u) != null) reason else null;
        if (hasReviewCrop(u) or (hasGeneratedFigure(u) and !hasLocalizedOmission(u))) return null;
        if (u.grounded_page_json == null) return reason;
        // Grounded review preserves the primary. Only an interrupted read
        // can resume an alternate, never an accepted or rejected suggestion.
        const detected = hasUncoveredDetection(u);
        if (!detected and !self.plainReviewReason(u)) return reason;
        if (detected and (!hasLocalizedOmission(u) or reason == .identifier_disagreement)) return null;
        if (!validRecoveryGeometry(u) or (!detected and !hasMeaningfulOcrContent(u.text))) return null;
        const warning = u.extraction_warning orelse "";
        if (u.ocr_recovery) |receipt| {
            const route: @FieldType(Recovery, "route") = if (detected) .detected else .quality_retry;
            if (receipt.outcome != .failed or receipt.route != route or retryRegion(warning, receipt.calls) == null) return null;
        } else {
            if (hasGroundedCandidate(u)) return null;
            if (RecoveryDiagnostic.parse(warning)) |skip| {
                // A rolling upgrade can retain the diagnostic but omit
                // the structured receipt. Never guess the crop cursor.
                if (skip.calls != 0 or skip.terminalSkip()) return null;
            }
        }
        return reason;
    }
};

// A migration can append literal comparisons to the quality object.
// Only accept a top-level flag, independent of JSON field order.
fn hasStampReceipt(u: Unit, comptime key: []const u8) bool {
    const raw = u.ocr_output_quality orelse return false;
    if (raw.len > 8192 or std.mem.indexOf(u8, raw, "\"" ++ key ++ "\"") == null) return false;
    var storage: [2048]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&storage);
    const flags = record_reader.parseFromSliceLeaky(struct { panel_footer_match: bool = false, sparse_footer_match: bool = false, grounded_sheet_gap: bool = false, conflicting_label_boxes: bool = false }, bounded.allocator(), raw, .{ .ignore_unknown_fields = true }) catch return false;
    return @field(flags, key);
}

// A short native fragment cannot corroborate an entire image. Exclude
// structured and numeric data, image markup and explicit redactions.
pub fn shortStampFragment(prefix: []const u8) bool {
    return prefix.len != 0 and prefix.len <= 48 and std.mem.indexOfAny(u8, prefix, "\r\n\t|<>0123456789") == null and
        std.ascii.findIgnoreCase(prefix, "[redacted]") == null and !@import("pdf_evidence.zig").hasImageMarkup(prefix);
}

fn hasGroundedDescription(u: Unit) bool {
    return std.mem.indexOf(u8, u.grounded_page_json orelse "", "\"generated\":[{") != null;
}

// Some scans emit a vertical rule as one isolated "I" per line.
// Only use this shape to request better evidence. Never erase those
// glyphs, infer a blank page or corroborate them with a footer.
fn isolatedScanMarks(prefix: []const u8) bool {
    var lines = std.mem.tokenizeAny(u8, prefix, "\r\n");
    var count: usize = 0;
    while (lines.next()) |line| {
        const mark = std.mem.trim(u8, line, " \t");
        if (mark.len == 0) continue;
        if (mark.len != 1 or std.mem.indexOfScalar(u8, "Ii)(", mark[0]) == null or count == 4) return false;
        count += 1;
    }
    return count != 0;
}

// Hidden marks can mask an otherwise isolated footer. Preserve the
// native reading while deciding whether to request a review suggestion.
pub fn sparseHiddenStamp(u: Unit) ?[]const u8 {
    if (u.text.len > 128 or u.tables_json != null or u.page_number == null or u.ocr_used or
        (@hasField(Unit, "page_review") and u.page_review != null) or
        !std.mem.eql(u8, u.ocr_trigger_reasons orelse "", "too_short") or
        !@import("pdf_corroboration.zig").eligible(u.native_text_diagnostics orelse return null)) return null;
    const t = std.mem.trim(u8, u.text, &std.ascii.whitespace);
    const stamp = @import("pdf_evidence.zig").nativeStamp(t) orelse return null;
    if (!std.mem.endsWith(u8, t, stamp)) return null;
    const prefix = std.mem.trim(u8, t[0 .. t.len - stamp.len], &std.ascii.whitespace);
    if (prefix.len == 0 or prefix.len > 48) return null;
    // A caption with just the stamp as literal evidence cannot verify
    // even a plausible word from the hidden layer. Keep that word intact.
    if (hasGroundedDescription(u) and shortStampFragment(prefix)) return stamp;
    const view = std.unicode.Utf8View.init(prefix) catch return null;
    var it = view.iterator();
    var digits: usize = 0;
    var mark = false;
    while (it.nextCodepoint()) |cp| switch (cp) {
        ' ', '\r', '\n' => {},
        '.', ',', '•', '~', '\'', '"', '-', '_' => mark = true,
        '0'...'9' => {
            digits += 1;
            if (digits > 3) return null;
        },
        else => return null,
    };
    return if (mark and (digits == 0 or std.mem.indexOf(u8, prefix, "•") != null)) stamp else null;
}

/// A hidden running header and a visible footer do not corroborate any
/// content between them. In particular a region plan can spend its first
/// call on a rule or solid bar and abandon the only readable row. Require
/// a complete mapping to opposite margins before changing the retry view.
pub fn marginOnlyStamp(u: Unit) bool {
    if (u.text.len > 128 or u.tables_json != null or (u.page_rotation orelse 0) != 0 or
        !@import("pdf_corroboration.zig").eligible(u.native_text_diagnostics orelse return false)) return false;
    const bounds = u.page_bbox orelse return false;
    for (bounds) |v| if (!std.math.isFinite(v)) return false;
    if (!(bounds[0] < bounds[2] and bounds[1] < bounds[3])) return false;
    const height = bounds[3] - bounds[1];
    if (!std.math.isFinite(height)) return false;
    const text = std.mem.trim(u8, u.text, &std.ascii.whitespace);
    const id = @import("pdf_evidence.zig").nativeStamp(text) orelse return false;
    if (!std.mem.endsWith(u8, text, id)) return false;
    const header = std.mem.trimEnd(u8, text[0 .. text.len - id.len], &std.ascii.whitespace);
    const isolated = isolatedScanMarks(header);
    const edge_mark = isolated or (header.len == 1 and std.ascii.isAlphabetic(header[0]));
    if (header.len == 0 or header.len > 48 or (!isolated and std.mem.indexOfAny(u8, header, "\r\n\t|<>[]") != null) or
        (!edge_mark and !hasMeaningfulOcrContent(header)) or std.ascii.findIgnoreCase(header, "redact") != null) return false;
    const id_start = std.mem.trimEnd(u8, u.text, &std.ascii.whitespace).len - id.len;
    var end: usize = 0;
    for (u.text_regions) |region| {
        const start, const next = region.span;
        if (start < end or start >= next or next > u.text.len or
            std.mem.trim(u8, u.text[end..start], &std.ascii.whitespace).len != 0) return false;
        const b = region.bbox;
        if (!(b[0] < b[2] and b[1] < b[3] and b[0] < bounds[2] and b[2] > bounds[0] and b[1] < bounds[3] and b[3] > bounds[1])) return false;
        if (next <= id_start) {
            // Font ascenders and side bearings may overhang the media
            // box slightly. Require real overlap and bound the overhang.
            // A narrow rule can extend beyond the edge by its own
            // width. Never apply that allowance to a word or number.
            const slack = if (isolated) @min(b[2] - b[0], @min(6.0, height / 96)) else @min(2.0, height / 256);
            if (b[0] < bounds[0] - slack or b[2] > bounds[2] + slack or b[1] < bounds[1] or b[3] > bounds[3] + slack) return false;
            if (edge_mark) {
                const edge = (bounds[2] - bounds[0]) / 64;
                if (b[2] > bounds[0] + edge and b[0] < bounds[2] - edge) return false;
            } else if (b[1] < bounds[3] - height / 8) return false;
        } else if (start < id_start or b[3] > bounds[1] + height / 8 or b[1] < bounds[1] or b[0] < bounds[0] or b[2] > bounds[2]) return false;
        end = next;
    }
    return std.mem.trim(u8, u.text[end..], &std.ascii.whitespace).len == 0;
}

pub fn footerIdentifier(text: []const u8) bool {
    const s = std.mem.trim(u8, text, &std.ascii.whitespace);
    if (s.len < 8 or s.len > 32) return false;
    var prefix: usize = 0;
    while (prefix < s.len and std.ascii.isUpper(s[prefix])) prefix += 1;
    if (prefix < 2 or prefix > 10 or s.len - prefix < 6) return false;
    for (s[prefix..]) |c| if (!std.ascii.isDigit(c)) return false;
    return true;
}

pub fn uncertainIdentifier(text: []const u8) bool {
    var digits: usize = 0;
    for (text) |c| if (std.ascii.isDigit(c)) {
        digits += 1;
        if (digits >= 4) break;
    };
    if (digits < 4) return false;
    for ([_][]const u8{ "serial no", "serial number", "s/n:", "s/n ", "wwn:", "model:", "part no", "p/n:" }) |label| if (std.ascii.findIgnoreCase(text, label) != null) return true;
    return false;
}
// A crop need not include a footer. If it does, a substitution or
// transposition at the start of its prefix must not evade comparison.
// Preserve the existing same-series guard and also check the full numeric
// suffix. A distinct code with a different suffix may be a real label.
pub fn competingFooter(stamp: []const u8, candidate: []const u8) bool {
    if (!footerIdentifier(stamp) or !footerIdentifier(candidate)) return false;
    const a = std.mem.trim(u8, stamp, &std.ascii.whitespace);
    const b = std.mem.trim(u8, candidate, &std.ascii.whitespace);
    if (std.mem.eql(u8, a, b)) return false;
    return std.mem.eql(u8, a[0..2], b[0..2]) or
        std.mem.eql(u8, std.mem.trimStart(u8, a, std.ascii.uppercase), std.mem.trimStart(u8, b, std.ascii.uppercase));
}

// A conflicting stamp may be wrapped in emphasis or a table cell
// alongside a correct one. Scan for conflicts independently of the
// stricter evidence required to establish a positive match.
pub fn footerEvidence(stamp: []const u8, text: []const u8) enum { absent, echo, conflict } {
    var found = false;
    var tokens = std.mem.tokenizeAny(u8, text, " \t\r\n:|,;[]().!?<>\"'{}*_\x60/");
    while (tokens.next()) |token| {
        if (std.mem.eql(u8, stamp, token)) {
            found = true;
        } else if (competingFooter(stamp, token)) return .conflict;
    }
    return if (found) .echo else .absent;
}

pub fn identifiersConflict(old: []const u8, new: []const u8) bool {
    if (!footerIdentifier(old) and !uncertainIdentifier(old)) return false;
    if (old.len > 4096 or new.len > 65536) return true;
    if (footerIdentifier(old) and footerEvidence(std.mem.trim(u8, old, &std.ascii.whitespace), new) == .conflict) return true;
    const separators = " \t\r\n:|,;[]().!?<>\"'{}";
    var ids = std.mem.tokenizeAny(u8, old, separators);
    while (ids.next()) |id| {
        if (id.len < 4 or id.len > 64) continue;
        var digits: usize = 0;
        for (id) |c| if (std.ascii.isDigit(c)) {
            digits += 1;
        };
        if (digits < 3) continue;
        var found = false;
        var candidates = std.mem.tokenizeAny(u8, new, separators);
        while (candidates.next()) |value| {
            if (std.mem.eql(u8, id, value)) found = true else if (competingFooter(id, value)) return true;
        }
        if (!found) return true;
    }
    return false;
}
// Strip only a terminal machine outcome. Photo evidence may contain
// arbitrary printable Code 128 payloads, including the marker itself.
pub fn beforeRetry(warning: []const u8) []const u8 {
    inline for (.{ "reader_failed", "coverage_not_improved", "identifier_disagreement" }) |outcome| {
        const suffix = ";quality_retry=" ++ outcome;
        if (std.mem.endsWith(u8, warning, suffix)) return warning[0 .. warning.len - suffix.len];
    }
    return warning;
}

// OCR sometimes replaces every cell of a contact sheet with a Markdown
// image. Never count the generated image filenames as visible labels.
pub fn missingContactLabels(text: []const u8) bool {
    if (std.mem.indexOf(u8, text, "![") == null) return false;
    const counts = contactCounts(text);
    return counts.images >= 4 and counts.labels < (counts.images + 1) / 2;
}
pub fn numberedLabel(word: []const u8) bool {
    const dot = std.mem.lastIndexOfScalar(u8, word, '.') orelse return false;
    if (dot == 0 or !std.ascii.isDigit(word[dot - 1])) return false;
    for ([_][]const u8{ "jpg", "jpeg", "png", "tif", "tiff", "gif", "bmp", "heic", "webp", "cr2", "cr3", "nef", "arw", "dng", "psd", "dcr" }) |ext| {
        if (std.ascii.eqlIgnoreCase(word[dot + 1 ..], ext)) return true;
    }
    return false;
}

// Compare the grid in order. Only allow extra numbered labels between
// existing markup tokens. Never drop an existing cell, caption or identifier.
pub fn contactLabelsAdded(before: []const u8, after: []const u8) bool {
    var original = before;
    var candidate = after;
    var added = false;
    var pending_image = false;
    while (nextContactToken(&candidate)) |token| {
        var rest = original;
        if (nextContactToken(&rest)) |expected| {
            if (std.mem.eql(u8, expected, token)) {
                original = rest;
                if (std.mem.startsWith(u8, token, "![")) {
                    if (pending_image) return false;
                    pending_image = true;
                } else if (numberedLabel(token)) {
                    pending_image = false;
                } else if (std.ascii.eqlIgnoreCase(token, "</td>") and pending_image) return false;
                continue;
            }
        }
        if (!pending_image or !numberedLabel(token)) return false;
        for (token) |c| if (!std.ascii.isAlphanumeric(c) and c != '.' and c != '_' and c != '-') return false;
        pending_image = false;
        added = true;
    }
    return added and !pending_image and nextContactToken(&original) == null;
}

// Treat markup as opaque, including spaces in alt text and link targets.
// Ignore separators around a new label, but never split an existing word.
fn nextContactToken(input: *[]const u8) ?[]const u8 {
    const s = std.mem.trimStart(u8, input.*, &std.ascii.whitespace);
    if (s.len == 0) return null;
    var end: usize = 1;
    if (s[0] == '<') {
        var quote: ?u8 = null;
        while (end < s.len) {
            const c = s[end];
            end += 1;
            if (quote) |q| {
                if (c == q) quote = null;
            } else if (c == '"' or c == '\'') {
                quote = c;
            } else if (c == '>') break;
        }
    } else if (std.mem.startsWith(u8, s, "![")) {
        end = if (std.mem.indexOf(u8, s, "](")) |at| at + 2 else s.len;
        var depth: usize = 1;
        while (end < s.len and depth != 0) : (end += 1) {
            if (s[end] == '(') depth += 1;
            if (s[end] == ')') depth -= 1;
        }
    } else {
        while (end < s.len and !std.ascii.isWhitespace(s[end]) and s[end] != '<' and !std.mem.startsWith(u8, s[end..], "![")) end += 1;
    }
    input.* = s[end..];
    return s[0..end];
}

/// A partial sheet can have fewer labels than the minimum needed
/// to trust a recovered grid. This lower threshold only selects the
/// crop prompt. Never use it to accept or publish a reading.
pub fn suggestsPhotoSheet(text: []const u8) bool {
    return std.mem.indexOfScalar(u8, text, '.') != null and contactCounts(text).labels >= 2;
}

pub fn hasNumberedPhotoLabels(text: []const u8) bool {
    return contactCounts(text).labels >= 4;
}

/// An unchanged count can conceal a duplicate replacing a different
/// printed name. Check ordered coverage, including multiplicity. A gap
/// only records a disagreement and never authorizes text substitution.
pub fn contactLabelsLost(before: []const u8, after: []const u8) bool {
    if (std.mem.indexOfAny(u8, before, ".!") == null) return false;
    const source = visibleGrid(before);
    const candidate = visibleGrid(after);
    if (missingSequence(.{ .rest = source }, .{ .rest = candidate })) return true;
    // Numeric-only labels are distinguishable from ordinary tabular
    // values only on a sheet with real image cells.
    if (std.mem.indexOf(u8, source, "![") == null) return false;
    if (std.mem.indexOf(u8, source, "□") != null and hasNumberedPhotoLabels(source)) {
        // A filename can survive while its printed rating vanishes.
        // Opaque attachments and appended OCR rows are not ratings.
        if (missingSequence(.{ .rest = source, .mode = .marks }, .{ .rest = candidate, .mode = .marks })) return true;
    }
    return missingSequence(.{ .rest = source, .mode = .cells }, .{ .rest = candidate, .mode = .digits });
}

fn visibleGrid(text: []const u8) []const u8 {
    const rows = "\n\n--- Embedded PDF rows preserved for numeric accuracy ---\n";
    return text[0 .. std.mem.indexOf(u8, text, rows) orelse text.len];
}

fn missingSequence(prior: ContactLabels, replacement: ContactLabels) bool {
    var old = prior;
    var current = replacement;
    var count: usize = 0;
    var lost = false;
    while (old.next()) |expected| {
        count += 1;
        if (!lost) {
            while (current.next()) |actual| {
                if (std.mem.eql(u8, expected, actual)) break;
            } else lost = true;
        }
    }
    return lost and count >= 4 and (old.mode == .files or old.images >= 4);
}

// Check individually mapped labels in reading order. Grounded spans use
// UTF-8 byte offsets and PDF points. Compare in display space, where y
// increases downwards. A page-level citation remains usable on disagreement.
pub fn conflictingLabelBoxes(text: []const u8, regions: []const TextRegion, rotation: ?i32) bool {
    if (regions.len < 4 or std.mem.indexOfScalar(u8, text, '.') == null) return false;
    const body = visibleGrid(text);
    var count: usize = 0;
    var end: usize = 0;
    var conflict = false;
    var right: f64 = 0;
    var top: f64 = 0;
    var bottom: f64 = 0;
    var row_end = -std.math.inf(f64);
    var previous_end = -std.math.inf(f64);
    for (regions) |region| {
        const start, const stop = region.span;
        if (start >= stop or stop > text.len) return hasNumberedPhotoLabels(body);
        if (stop > body.len) continue;
        // Never walk overlapping ranges repeatedly on malformed input.
        if (start < end) return hasNumberedPhotoLabels(body);
        end = stop;
        const line = std.mem.trim(u8, body[start..stop], &std.ascii.whitespace);
        if (!numberedLabel(line) or std.mem.indexOfAny(u8, line, "\n\r<>") != null) continue;
        const x0, const y0, const x1, const y1 = region.bbox;
        const box: [4]f64 = switch (@mod(rotation orelse 0, 360)) {
            0 => .{ x0, -y1, x1, -y0 },
            90 => .{ y0, x0, y1, x1 },
            180 => .{ -x1, y0, -x0, y1 },
            270 => .{ -y1, -x1, -y0, -x0 },
            else => return true,
        };
        for (box) |v| if (!std.math.isFinite(v)) {
            conflict = true;
        };
        if (x0 >= x1 or y0 >= y1) conflict = true;
        // The shared band determines row membership. Every cell must
        // also clear the full extent of the preceding row.
        if (count == 0 or box[1] >= bottom) {
            previous_end = row_end;
            top = box[1];
            bottom = box[3];
        } else {
            // Same row must share a horizontal band. Returning to a
            // previous row or reusing a cell is ambiguous.
            if (box[3] <= top or box[0] < right) conflict = true;
            top = @max(top, box[1]);
            bottom = @min(bottom, box[3]);
        }
        if (box[1] < previous_end) conflict = true;
        row_end = @max(row_end, box[3]);
        right = box[2];
        count += 1;
    }
    return count >= 4 and conflict;
}

test "content aware OCR checks ordered visible sheet labels and citations" {
    const check = std.testing.expect;
    try check(contactLabelsLost("01.TIF 02.TIF 03.TIF 04.TIF", "01.TIF 02.TIF 04.TIF"));
    try check(contactLabelsLost("<td>01.JPG</td> 02.JPG 03.JPG 04.JPG", "01.JPG 02.JPG 04.JPG 03.JPG"));
    const marker = "<td>![image](image_1.png)</td>";
    const images = marker ++ marker ++ marker ++ marker;
    const numbers = "<td>010</td><td>012</td><td>011</td><td>011</td>";
    try check(!contactLabelsLost(numbers, "010"));
    const opaque_image = "<td>![image](attachment)</td>";
    try check(contactLabelsLost(opaque_image ++ opaque_image ++ opaque_image ++ opaque_image ++ numbers, "010 012 011"));
    try check(contactLabelsLost(images ++ numbers, "010 012 011\n\n--- Embedded PDF rows preserved for numeric accuracy ---\n011"));
    try check(!contactLabelsLost(images ++ numbers, "010 012 011 011"));
    try check(contactLabelsLost(images ++ numbers, "010 012 011 011.JPG"));
    const ratings = images ++ "□ + +<br>1.JPG 2.JPG 3.JPG 4.JPG";
    try check(contactLabelsLost(ratings, "□ + 1.JPG 2.JPG 3.JPG 4.JPG"));
    try check(!contactLabelsLost(ratings, "□ + + 1.JPG 2.JPG 3.JPG 4.JPG"));
    const text = "1.JPG\n2.JPG\n3.JPG\n4.JPG";
    var spans = [_]TextRegion{
        .{ .span = .{ 0, 5 }, .bbox = .{ 0, 20, 10, 30 } },
        .{ .span = .{ 6, 11 }, .bbox = .{ 20, 21, 30, 31 } },
        .{ .span = .{ 12, 17 }, .bbox = .{ 0, 0, 10, 10 } },
        .{ .span = .{ 18, 23 }, .bbox = .{ 20, 0, 30, 10 } },
    };
    try check(!conflictingLabelBoxes(text, &spans, 0));
    var crossed = spans;
    crossed[2].bbox[3] = 20.5;
    try check(conflictingLabelBoxes(text, &crossed, 0));
    crossed = spans;
    crossed[3].bbox[3] = 20.5;
    try check(conflictingLabelBoxes(text, &crossed, 0));
    for (&crossed) |*cell| {
        const x0, const y0, const x1, const y1 = cell.bbox;
        cell.bbox = .{ 40 - y1, x0, 40 - y0, x1 };
    }
    try check(conflictingLabelBoxes(text, &crossed, 90));
    spans[3].bbox = spans[2].bbox;
    try check(conflictingLabelBoxes(text, &spans, 0));
    spans[3].bbox = spans[0].bbox;
    try check(conflictingLabelBoxes(text, &spans, 0));
    spans[3].span = .{ 0, 5 };
    try check(conflictingLabelBoxes(text, &spans, 0));
    spans[3].span = .{ 18, 99 };
    try check(conflictingLabelBoxes(text, &spans, 0));
}

// Both the router and the witness check must skip markup and synthetic
// attachment targets identically. Borrow each token without a label array.
const ContactLabels = struct {
    rest: []const u8,
    word: []const u8 = "",
    images: usize = 0,
    mode: enum { files, cells, digits, marks } = .files,
    in_cell: bool = false,

    fn next(self: *@This()) ?[]const u8 {
        while (true) {
            while (self.word.len != 0) {
                const end = std.mem.indexOfAny(u8, self.word, "|,;()[]\"") orelse self.word.len;
                const label = self.word[0..end];
                self.word = if (end < self.word.len) self.word[end + 1 ..] else "";
                if (numberedLabel(label)) return label;
            }
            const token = nextContactToken(&self.rest) orelse return null;
            if (token[0] == '<') {
                self.in_cell = std.ascii.eqlIgnoreCase(token, "<td>") or std.ascii.eqlIgnoreCase(token, "<th>");
                continue;
            }
            if (std.mem.startsWith(u8, token, "![")) {
                if ((self.mode != .cells or self.in_cell) and std.mem.indexOf(u8, token, "](") != null and token[token.len - 1] == ')') self.images += 1;
                self.in_cell = false;
                continue;
            }
            if (self.mode == .files) {
                self.word = token;
                continue;
            }
            if (self.mode == .marks) {
                if (std.mem.eql(u8, token, "□") or std.mem.eql(u8, token, "+") or numberedLabel(token)) return token;
                continue;
            }
            if (self.mode == .cells) {
                if (!self.in_cell) continue;
                self.in_cell = false;
                const suffix = std.mem.trimStart(u8, self.rest, &std.ascii.whitespace);
                if (!std.ascii.startsWithIgnoreCase(suffix, "</td>") and !std.ascii.startsWithIgnoreCase(suffix, "</th>")) continue;
            }
            if (token.len <= 8) {
                for (token) |c| {
                    if (!std.ascii.isDigit(c)) break;
                } else return token;
            }
        }
    }
};

fn contactCounts(text: []const u8) struct { images: usize, labels: usize } {
    var it = ContactLabels{ .rest = text };
    var labels: usize = 0;
    while (it.next()) |_| labels += 1;
    return .{ .images = it.images, .labels = labels };
}

test "OCR resume contact sheet placeholders are not labels" {
    const image = "![image](image_1.png)";
    const sheet = "<table>" ++ ("<td>" ++ image ++ "</td>") ++ ("<td>" ++ image ++ "</td>") ++ ("<td>" ++ image ++ "</td>") ++ ("<td>" ++ image ++ "</td>") ++ "</table> ID12345678";
    var u = Unit{ .text = @constCast(sheet), .method = @constCast("ocr_text"), .unit_type = @constCast("page"), .unit_id = &.{}, .page_number = 1, .ocr_used = true, .ocr_attempted = true, .ocr_output_quality = @constCast("{}"), .extraction_status = @constCast("completed") };
    // Reopening a legacy unit must not change the manifest retry counts.
    try std.testing.expect(pageQuality(u).retryReason(u) != .uncovered_text_regions);
    const diagnostic = try pdfOutputQualityAlloc(std.testing.allocator, .{}, sheet);
    defer std.testing.allocator.free(diagnostic);
    u.ocr_output_quality = diagnostic;
    try std.testing.expect(!contactLabelsAdded(image ++ " ABCD", image ++ " AB 01.jpg CD"));
    try std.testing.expect(!contactLabelsAdded(image ++ image, image ++ " 01.jpg 02.jpg " ++ image));
    try std.testing.expect(contactLabelsAdded("<td>" ++ image ++ "</td>", "<td>" ++ image ++ " 01.jpg</td>"));
    try std.testing.expect(pageQuality(u).retryReason(u) == .uncovered_text_regions);
    u.tables_json = @constCast("[]");
    try std.testing.expect(pageQuality(u).retryReason(u) == null);
    const hidden = "<td title=\"photo > 01.jpg\">![alt 02.jpg](folder(1)/03.jpg)</td>";
    try std.testing.expect(missingContactLabels(hidden ++ hidden ++ hidden ++ hidden));
    try std.testing.expect(!contactLabelsAdded(image, "![image](image_1.png 01.jpg)"));
    try std.testing.expect(!missingContactLabels(image ++ image ++ image));
    try std.testing.expect(!missingContactLabels(sheet ++ " 01.JPG 02.jpg 03.TIF 04.png"));
    try std.testing.expect(!missingContactLabels(sheet ++ " IMG_05.CR2 IMG_06.cr2 007.psd 008.NEF"));
    try std.testing.expect(hasNumberedPhotoLabels("IMG_05.CR2 IMG_05.JPG IMG_06.dng IMG_07.arw"));
    try std.testing.expect(!hasNumberedPhotoLabels("IMG_05.CR2 IMG_05.JPG IMG_06.dng ![image](IMG_07.arw)"));
    try std.testing.expect(!contactLabelsAdded(image, image ++ " IMG_01.CR2.exe"));
    try std.testing.expect(!contactLabelsAdded(image ++ " IMG_01.JPG", image ++ " IMG_01.CR2"));
    try std.testing.expect(!missingContactLabels("ordinary table 001 002 003"));
}

// Derived from the published evidence. These fields never authorize reuse,
// replace a review or change the fingerprint of a retained unit.
pub const PageTasks = struct {
    const Status = enum { completed, not_applicable, partial, failed, pending, unknown };
    native_text: ?Status = null,
    ocr: ?Status = null,
    captioning: ?Status = null,
};

// A scan can contain a complete, searchable OCR layer whose characters
// never appear on the page. Fallback glyph mapping is useful evidence for
// review, but it cannot independently corroborate the underlying raster.
fn numericWarning(unit: Unit, expected: []const u8) bool {
    var parts = std.mem.tokenizeScalar(u8, unit.extraction_warning orelse return false, ';');
    while (parts.next()) |part| {
        if (std.mem.eql(u8, std.mem.trim(u8, part, &std.ascii.whitespace), expected)) return true;
    }
    return false;
}

fn hasLegacyNumericRows(unit: Unit) bool {
    return numericWarning(unit, "ocr_numeric_table_hybrid");
}

fn unverifiedTextLayer(unit: Unit) bool {
    // Previously published hybrids and suppressed merges both depend on
    // unverified numeric evidence, even when the OCR output itself is fluent.
    if (unit.ocr_used and std.mem.eql(u8, unit.method, "ocr_text")) {
        return @import("pdf_corroboration.zig").suspect(unit.native_text_diagnostics orelse return false) and
            (hasLegacyNumericRows(unit) or numericWarning(unit, "ocr_numeric_rows_unverified"));
    }
    if (unit.ocr_used or !std.mem.eql(u8, unit.method, "pdf_text")) return false;
    // Running the reader does not corroborate a native candidate selected
    // instead of its output. Leave failed, blank and pending states alone.
    const status = unit.extraction_status orelse "";
    if (unit.ocr_attempted) {
        if (!std.mem.eql(u8, status, "completed_embedded_preferred")) return false;
    } else if (status.len != 0 and !std.mem.eql(u8, status, "skipped_covered")) return false;
    const proof = @import("pdf_corroboration.zig");
    return proof.suspect(unit.native_text_diagnostics orelse return false) and !proof.confirmed(unit);
}

pub fn pageTasks(unit: Unit) ?PageTasks {
    if (unit.page_number == null or !std.mem.eql(u8, unit.unit_type, "page")) return null;
    const status = unit.extraction_status orelse "";
    const pending = std.mem.startsWith(u8, status, "pending_");
    const failed = std.mem.startsWith(u8, status, "failed_");
    if (std.mem.startsWith(u8, unit.method, "visual_")) {
        return .{ .captioning = if (pending) .pending else if (failed) .failed else if (std.mem.eql(u8, unit.method, "visual_skipped")) .not_applicable else if (std.mem.eql(u8, status, "completed") or std.mem.eql(u8, status, "completed_no_text")) .completed else .unknown };
    }
    const native: PageTasks.Status = if (unit.native_text_diagnostics) |d| (if (d.extraction_complete and !d.actual_text_incomplete) .completed else .partial) else .unknown;
    const literal = std.mem.eql(u8, unit.method, "pdf_text") and hasMeaningfulOcrContent(unit.text);
    const described = hasGroundedDescription(unit);
    const captions: ?PageTasks.Status = if (hasRejectedVisual(unit))
        (if (described) .partial else .failed)
    else if (described) .completed else null;
    return .{ .captioning = captions, .native_text = native, .ocr = if (pending) .pending else if (failed) (if (literal) .partial else .failed) else if (!unit.ocr_attempted and (unverifiedTextLayer(unit) or comparisonDisagreement(unit) or std.mem.eql(u8, unit.method, "reviewed_transcript"))) .not_applicable else if (incompleteTranscript(unit)) .partial else if (unit.ocr_attempted and std.mem.startsWith(u8, status, "completed")) .completed else if (std.mem.startsWith(u8, status, "skipped_") or (status.len == 0 and !unit.ocr_attempted and pageQuality(unit).status == .accepted)) .not_applicable else .unknown };
}

test "PDF evidence tasks preserve independent literal and generated coverage" {
    var unit = Unit{ .unit_id = @constCast("page:1"), .unit_type = @constCast("page"), .method = @constCast("pdf_text"), .page_number = 1, .text = @constCast("ABCD00000012"), .ocr_attempted = true, .extraction_status = @constCast("failed_ocr") };
    try std.testing.expect(pageTasks(unit).?.ocr == .partial);
    unit.text = @constCast("");
    try std.testing.expect(pageTasks(unit).?.ocr == .failed);
    unit.method = @constCast("visual_description");
    unit.extraction_status = @constCast("completed");
    const tasks = pageTasks(unit).?;
    try std.testing.expect(tasks.captioning == .completed and tasks.ocr == null and tasks.native_text == null);
    unit.method = @constCast("visual_skipped");
    unit.extraction_status = null;
    try std.testing.expect(pageTasks(unit).?.captioning == .not_applicable);
}

pub fn hasRejectedVisual(u: Unit) bool {
    return std.mem.indexOf(u8, u.grounded_page_json orelse return false, "\"rejected_visual\":true") != null;
}

fn comparisonDisagreement(u: Unit) bool {
    return std.mem.indexOf(u8, u.ocr_output_quality orelse "", "\"comparison_disagreement\":true") != null;
}

fn disputedLiteral(u: Unit) bool {
    return std.mem.eql(u8, u.method, "ocr_retained") and std.mem.indexOf(u8, u.ocr_output_quality orelse "", "\"literal_disagreement\":true") != null;
}

fn incompleteTranscript(u: Unit) bool {
    return (u.ocr_attempted and unverifiedTextLayer(u)) or incompleteReading(u);
}

// During migration an old, published hybrid can be preserved as disputed
// only when the unverified numeric merge is the sole cause of partial OCR.
// Failed or incomplete readings remain ineligible, even on hybrid pages.
pub fn disputedNumericHybrid(u: Unit) bool {
    if (!u.ocr_attempted or !hasLegacyNumericRows(u) or !unverifiedTextLayer(u) or
        !std.mem.eql(u8, u.extraction_status orelse "", "completed") or incompleteReading(u)) return false;
    const quality = pageQuality(u);
    return quality.status == .needs_review and quality.reasons.len == 1 and
        std.mem.eql(u8, quality.reasons[0], "unverified_text_layer");
}

fn incompleteReading(u: Unit) bool {
    if (std.mem.eql(u8, u.method, "reviewed_transcript") or disputedLiteral(u) or (u.ocr_attempted and comparisonDisagreement(u))) return true;
    if (u.grounded_page_json != null and u.ocr_attempted) {
        if (pageQuality(u).retryReason(u)) |reason| switch (reason) {
            .footer_only, .garbled_text, .table_fragment => return true,
            else => {},
        };
    }
    if (hasUncoveredDetection(u) or hasReviewCrop(u) or hasSheetGap(u) or hasMissingContactLabels(u)) return true;
    if (std.mem.eql(u8, u.method, "ocr_photo_candidate")) return true;
    const quality = u.ocr_output_quality orelse return false;
    return std.mem.indexOf(u8, quality, "\"generated_figure\":true") != null or std.mem.indexOf(u8, quality, "\"native_stamp_conflict\":true") != null;
}

pub fn hasUncoveredDetection(u: Unit) bool {
    if (hasLocalizedOmission(u)) return true;
    const raw = u.grounded_page_json orelse return false;
    const key = "\"ambiguous_table\":[";
    const pos = std.mem.indexOf(u8, raw, key) orelse return false;
    const rest = raw[pos + key.len ..];
    return rest.len != 0 and std.ascii.isDigit(rest[0]);
}

pub fn hasLocalizedOmission(u: Unit) bool {
    return std.mem.indexOf(u8, u.grounded_page_json orelse return false, "\"missing\":[[") != null;
}

// Legacy photo candidates ended with the retained stamp on its own
// line. After projection the lone stamp cannot be projected again.
pub fn legacyPhotoFooter(u: Unit) ?[]const u8 {
    if (!std.mem.eql(u8, u.method, "ocr_photo_candidate") or u.tables_json != null or !u.ocr_used or u.text.len > 8192) return null;
    if (@hasField(Unit, "page_review") and u.page_review != null) return null;
    const trimmed = std.mem.trimEnd(u8, u.text, &std.ascii.whitespace);
    const split = std.mem.lastIndexOfScalar(u8, trimmed, '\n') orelse return null;
    return trimmed[split + 1 ..];
}

pub fn hasGroundedCandidate(u: Unit) bool {
    return std.mem.indexOf(u8, u.grounded_page_json orelse return false, "\"candidates\":[{") != null;
}

pub fn hasGeneratedFigure(u: Unit) bool {
    return std.mem.indexOf(u8, u.ocr_output_quality orelse "", "\"generated_figure\":true") != null;
}

pub fn hasReviewCrop(u: Unit) bool {
    return std.mem.indexOf(u8, u.ocr_output_quality orelse return false, "\"review_crop\":true") != null;
}

pub fn pageQuality(u: Unit) PageQuality {
    // A source-supplied edit is not a verification or a new OCR result.
    if (std.mem.eql(u8, u.method, "reviewed_transcript")) return .{ .status = .needs_review, .reasons = &.{"reviewed_transcript"} };
    const status = u.extraction_status orelse "";
    if (@hasField(Unit, "page_review")) {
        if (u.page_review != null) return .{ .status = .needs_review, .partial_review = true, .reasons = &.{"partial_review"} };
    }
    if (std.mem.eql(u8, status, "failed_ocr")) {
        const warning = u.extraction_warning orelse "";
        if (std.mem.indexOf(u8, warning, "ReadOutputTruncated") != null) return .{ .status = .unresolved, .reasons = &.{"output_limit"} };
        if (std.mem.indexOf(u8, warning, "DocumentUnresolved") != null) return .{ .status = .unresolved, .reasons = &.{"reader_unresolved"} };
        return .{ .status = .failed, .reasons = &.{"ocr_failed"} };
    }
    if (std.mem.indexOf(u8, u.ocr_output_quality orelse "", "\"native_stamp_conflict\":true") != null) return .{ .status = .needs_review, .reasons = &.{"identifier_disagreement"} };
    if (std.mem.endsWith(u8, u.extraction_warning orelse "", ";quality_retry=identifier_disagreement")) return .{ .status = .needs_review, .reasons = &.{"identifier_disagreement"} };
    const warning = u.extraction_warning orelse "";
    const prior = beforeRetry(warning);
    if (std.mem.endsWith(u8, prior, ";barcode_disagreement")) return .{ .status = .needs_review, .reasons = &.{"identifier_disagreement"} };
    if (disputedLiteral(u)) {
        const uncovered = hasUncoveredDetection(u);
        if (std.ascii.findIgnoreCase(u.text, "[redacted]") != null) return .{
            .status = .needs_review,
            .reasons = if (uncovered) &.{ "uncovered_text_regions", "literal_disagreement", "redaction_marker" } else &.{ "literal_disagreement", "redaction_marker" },
        };
        return .{ .status = .needs_review, .reasons = if (uncovered) &.{ "uncovered_text_regions", "literal_disagreement" } else &.{"literal_disagreement"} };
    }
    const literal = literalQuality(u, status);
    // Preserve existing retry and redaction reasons. A comparison can only
    // downgrade an otherwise completed reading, never grant verification.
    if (comparisonDisagreement(u) and !hasUncoveredDetection(u) and !hasRejectedVisual(u) and
        (literal.status == .accepted or literal.status == .recovered))
        return .{ .status = .needs_review, .reasons = &.{"literal_disagreement"} };
    if (!hasUncoveredDetection(u)) {
        if (literal.status != .needs_review and hasRejectedVisual(u)) return .{ .status = .needs_review, .reasons = &.{"invalid_visual_geometry"} };
        return literal;
    }
    if (literal.reasons.len != 0) {
        if (std.mem.eql(u8, literal.reasons[0], "uncovered_text_regions")) return literal;
        inline for (.{ "footer_only", "identifier_unverified", "redaction_marker", "table_fragment", "low_confidence", "garbled_text", "no_text", "unverified_text_layer" }) |reason| {
            if (std.mem.eql(u8, literal.reasons[0], reason)) return .{ .status = .needs_review, .reasons = &.{ "uncovered_text_regions", reason } };
        }
    }
    return .{ .status = .needs_review, .reasons = &.{"uncovered_text_regions"} };
}

fn literalQuality(u: Unit, status: []const u8) PageQuality {
    if (!u.ocr_attempted and !u.ocr_used) {
        if (unverifiedTextLayer(u)) return .{ .status = .needs_review, .reasons = &.{"unverified_text_layer"} };
        if (std.mem.eql(u8, status, "skipped_blank")) return .{ .status = .unknown, .reasons = &.{"no_text"} };
        if (std.mem.eql(u8, status, "skipped_covered")) return .{ .status = .accepted };
        if (status.len == 0 and u.native_text_quality != null and (u.tables_json != null or !u.native_text_quality.?.needsFallback())) return .{ .status = .accepted };
        return .{};
    }
    if (u.ocr_output_quality == null) return .{};
    if (std.mem.indexOf(u8, u.ocr_output_quality.?, "\"generated_figure\":true") != null) return .{ .status = .needs_review, .reasons = &.{ "uncovered_text_regions", "generated_figure" } };
    if (hasReviewCrop(u) or std.mem.eql(u8, u.method, "ocr_photo_candidate")) return .{ .status = .needs_review, .reasons = &.{"uncovered_text_regions"} };
    if (hasSheetGap(u) or hasMissingContactLabels(u)) return .{ .status = .needs_review, .reasons = &.{ "uncovered_text_regions", "missing_contact_labels" } };
    const visual = if (u.native_text_diagnostics) |d| d.has_nontext_visual else std.mem.eql(u8, u.unit_type, "image");
    if (visual and u.tables_json == null and footerIdentifier(u.text)) return .{ .status = .needs_review, .reasons = &.{"footer_only"} };
    if (u.grounded_page_json != null and std.mem.eql(u8, u.method, "pdf_text") and std.mem.eql(u8, status, "completed_embedded_preferred") and
        hasStampReceipt(u, "sparse_footer_match") and sparseHiddenStamp(u) != null) return .{ .status = .needs_review, .reasons = &.{"garbled_text"} };
    if (uncertainIdentifier(u.text)) return .{ .status = .needs_review, .reasons = &.{"identifier_unverified"} };
    if (std.ascii.findIgnoreCase(u.text, "[redacted]") != null) return .{ .status = .needs_review, .reasons = &.{"redaction_marker"} };
    if (std.mem.count(u8, u.text, "|") >= 2 and std.mem.indexOfScalar(u8, std.mem.trim(u8, u.text, &std.ascii.whitespace), '\n') == null) return .{ .status = .needs_review, .reasons = &.{"table_fragment"} };
    if (u.ocr_confidence) |v| if (v < 0.70) return .{ .status = .needs_review, .reasons = &.{"low_confidence"} };
    const quality = assessTextQuality(u.text, .{});
    if (quality.garbled or quality.replacement_corrupted or quality.font_corrupted) return .{ .status = .needs_review, .reasons = &.{"garbled_text"} };
    if (quality.non_whitespace_chars == 0) return .{ .status = .unknown, .reasons = &.{"no_text"} };
    if (std.mem.eql(u8, u.method, "ocr_text_regions") or std.mem.eql(u8, u.method, "ocr_quality_recovery")) return .{ .status = .recovered };
    // Preserve more specific review and retry reasons above.
    if (unverifiedTextLayer(u)) return .{ .status = .needs_review, .reasons = &.{"unverified_text_layer"} };
    if (std.mem.eql(u8, status, "completed") or std.mem.eql(u8, status, "completed_embedded_preferred")) return .{ .status = .accepted };
    return .{};
}

pub const QualityCounts = struct {
    summary: @import("../types.zig").QualitySummary = .{},
    pub fn record(self: *@This(), unit: Unit) void {
        const q = pageQuality(unit);
        switch (q.status) {
            inline else => |v| @field(&self.summary, @tagName(v)) += 1,
        }
        if (q.partial_review) self.summary.partial_reviews += 1;
        if (q.reviewReason(unit, review_selection_version)) |reason| {
            self.summary.retryable_pages += 1;
            self.summary.by_reason[@backingInt(reason)] += 1;
        }
    }
};

test "content aware OCR separates grounded review quality from actionable retries" {
    var unit = Unit{
        .unit_id = @constCast("page:1"),
        .unit_type = @constCast("page"),
        .page_number = 1,
        .page_bbox = .{ -19, -9.125, 864, 585.875 },
        .page_rotation = 270,
        .method = @constCast("ocr_text"),
        .text = @constCast("| partial |"),
        .extraction_status = @constCast("completed"),
        .ocr_attempted = true,
        .ocr_used = true,
        .grounded_page_json = @constCast("{}"),
        .ocr_output_quality = @constCast("{}"),
    };
    var counts = QualityCounts{};
    const q = pageQuality(unit);
    try std.testing.expect(q.reviewReason(unit, review_selection_version) == .table_fragment);
    counts.record(unit);
    unit.ocr_recovery = Recovery.init("alternate", 1, .quality_retry, .failed);
    unit.extraction_warning = @constCast("; region_recovery=ReadModelLoadTimeout; region_calls=1");
    counts.record(unit);
    for ([_]@FieldType(Recovery, "outcome"){ .rejected, .review, .recovered, .partial }) |outcome| {
        unit.ocr_recovery.?.outcome = outcome;
        try std.testing.expect(q.reviewReason(unit, 1) == .table_fragment);
        try std.testing.expect(q.reviewReason(unit, review_selection_version) == null);
        try std.testing.expect(pageTasks(unit).?.ocr == .partial);
        counts.record(unit);
    }
    unit.ocr_recovery = null;
    unit.extraction_warning = @constCast("; region_recovery=unsupported_geometry; region_calls=0");
    counts.record(unit);
    try std.testing.expectEqual(7, counts.summary.needs_review);
    for ([_][]const u8{
        "; region_recovery=attachment_limit; region_calls=0",
        "; region_recovery=unsupported_reader_media; region_calls=0",
        "; region_recovery=reference_mismatch; region_calls=1",
    }) |warning| {
        unit.extraction_warning = @constCast(warning);
        try std.testing.expect(q.reviewReason(unit, review_selection_version) == null);
        try std.testing.expect(q.reviewReason(unit, 1) != null);
    }
    unit.extraction_warning = @constCast("; region_recovery=InferenceCapacityUnavailable; region_calls=0");
    try std.testing.expect(q.reviewReason(unit, review_selection_version) != null);
    unit.extraction_warning = null;
    var quarantined = unit;
    quarantined.grounded_page_json = null;
    for ([_][]const u8{ "{\"review_crop\":true}", "{\"generated_figure\":true}" }) |quality| {
        quarantined.ocr_output_quality = @constCast(quality);
        const attention = pageQuality(quarantined);
        try std.testing.expect(attention.status == .needs_review);
        try std.testing.expect(attention.reviewReason(quarantined, review_selection_version) == null);
        try std.testing.expect(attention.reviewReason(quarantined, 1) == .uncovered_text_regions);
    }
    try std.testing.expectEqual(2, counts.summary.retryable_pages);
    try std.testing.expectEqual(2, counts.summary.by_reason[@backingInt(@import("../types.zig").ReviewReason.table_fragment)]);
    try std.testing.expectEqual(0, counts.summary.selected(1));

    for ([_]?i32{ null, 0, -90, 90, 180, 270, 450, -540 }) |rotation| {
        unit.page_rotation = rotation;
        try std.testing.expect(validRecoveryGeometry(unit));
    }
    unit.page_rotation = 359;
    try std.testing.expect(!validRecoveryGeometry(unit));
    unit.page_rotation = 0;
    unit.page_bbox = .{ 1, 2, 1, 3 };
    try std.testing.expect(!validRecoveryGeometry(unit));
    unit.page_bbox = .{ 0, 1, std.math.inf(f64), 2 };
    try std.testing.expect(!validRecoveryGeometry(unit));
}

test "OCR resume OCR quality distinguishes short text, footer risk and proven empty grids" {
    var u = Unit{ .text = @constCast("AB12345678"), .method = @constCast("pdf_text"), .unit_id = &.{}, .unit_type = @constCast("page"), .page_number = 1 };
    try std.testing.expect(pageQuality(u).status == .unknown);
    u.native_text_quality = .{ .too_short = true };
    u.native_text_diagnostics = .{ .has_nontext_visual = true };
    u.tables_json = @constCast("[]");
    try std.testing.expect(pageQuality(u).status == .accepted);
    u.tables_json = null;
    u.extraction_status = @constCast("completed_embedded_preferred");
    u.ocr_attempted = true;
    u.ocr_output_quality = @constCast("{}");
    var counts = QualityCounts{};
    counts.record(u);
    try std.testing.expectEqual(1, counts.summary.retryable_pages);
    try std.testing.expectEqual(0, counts.summary.selected(2));
    try std.testing.expect(identifiersConflict(u.text, "AB12345678 AB12345679"));
    try std.testing.expect(identifiersConflict(u.text, "AB12345678 AB12345679."));
    try std.testing.expect(!identifiersConflict(u.text, "Court records AB12345678."));
    u.text = @constCast("S/N: 1234ABC");
    try std.testing.expect(identifiersConflict(u.text, "S/N: 1234ABCD"));
    try std.testing.expect(pageQuality(u).retryReason(u) == .identifier_unverified);
    const evidence = ";photo_evidence={\"code128\":\";quality_retry=reader_failed\"}";
    try std.testing.expectEqualStrings(evidence, beforeRetry(evidence ++ ";quality_retry=reader_failed"));
    u.extraction_warning = @constCast(";barcode_disagreement;quality_retry=reader_failed");
    try std.testing.expect(pageQuality(u).retryReason(u) == .identifier_disagreement);
    u.tables_json = @constCast("[]");
    try std.testing.expect(pageQuality(u).retryReason(u) == null);
    u.tables_json = null;
    u.extraction_warning = null;
    u.text = @constCast("Short title");
    try std.testing.expect(pageQuality(u).status == .accepted);
    u.ocr_confidence = 0.25;
    try std.testing.expect(pageQuality(u).status == .needs_review);
    u.extraction_status = @constCast("failed_ocr");
    u.extraction_warning = @constCast("ReadOutputTruncated");
    try std.testing.expect(pageQuality(u).status == .unresolved);
}

pub const Result = struct {
    quality_counts: QualityCounts = .{},
    /// Receipt credited by this manifest publication, if this pass owns it.
    reprocess_sequence: u64 = 0,
    reprocess_superseded: bool = false,
    /// Borrowed policy snapshot, serialized before the request is released.
    execution_json: []const u8 = "",
    content_type: []u8,
    route_type: []u8,
    unsupported_reason: []u8 = "",
    units: []Unit,
    pdf_sha256: ?[64]u8 = null,
    ocr_attempted_count: usize = 0,
    ocr_selected_count: usize = 0,
    ocr_retained_embedded_count: usize = 0,
    ocr_failed_count: usize = 0,
    incomplete_unit_count: usize = 0,
    retryable_incomplete_unit_count: usize = 0,
    /// Complete aggregate; diagnostics below may be bounded to a sample.
    ocr_retryable_failed_count: usize = 0,
    retryable_unit_error: ?[]const u8 = null,
    ocr_failed_page_numbers: []const u32 = &.{},
    /// Borrowed failure summaries used while serializing the public raw
    /// manifest. The page units remain the owning source of these strings.
    ocr_failure_details: []const OcrFailureDetail = &.{},

    pub fn deinit(self: *Result, alloc: Allocator) void {
        alloc.free(self.content_type);
        alloc.free(self.route_type);
        if (self.unsupported_reason.len > 0) alloc.free(self.unsupported_reason);
        for (self.units) |*unit| unit.deinit(alloc);
        if (self.units.len > 0) alloc.free(self.units);
        self.* = undefined;
    }
};

pub const OcrFailureDetail = struct {
    page_number: ?u32,
    unit_id: []const u8,
    retained_method: []const u8,
    error_message: []const u8,
    failure_stage: ?[]const u8 = null,
    retryable: bool,
};

pub const StreamInfo = struct {
    content_type: []const u8,
    route_type: []const u8,
    unsupported_reason: []const u8 = "",
};

pub const UnitSink = struct {
    ptr: *anyopaque,
    on_begin: *const fn (ptr: *anyopaque, info: StreamInfo) anyerror!void,
    on_unit: *const fn (ptr: *anyopaque, unit: *Unit) anyerror!void,
    on_end: *const fn (ptr: *anyopaque) anyerror!void,
};

pub const CaptionRegion = struct { page: u32, bbox: [4]u16 };

const CaptionSelection = struct {
    regions: []const CaptionRegion = &.{},
    policy: enum { auto, all, explicit } = .auto,
    pages: []const usize = &.{},

    fn parse(a: Allocator, ocr: std.json.ObjectMap) !CaptionSelection {
        const invalid = error.InvalidDocumentExtractionConfig;
        var selection = CaptionSelection{};
        if (ocr.get("caption_selection")) |v| {
            if (v != .string) return invalid;
            selection.policy = std.meta.stringToEnum(@TypeOf(selection.policy), v.string) orelse return invalid;
        }
        if (selection.policy != .explicit) {
            if (ocr.contains("caption_pages") or ocr.contains("caption_regions")) return invalid;
            return selection;
        }
        if (ocr.get("caption_regions")) |raw| {
            if (ocr.contains("caption_pages") or raw != .array or raw.array.items.len == 0 or raw.array.items.len > 256) return invalid;
            const regions = try a.alloc(CaptionRegion, raw.array.items.len);
            errdefer a.free(regions);
            for (raw.array.items, regions) |v, *r| {
                if (v != .object or v.object.count() != 2) return invalid;
                const page = v.object.get("page") orelse return invalid;
                const bbox = v.object.get("bbox") orelse return invalid;
                if (page != .integer or page.integer <= 0 or page.integer > std.math.maxInt(u32) or bbox != .array or bbox.array.items.len != 4) return invalid;
                r.page = @intCast(page.integer);
                for (bbox.array.items, &r.bbox) |n, *dst| {
                    if (n != .integer or n.integer < 0 or n.integer > 1000) return invalid;
                    dst.* = @intCast(n.integer);
                }
                if (r.bbox[0] >= r.bbox[2] or r.bbox[1] >= r.bbox[3]) return invalid;
            }
            selection.regions = regions;
            return selection;
        }
        const pages = ocr.get("caption_pages") orelse return invalid;
        if (pages != .array or pages.array.items.len == 0 or pages.array.items.len > 4096) return invalid;
        const numbers = try a.alloc(usize, pages.array.items.len);
        errdefer a.free(numbers);
        var prev: usize = 0;
        for (pages.array.items, numbers) |page, *dst| {
            if (page != .integer or page.integer <= prev or page.integer > std.math.maxInt(u32)) return invalid;
            dst.* = @intCast(page.integer);
            prev = dst.*;
        }
        selection.pages = numbers;
        return selection;
    }

    fn sameRegions(a: []const CaptionRegion, b: []const CaptionRegion) bool {
        if (a.len != b.len) return false;
        for (a, b) |lhs, rhs| if (!std.meta.eql(lhs, rhs)) return false;
        return true;
    }

    fn includes(self: CaptionSelection, number: usize) bool {
        for (self.regions) |r| if (r.page == number) return true;
        const i = std.sort.lowerBound(usize, self.pages, number, struct {
            fn compare(key: usize, item: usize) std.math.Order {
                return std.math.order(key, item);
            }
        }.compare);
        return i < self.pages.len and self.pages[i] == number;
    }
};

pub const NativeTextConfig = struct {
    // Derived from the existing pinned, content-aware grounding recipe.
    // Both collection and materialization must make the same decision.
    corroborate_scans: bool = false,
    captions: CaptionSelection = .{},
    policy: NativeTextPolicy = .page,
    quality: TextQualityConfig = .{},

    pub fn samePolicy(a: *const @This(), b: *const @This()) bool {
        return a.policy == b.policy and a.corroborate_scans == b.corroborate_scans and
            a.captions.policy == b.captions.policy and std.mem.eql(usize, a.captions.pages, b.captions.pages) and
            CaptionSelection.sameRegions(a.captions.regions, b.captions.regions) and a.quality.sameSelection(&b.quality);
    }
};

/// `checksum`/`checksum_field` holds a digest of the original bytes in this
/// algorithm. Declaring it lets identity follow the digest instead of the
/// source's location (URL, ETag, version, last-modified), and makes a
/// mismatch between the declared digest and the downloaded bytes a named
/// extraction failure instead of silently trusting stale output.
pub const ChecksumAlgorithm = enum { sha256 };

pub const Config = struct {
    pub const max_comparisons = 4;

    cancellation: PdfCancellationProbe = .{},
    filename: []const u8 = "",
    content_type: []const u8 = "",
    etag: []const u8 = "",
    checksum: []const u8 = "",
    checksum_algorithm: ?ChecksumAlgorithm = null,
    version: []const u8 = "",
    last_modified: []const u8 = "",
    credentials: []const u8 = "",
    filename_field: []const u8 = "",
    content_type_field: []const u8 = "",
    etag_field: []const u8 = "",
    checksum_field: []const u8 = "",
    version_field: []const u8 = "",
    last_modified_field: []const u8 = "",
    html_strip_tags: bool = true,
    native_text: NativeTextConfig = .{},
    /// True when an `ocr` block names a reader or generator.
    ocr_enabled: bool = false,
    ocr_mode: OcrMode = .auto,
    detector_json: []const u8 = "",
    // Keep the original detector recipe for source identity only. The
    // invocation and detection cache use the active model.
    original_detector_json: []const u8 = "",
    detector_model: []const u8 = "",
    content_aware: bool = false,
    preserve_from: []const u8 = "",
    compare_with: []const []const u8 = &.{},
    recovery_render: ?struct { dpi: u16, pixels: u64, dimension: u32, sampling: pdf.ImageSamplingPolicy, resolution: pdf.RenderResolutionPolicy } = null,
    max_ocr_recovery_regions: ?u8 = null,
    // Eligibility for normal OCR is independent from proof of a fixed
    // revision. Only the latter can authorize a pin-based scan receipt.
    antfly_ocr_reader: bool = false,
    pinned_ocr_reader: bool = false,

    ocr_recovery_model: []const u8 = "",
    ocr_recovery_generator_json: []const u8 = "",
    ocr_executor: OcrExecutor = .reader,
    /// Resolved from the executor while parsing: readers own their task
    /// prompt, generators receive the generic transcription instruction.
    ocr_prompt_policy: OcrPromptPolicy = .plain,
    ocr_config_json: []const u8 = "",
    ocr_render_dpi: u16 = 150,
    ocr_render_resolution: pdf.RenderResolutionPolicy = .requested_dpi,
    ocr_render_sampling: pdf.ImageSamplingPolicy = .auto,
    ocr_max_rendered_pixels: u64 = 40_000_000,
    ocr_max_rendered_dimension: u32 = 4096,
    ocr_prompt: []const u8 = "",
    ocr_model: []const u8 = "",
    ocr_quality: TextQualityConfig = .{},
    transcription_enabled: bool = false,
    transcription_config_json: []const u8 = "",
    route_preset: RoutePreset = .mixed_files,
    routes: []Route = &.{},
    /// Runtime-owned safety policy. This is deliberately not parsed from the
    /// producer JSON, so a document cannot raise the node's decode budget.
    pdf_decode_limits: pdf.reader.DecodeLimits = .{},
    pdf_render_max_parallel_pages: usize = 1,
    pdf_render_max_inflight_pixels: u64 = 50_000_000,
    pdf_render_max_inflight_bytes: usize = 256 * 1024 * 1024,

    pub fn usesAntflyReader(self: *const Config) bool {
        return self.antfly_ocr_reader or self.pinned_ocr_reader;
    }

    pub fn deinit(self: *Config, alloc: Allocator) void {
        if (self.filename.len > 0) alloc.free(@constCast(self.filename));
        if (self.content_type.len > 0) alloc.free(@constCast(self.content_type));
        if (self.etag.len > 0) alloc.free(@constCast(self.etag));
        if (self.checksum.len > 0) alloc.free(@constCast(self.checksum));
        if (self.version.len > 0) alloc.free(@constCast(self.version));
        if (self.last_modified.len > 0) alloc.free(@constCast(self.last_modified));
        if (self.credentials.len > 0) alloc.free(@constCast(self.credentials));
        if (self.filename_field.len > 0) alloc.free(@constCast(self.filename_field));
        if (self.content_type_field.len > 0) alloc.free(@constCast(self.content_type_field));
        if (self.etag_field.len > 0) alloc.free(@constCast(self.etag_field));
        if (self.checksum_field.len > 0) alloc.free(@constCast(self.checksum_field));
        if (self.version_field.len > 0) alloc.free(@constCast(self.version_field));
        if (self.last_modified_field.len > 0) alloc.free(@constCast(self.last_modified_field));
        alloc.free(self.native_text.captions.pages);
        alloc.free(self.native_text.captions.regions);
        alloc.free(self.detector_json);
        alloc.free(self.original_detector_json);
        alloc.free(self.detector_model);
        if (self.ocr_config_json.len > 0) alloc.free(@constCast(self.ocr_config_json));
        if (self.ocr_prompt.len > 0) alloc.free(@constCast(self.ocr_prompt));
        if (self.ocr_recovery_generator_json.len > 0) alloc.free(self.ocr_recovery_generator_json);
        if (self.preserve_from.len != 0) alloc.free(self.preserve_from);
        for (self.compare_with) |name| alloc.free(name);
        alloc.free(self.compare_with);
        if (self.ocr_recovery_model.len > 0) alloc.free(self.ocr_recovery_model);
        if (self.ocr_model.len > 0) alloc.free(@constCast(self.ocr_model));
        if (self.transcription_config_json.len > 0) alloc.free(@constCast(self.transcription_config_json));
        for (self.routes) |*route| route.deinit(alloc);
        if (self.routes.len > 0) alloc.free(self.routes);
        self.* = undefined;
    }
};

/// Budgets belong to execution, not the serialized recipe used by source
/// fingerprints. Parsed OCR config owns its invocation JSON independently.
fn rotatedInvocation(alloc: Allocator, kind: @import("asset_producer.zig").ProducerType, raw: []const u8, model: []const u8, budget: ?u32) ![]u8 {
    var data = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{ .parse_numbers = false });
    defer data.deinit();
    const adapter: OcrExecutor = if (kind == .generator) .generator else .reader;
    const target = adapter.target(&data.value);
    if (budget) |limit| try adapter.setBudget(data.arena.allocator(), target, limit);
    var spec = try @import("asset_producer.zig").ModelSpec.init(kind, target);
    try spec.replace(data.arena.allocator(), model);
    return std.json.Stringify.valueAlloc(alloc, data.value, .{});
}

fn rotateOcrModel(alloc: Allocator, config: *Config, model: []const u8, recovery: bool, budget: ?u32) !void {
    const name = if (recovery) &config.ocr_recovery_model else &config.ocr_model;
    const raw = if (recovery) &config.ocr_recovery_generator_json else &config.ocr_config_json;
    if (name.len == 0) return error.InvalidEnrichmentExecutionConfig;
    const visual = !recovery and config.ocr_mode == .visual_descriptions;
    var wire_model = model;
    const next = if (visual and !config.pinned_ocr_reader and raw.len != 0) blk: {
        const current = try record_reader.parseFromSlice(struct { provider: []const u8 }, alloc, raw.*, .{ .ignore_unknown_fields = true });
        defer current.deinit();
        if (std.mem.eql(u8, current.value.provider, "antfly")) break :blk try alloc.dupe(u8, model);
        if (std.mem.lastIndexOfScalar(u8, model, '@')) |pin| {
            const rev = model[pin + 1 ..];
            if (pin == 0 or (rev.len != 40 and rev.len != 64)) return error.InvalidEnrichmentExecutionConfig;
            for (rev) |c| if (!std.ascii.isHex(c)) return error.InvalidEnrichmentExecutionConfig;
            wire_model = model[0..pin];
        }
        break :blk try std.fmt.allocPrint(alloc, "{s}/{s}", .{ current.value.provider, model });
    } else try alloc.dupe(u8, model);
    errdefer alloc.free(next);
    if (raw.len > 0) {
        const invocation = try rotatedInvocation(alloc, if (recovery or config.ocr_executor == .generator) .generator else .reader, raw.*, wire_model, budget);
        errdefer alloc.free(invocation);
        if (recovery or config.ocr_executor == .generator) {
            try validateGeneratorConfigJson(alloc, invocation, !recovery and config.ocr_mode == .visual_descriptions);
        } else {
            try validateReaderConfigJson(alloc, invocation, effectiveOcrPrompt(config.*));
        }
        alloc.free(raw.*);
        raw.* = invocation;
    } else if (!recovery or !config.usesAntflyReader() or !@import("asset_producer.zig").validAntflyModel(model)) return error.InvalidEnrichmentExecutionConfig;
    if (!recovery) {
        if (config.ocr_quality.configured_reader.len > 0) config.ocr_quality.configured_reader = next;
        if (config.ocr_quality.grounded_reader.len > 0) config.ocr_quality.grounded_reader = next;
        config.pinned_ocr_reader = config.ocr_executor == .reader and @import("asset_producer.zig").immutableAntflyModel(wire_model);
        // A routed pin also supports an independent read. The recovery
        // path still needs a pin it can substitute on the original route.
        config.native_text.corroborate_scans = config.ocr_quality.grounded_reader.len != 0 and
            @import("pdf_corroboration.zig").readerPin(wire_model) != null;
    }
    alloc.free(name.*);
    name.* = next;
}

pub fn applyExecutionPolicy(alloc: Allocator, config: *Config, execution_json: []const u8) !void {
    const execution = @import("execution_policy.zig");
    const policy = try execution.parseExecutionPolicyJson(alloc, execution_json);
    return applyParsedExecutionPolicy(alloc, config, &policy);
}

pub fn applyParsedExecutionPolicy(alloc: Allocator, config: *Config, policy: *const @import("execution_policy.zig").ExecutionPolicy) !void {
    if (policy.invocation_model) |*model| {
        if (config.transcription_config_json.len == 0) return error.InvalidEnrichmentExecutionConfig;
        const next = try rotatedInvocation(alloc, .transcriber, config.transcription_config_json, model.slice(), null);
        alloc.free(config.transcription_config_json);
        config.transcription_config_json = next;
    }
    if (!config.ocr_enabled) {
        if (policy.ocr_reader_model != null or policy.ocr_recovery_model != null or policy.ocr_detector_model != null) return error.InvalidEnrichmentExecutionConfig;
        return;
    }
    if (policy.ocr_detector_model) |*model| {
        if (config.detector_json.len == 0) return error.InvalidEnrichmentExecutionConfig;
        const next = try rotatedInvocation(alloc, .reader, config.detector_json, model.slice(), null);
        errdefer alloc.free(next);
        try validateReaderConfigJson(alloc, next, "");
        const name = try alloc.dupe(u8, model.slice());
        if (config.original_detector_json.len == 0) config.original_detector_json = config.detector_json else alloc.free(config.detector_json);
        config.detector_json = next;
        alloc.free(config.detector_model);
        config.detector_model = name;
    }
    if (policy.ocr_reader_model) |*model| try rotateOcrModel(alloc, config, model.slice(), false, policy.max_output_tokens_per_item);
    if (policy.ocr_recovery_model) |*model| try rotateOcrModel(alloc, config, model.slice(), true, policy.max_output_tokens_per_item);
    config.max_ocr_recovery_regions = policy.max_ocr_recovery_regions;
    if (policy.ocr_recovery_model == null and config.ocr_recovery_generator_json.len != 0) {
        if (try OcrExecutor.generator.withBudgetAlloc(alloc, config.ocr_recovery_generator_json, policy.max_output_tokens_per_item)) |updated| {
            alloc.free(config.ocr_recovery_generator_json);
            config.ocr_recovery_generator_json = updated;
        }
    }
    if (policy.ocr_reader_model == null) {
        if (try config.ocr_executor.withBudgetAlloc(alloc, config.ocr_config_json, policy.max_output_tokens_per_item)) |updated| {
            if (config.ocr_config_json.len > 0) alloc.free(config.ocr_config_json);
            config.ocr_config_json = updated;
        }
    }
}

test "content aware OCR reader budget leaves unknown generator options intact across rotations" {
    const a = std.testing.allocator;
    const recipe =
        \\{"ocr":{"reader":{"provider":"openai","model":"original","max_tokens":9,"max_completion_tokens":31,"generator":{"max_tokens":47}}}}
    ;
    for ([_][]const u8{
        "{\"max_output_tokens_per_item\":73}",
        "{\"ocr_reader_model\":\"new\",\"max_output_tokens_per_item\":73}",
    }) |policy| {
        var config = try parseConfig(a, recipe);
        defer config.deinit(a);
        try applyExecutionPolicy(a, &config, policy);
        const raw = effectiveOcrConfigJson(config);
        const parsed = try std.json.parseFromSlice(reader_config.Config, a, raw, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        try std.testing.expectEqual(@as(?i64, 73), parsed.value.max_tokens);
        try std.testing.expect(std.mem.indexOf(u8, raw, "\"max_completion_tokens\":31") != null);
        try std.testing.expect(std.mem.indexOf(u8, raw, "\"generator\":{\"max_tokens\":47}") != null);
    }
}

test "content aware OCR generator rotation binds the credentialed adapter and records its name" {
    const a = std.testing.allocator;
    const recipe =
        \\{"ocr":{"generator":{"provider":"vertex","model":"wrapper","generator":{"provider":"openai","model":"sent","max_completion_tokens":11}}}}
    ;
    var config = try parseConfig(a, recipe);
    defer config.deinit(a);
    try std.testing.expectEqualStrings("sent", config.ocr_model);
    try std.testing.expectEqualStrings("sent", config.ocr_quality.configured_reader);
    try applyExecutionPolicy(a, &config,
        \\{"ocr_reader_model":"next","max_output_tokens_per_item":73}
    );
    try std.testing.expectEqualStrings("next", config.ocr_quality.configured_reader);
    var parsed = try @import("../../../generating/producer_config.zig").parse(a, effectiveOcrConfigJson(config));
    defer parsed.deinit(a);
    try std.testing.expectEqualStrings("next", parsed.generator.model);
    try std.testing.expectEqual(@as(?i64, 73), parsed.generator.max_completion_tokens);
    try std.testing.expect(std.mem.indexOf(u8, effectiveOcrConfigJson(config), "\"model\":\"wrapper\"") != null);
}

test "content aware OCR recovery respects user selectors and inherits effective invocation settings" {
    const alloc = std.testing.allocator;
    const primary = "acme/main@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const fallback = "acme/detector@bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const recipe = "{\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"" ++ primary ++ "\",\"api_url\":\"http://example.test/inference\"},\"recovery_model\":\"" ++ fallback ++ "\"}}";
    var config = try parseConfig(alloc, recipe);
    defer config.deinit(alloc);
    try applyExecutionPolicy(alloc, &config, "{\"max_output_tokens_per_item\":64}");
    const alt = (try recoveryReaderConfigAlloc(alloc, config)).?;
    defer alloc.free(alt);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, alt, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings(fallback, parsed.value.object.get("model").?.string);
    try std.testing.expectEqualStrings("http://example.test/inference", parsed.value.object.get("api_url").?.string);
    try std.testing.expectEqual(@as(i64, 64), parsed.value.object.get("max_tokens").?.integer);
    try std.testing.expect(std.mem.indexOf(u8, config.ocr_config_json, primary) != null);
    var rolling = try parseConfig(alloc,
        \\{"ocr":{"reader":{"provider":"antfly","model":"acme/mutable"},"recovery_model":"large","content_aware":true,"prompt":"grounding","detector":{"provider":"antfly","model":"det"}}}
    );
    defer rolling.deinit(alloc);
    try std.testing.expect(rolling.usesAntflyReader() and !rolling.pinned_ocr_reader);
    try applyExecutionPolicy(alloc, &rolling,
        \\{"ocr_reader_model":"reader","ocr_recovery_model":"fallback","ocr_detector_model":"det-v2"}
    );
    try std.testing.expectEqualStrings("reader", rolling.ocr_model);
    try std.testing.expectEqualStrings("det-v2", rolling.detector_model);
    const alternate = (try recoveryReaderConfigAlloc(alloc, rolling)).?;
    defer alloc.free(alternate);
    try std.testing.expect(std.mem.indexOf(u8, alternate, "\"fallback\"") != null);
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc,
        \\{"ocr":{"reader":{"provider":"antfly","model":"acme/mutable"},"recovery_model":"acme/large@bad"}}
    ));
    const prefix = "{\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"" ++ primary ++ "\"},\"recovery_generator\":{\"provider\":\"antfly\",\"model\":\"" ++ fallback ++ "\"";
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc, prefix ++ ",\"output_schema\":{}}}}"));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc, prefix ++ "},\"recovery_model\":\"" ++ fallback ++ "\"}}"));
    var generator = try parseConfig(alloc, prefix ++ ",\"max_tokens\":128}}}");
    defer generator.deinit(alloc);
    try applyExecutionPolicy(alloc, &generator, "{\"max_output_tokens_per_item\":96}");
    const execution = (try recoveryReaderConfigAlloc(alloc, generator)).?;
    defer alloc.free(execution);
    const resolved = try std.json.parseFromSlice(std.json.Value, alloc, execution, .{});
    defer resolved.deinit();
    try std.testing.expectEqual(@as(i64, 96), resolved.value.object.get("max_tokens").?.integer);
}

test "document extraction parses explicit render resolution policy" {
    var default_config = try parseConfig(std.testing.allocator, "{}");
    defer default_config.deinit(std.testing.allocator);
    try std.testing.expectEqual(pdf.RenderResolutionPolicy.requested_dpi, default_config.ocr_render_resolution);
    var adaptive = try parseConfig(std.testing.allocator, "{\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"r\"},\"render\":{\"resolution\":\"model_input\"}}}");
    defer adaptive.deinit(std.testing.allocator);
    try std.testing.expectEqual(pdf.RenderResolutionPolicy.model_input, adaptive.ocr_render_resolution);
    try std.testing.expectEqual(@as(u16, 3), renderPolicy(adaptive).version);
    try std.testing.expectEqual(@as(u16, 3), renderPolicy(default_config).version);
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(std.testing.allocator, "{\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"r\"},\"render\":{\"resolution\":\"automatic\"}}}"));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(std.testing.allocator, "{\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"r\"},\"render\":{\"resolution\":123}}}"));
}
test "document extraction parses independent native text policy and quality" {
    const alloc = std.testing.allocator;
    var defaults = try parseConfig(alloc, "{}");
    defer defaults.deinit(alloc);
    try std.testing.expectEqual(NativeTextPolicy.page, defaults.native_text.policy);
    try std.testing.expectEqual(@as(usize, 50), defaults.native_text.quality.min_chars);
    try std.testing.expect(!defaults.ocr_enabled);
    const native_pass = assessTextQuality("This native PDF page contains enough readable words to pass its independent quality policy without enabling optical character recognition.", defaults.native_text.quality);
    const native_fail = assessTextQuality("", defaults.native_text.quality);
    try std.testing.expect(!native_pass.needsFallback());
    try std.testing.expect(native_fail.needsFallback());

    var tuned = try parseConfig(alloc,
        \\{"native_text":{"policy":"visible","quality":{"min_chars":7,"max_replacement_ratio":0.2}},"ocr":{"reader":{"provider":"antfly","model":"reader"},"quality":{"min_chars":91}}}
    );
    defer tuned.deinit(alloc);
    try std.testing.expectEqual(NativeTextPolicy.visible, tuned.native_text.policy);
    try std.testing.expectEqual(@as(usize, 7), tuned.native_text.quality.min_chars);
    try std.testing.expectEqual(@as(f64, 0.2), tuned.native_text.quality.max_replacement_ratio);
    try std.testing.expectEqual(@as(usize, 91), tuned.ocr_quality.min_chars);

    inline for (.{
        "{\"native_text\":true}",
        "{\"native_text\":{\"policy\":\"automatic\"}}",
        "{\"native_text\":{\"policy\":1}}",
        "{\"native_text\":{\"quality\":false}}",
        "{\"native_text\":{\"quality\":{\"min_chars\":-1}}}",
        "{\"native_text\":{\"quality\":{\"unknown\":1}}}",
        "{\"native_text\":{\"quality\":{\"max_corrupted_line_ratio\":1.1}}}",
        "{\"native_text\":{\"unknown\":1}}",
    }) |invalid| try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc, invalid));
}

pub const OcrMode = enum {
    visual_descriptions,
    auto,
    always,
};

pub const OcrPromptPolicy = enum {
    generic,
    plain,
};

pub const default_ocr_prompt = "Transcribe this page faithfully. Preserve reading order, headings, lists, and table structure. Render tables as Markdown with one row per visual row. Do not summarize, infer, or omit text. Return only the transcription.";
pub const florence_ocr_prompt = "<OCR>";
pub const florence_ocr_canonical_prompt = "What is the text in the image?";

pub fn effectiveOcrPrompt(config: Config) []const u8 {
    if (config.ocr_prompt.len > 0) return config.ocr_prompt;
    return switch (config.ocr_prompt_policy) {
        .generic => default_ocr_prompt,
        .plain => "",
    };
}

/// An empty prompt lets the reader run its own OCR task. Florence expands both
/// an empty prompt and `<OCR>` to its canonical question, which a weak decode
/// can echo back verbatim.
pub fn isOcrPromptEcho(text: []const u8, prompt: []const u8) bool {
    if (prompt.len == 0 or std.mem.eql(u8, prompt, florence_ocr_prompt))
        return normalizedPromptTextEqual(text, florence_ocr_prompt) or
            normalizedPromptTextEqual(text, florence_ocr_canonical_prompt);
    return normalizedPromptTextEqual(text, prompt);
}

fn normalizedPromptTextEqual(a_raw: []const u8, b_raw: []const u8) bool {
    const a = std.mem.trim(u8, a_raw, &std.ascii.whitespace);
    const b = std.mem.trim(u8, b_raw, &std.ascii.whitespace);
    var ai: usize = 0;
    var bi: usize = 0;
    while (true) {
        while (ai < a.len and a[ai] < 0x80 and !std.ascii.isAlphanumeric(a[ai])) ai += 1;
        while (bi < b.len and b[bi] < 0x80 and !std.ascii.isAlphanumeric(b[bi])) bi += 1;
        if (ai == a.len or bi == b.len) return ai == a.len and bi == b.len;
        const ac = if (a[ai] < 0x80) std.ascii.toLower(a[ai]) else a[ai];
        const bc = if (b[bi] < 0x80) std.ascii.toLower(b[bi]) else b[bi];
        if (ac != bc) return false;
        ai += 1;
        bi += 1;
    }
}

pub const TextQualityConfig = struct {
    /// Borrowed output acceptance criteria for the generated-text batch.
    grounded_reader: []const u8 = "",
    /// Borrowed from Config. Records the invocation binding separately
    /// from any concrete reader attribution supplied by inference.
    configured_reader: []const u8 = "",
    caption_regions: []const CaptionRegion = &.{},
    min_chars: usize = 50,
    garbled_min_words: usize = 20,
    garbled_sample_words: usize = 50,
    max_single_char_word_ratio: f64 = 0.40,
    min_line_chars: usize = 15,
    max_corrupted_line_ratio: f64 = 0.20,
    max_font_corruption: f64 = 0.50,
    max_replacement_ratio: f64 = 0.05,

    /// Sharing rendered pages depends on the page selection criteria.
    /// Each consumer runs its own model and stamps its own configured reader.
    /// A completed result additionally requires the exact invocation.
    pub fn sameSelection(a: *const @This(), b: *const @This()) bool {
        inline for (comptime std.meta.fieldNames(@This())) |name| {
            if (comptime std.mem.eql(u8, name, "configured_reader")) continue;
            const lhs = @field(a, name);
            const rhs = @field(b, name);
            const same = switch (@TypeOf(lhs)) {
                []const u8 => std.mem.eql(u8, lhs, rhs),
                []const CaptionRegion => CaptionSelection.sameRegions(lhs, rhs),
                else => std.meta.eql(lhs, rhs),
            };
            if (!same) return false;
        }
        return true;
    }
};

pub const TextQuality = struct {
    too_short: bool = false,
    garbled: bool = false,
    font_corrupted: bool = false,
    replacement_corrupted: bool = false,
    single_char_word_ratio: f64 = 0,
    corrupted_line_ratio: f64 = 0,
    replacement_char_ratio: f64 = 0,
    trimmed_len: usize = 0,
    /// Valid UTF-8 codepoints, excluding Unicode White_Space.
    non_whitespace_chars: usize = 0,

    pub fn needsFallback(self: TextQuality) bool {
        return self.too_short or self.garbled or self.font_corrupted or self.replacement_corrupted;
    }

    pub fn failureCount(self: TextQuality) u8 {
        return @as(u8, @intFromBool(self.too_short)) +
            @as(u8, @intFromBool(self.garbled)) +
            @as(u8, @intFromBool(self.font_corrupted)) +
            @as(u8, @intFromBool(self.replacement_corrupted));
    }
};

fn isContentCharacter(cp: u21) bool {
    // Unicode White_Space, matching the fixed text chunker's min_chars rule.
    return switch (cp) {
        0x09...0x0d, 0x20, 0x85, 0xa0, 0x1680, 0x2000...0x200a, 0x2028, 0x2029, 0x202f, 0x205f, 0x3000 => false,
        else => true,
    };
}

/// Match text chunking's length unit: non-whitespace Unicode scalar values.
fn countContentChars(text: []const u8) usize {
    const view = std.unicode.Utf8View.init(text) catch return 0;
    var iter = view.iterator();
    var count: usize = 0;
    while (iter.nextCodepoint()) |cp| {
        if (isContentCharacter(cp)) count += 1;
    }
    return count;
}

pub fn assessTextQuality(text: []const u8, config: TextQualityConfig) TextQuality {
    const trimmed = std.mem.trim(u8, text, &std.ascii.whitespace);
    var out = TextQuality{ .trimmed_len = trimmed.len };

    var word_count: usize = 0;
    var sampled_words: usize = 0;
    var suspicious_words: usize = 0;
    var words = std.mem.tokenizeAny(u8, trimmed, &std.ascii.whitespace);
    while (words.next() != null) word_count += 1;
    // A spaced heading must not condemn an otherwise readable page, and a
    // clean heading must not hide corruption later in it. Take one sample
    // per word interval without retaining token slices. Deterministic jitter
    // avoids aliasing repeated rows or sentences at a fixed word stride.
    if (config.garbled_sample_words > 0 and word_count > 0) {
        const stride = word_count / config.garbled_sample_words +
            @intFromBool(word_count % config.garbled_sample_words != 0);
        var random = std.Random.DefaultPrng.init(0);
        var interval_start: usize = 0;
        var next_sample = random.random().uintLessThan(usize, @min(stride, word_count));
        var word_index: usize = 0;
        words = std.mem.tokenizeAny(u8, trimmed, &std.ascii.whitespace);
        while (words.next()) |word| : (word_index += 1) {
            if (word_index != next_sample) continue;
            sampled_words += 1;
            if (word.len == 1 and std.mem.indexOfScalar(u8, ".-Xxv:", word[0]) == null) suspicious_words += 1;
            if (stride >= word_count - interval_start) break;
            interval_start += stride;
            next_sample = interval_start +
                random.random().uintLessThan(usize, @min(stride, word_count - interval_start));
        }
    }
    if (sampled_words > 0) out.single_char_word_ratio = @as(f64, @floatFromInt(suspicious_words)) / @as(f64, @floatFromInt(sampled_words));
    out.garbled = word_count >= config.garbled_min_words and out.single_char_word_ratio > config.max_single_char_word_ratio;

    var substantial_lines: usize = 0;
    var corrupted_lines: usize = 0;
    var lines = std.mem.splitScalar(u8, trimmed, '\n');
    while (lines.next()) |line_raw| {
        const line = std.mem.trim(u8, line_raw, &std.ascii.whitespace);
        if (countContentChars(line) < config.min_line_chars) continue;
        substantial_lines += 1;
        if (fontCorruptionScore(line) > config.max_font_corruption) corrupted_lines += 1;
    }
    if (substantial_lines > 0) out.corrupted_line_ratio = @as(f64, @floatFromInt(corrupted_lines)) / @as(f64, @floatFromInt(substantial_lines));
    out.font_corrupted = out.corrupted_line_ratio > config.max_corrupted_line_ratio;

    var codepoints: usize = 0;
    var replacements: usize = 0;
    const view = std.unicode.Utf8View.init(trimmed) catch null;
    if (view) |valid_view| {
        var iter = valid_view.iterator();
        while (iter.nextCodepoint()) |cp| {
            codepoints += 1;
            if (isContentCharacter(cp)) out.non_whitespace_chars += 1;
            if (cp == 0xfffd) replacements += 1;
        }
    } else {
        codepoints = trimmed.len;
        var cursor: usize = 0;
        while (std.mem.indexOfPos(u8, trimmed, cursor, "\xef\xbf\xbd")) |idx| {
            replacements += 1;
            cursor = idx + 3;
        }
    }
    if (codepoints > 0) out.replacement_char_ratio = @as(f64, @floatFromInt(replacements)) / @as(f64, @floatFromInt(codepoints));
    out.replacement_corrupted = out.replacement_char_ratio > config.max_replacement_ratio;
    out.too_short = out.non_whitespace_chars < config.min_chars;
    return out;
}

pub fn hasMeaningfulOcrContent(text: []const u8) bool {
    const view = std.unicode.Utf8View.init(text) catch return false;
    var iter = view.iterator();
    while (iter.nextCodepoint()) |cp| {
        if (cp < 0x80) {
            if (std.ascii.isAlphanumeric(@intCast(cp))) return true;
            continue;
        }
        if ((cp >= 0x00c0 and cp <= 0x02af) or
            (cp >= 0x0370 and cp <= 0x052f) or
            (cp >= 0x0590 and cp <= 0x0e7f) or
            (cp >= 0x3040 and cp <= 0x30ff) or
            (cp >= 0x3400 and cp <= 0x4dbf) or
            (cp >= 0x4e00 and cp <= 0x9fff) or
            (cp >= 0xac00 and cp <= 0xd7af) or
            (cp >= 0xf900 and cp <= 0xfaff)) return true;
    }
    return false;
}

fn fontCorruptionScore(text_raw: []const u8) f64 {
    const text = std.mem.trim(u8, text_raw, &std.ascii.whitespace);
    if (text.len < 10) return 0;
    var letters: usize = 0;
    var vowels: usize = 0;
    var consonant_runs: usize = 0;
    var consonant_run: usize = 0;
    for (text) |ch| {
        if (!std.ascii.isAlphabetic(ch)) {
            if (consonant_run >= 4) consonant_runs += 1;
            consonant_run = 0;
            continue;
        }
        letters += 1;
        if (std.mem.indexOfScalar(u8, "aeiouAEIOU", ch) != null) {
            vowels += 1;
            if (consonant_run >= 4) consonant_runs += 1;
            consonant_run = 0;
        } else consonant_run += 1;
    }
    if (consonant_run >= 4) consonant_runs += 1;
    if (letters == 0) return 0;

    // Only natural-language-looking alphabetic words participate in the font
    // corruption signal. Financial tables legitimately contain dense runs of
    // tickers, currency, identifiers, and mixed capitalization; treating those
    // as prose caused otherwise usable pages to OCR in their entirety.
    var eligible_word_count: usize = 0;
    var no_vowel_long_words: usize = 0;
    var words = std.mem.tokenizeAny(u8, text, &std.ascii.whitespace);
    while (words.next()) |word_raw| {
        const word = std.mem.trim(u8, word_raw, ".,!?;:\"'()[]{}$%");
        if (word.len <= 4) continue;
        var alphabetic = true;
        var has_vowel = false;
        for (word) |ch| {
            if (!std.ascii.isAlphabetic(ch)) {
                alphabetic = false;
                break;
            }
            if (std.mem.indexOfScalar(u8, "aeiouAEIOU", ch) != null) has_vowel = true;
        }
        if (!alphabetic) continue;
        eligible_word_count += 1;
        if (!has_vowel) no_vowel_long_words += 1;
    }
    if (eligible_word_count < 4) return 0;

    var score: f64 = 0;
    const consonant_ratio = @as(f64, @floatFromInt(consonant_runs)) / @as(f64, @floatFromInt(eligible_word_count));
    if (consonant_runs > 0 and consonant_ratio > 0.3) score += 0.4;
    const vowel_ratio = @as(f64, @floatFromInt(vowels)) / @as(f64, @floatFromInt(letters));
    if (vowel_ratio < 0.15) score += 0.4;
    if (@as(f64, @floatFromInt(no_vowel_long_words)) / @as(f64, @floatFromInt(eligible_word_count)) > 0.5) score += 0.3;
    return @min(1.0, score);
}

pub fn preferOcrText(embedded: TextQuality, ocr: TextQuality) bool {
    // Absence is not a clean candidate. Empty text has zero corruption ratios
    // and must not win those tie-breakers against a short transcription.
    if (ocr.trimmed_len == 0) return false;
    if (embedded.trimmed_len == 0) return true;
    // A trivial OCR response must never erase a substantial embedded
    // candidate. This can otherwise happen when both candidates have one
    // quality failure (for example embedded `.garbled` versus OCR
    // `.too_short`) and the ratio tie-breakers favor the one-character OCR.
    if (ocr.too_short and !embedded.too_short and
        !embedded.font_corrupted and !embedded.replacement_corrupted) return false;
    // Fragmentation does not make decoded content expendable. A cleaner
    // partial transcription must not erase most of a page. Count characters
    // without whitespace so faithful reconstruction can still join fragments.
    if (!embedded.font_corrupted and !embedded.replacement_corrupted and
        ocr.non_whitespace_chars *| 2 < embedded.non_whitespace_chars) return false;
    if (embedded.needsFallback() != ocr.needsFallback()) return !ocr.needsFallback();
    // Both candidates pass every configured check. Sampling differences or
    // extra OCR text do not establish an improvement over readable source text.
    // Forced mode guarantees an attempt; it does not bypass source retention.
    if (!embedded.needsFallback()) return false;
    if (embedded.failureCount() != ocr.failureCount()) return ocr.failureCount() < embedded.failureCount();
    if (embedded.replacement_char_ratio != ocr.replacement_char_ratio) return ocr.replacement_char_ratio < embedded.replacement_char_ratio;
    if (embedded.corrupted_line_ratio != ocr.corrupted_line_ratio) return ocr.corrupted_line_ratio < embedded.corrupted_line_ratio;
    if (embedded.single_char_word_ratio != ocr.single_char_word_ratio) return ocr.single_char_word_ratio < embedded.single_char_word_ratio;
    return ocr.trimmed_len > embedded.trimmed_len;
}

/// Content-aware merger policy for numeric records. Vision OCR can improve
/// prose quality while silently dropping values; when embedded PDF text
/// contains substantial numeric content, require the OCR candidate to retain
/// most of its numeric-token occurrences before replacing it.
pub fn preferOcrTextForContentAlloc(alloc: Allocator, embedded_text: []const u8, ocr_text: []const u8, embedded: TextQuality, ocr: TextQuality) !bool {
    return (try chooseOcrTextForContentAlloc(alloc, embedded_text, ocr_text, embedded, ocr)) != .embedded;
}

pub const OcrTextChoice = enum { embedded, ocr, ocr_with_embedded_numeric_rows };

const max_numeric_recall_unique_tokens: usize = 65_536;
const max_numeric_recall_token_occurrences: usize = 1_000_000;

pub fn chooseOcrTextForContentAlloc(alloc: Allocator, embedded_text: []const u8, ocr_text: []const u8, embedded: TextQuality, ocr: TextQuality) !OcrTextChoice {
    // Apply content eligibility before comparing two available candidates.
    // Prompt-echo validation remains the executor's responsibility.
    if (!hasMeaningfulOcrContent(ocr_text)) return .embedded;
    if (std.mem.trim(u8, embedded_text, &std.ascii.whitespace).len == 0) return .ocr;
    const quality_prefers_ocr = preferOcrText(embedded, ocr);
    if (!quality_prefers_ocr) return .embedded;
    if (@import("grounded_page.zig").matchesEmbeddedGrid(embedded_text, ocr_text)) return .ocr;
    const numeric_recall = try numericTokenRecallAlloc(alloc, embedded_text, ocr_text);
    // A page that exceeds the bounded comparison workspace is too dense to
    // prove OCR numeric recall safely. Preserve the embedded text rather than
    // failing the document or silently accepting a lossy transcription.
    if (!numeric_recall.complete) return .embedded;
    if (numeric_recall.reference_count >= 8 and numeric_recall.recall < 0.85 and
        embedded.replacement_char_ratio <= 0.20)
        return .ocr_with_embedded_numeric_rows;
    return .ocr;
}

/// Append embedded lines containing numeric occurrences absent from OCR.
/// Candidate token counts are consumed in document order, so repeated and
/// signed values are handled as a multiset instead of one set membership.
pub fn mergeOcrWithEmbeddedNumericRowsAlloc(alloc: Allocator, embedded_text: []const u8, ocr_text: []const u8) ![]u8 {
    if (@import("grounded_page.zig").matchesEmbeddedGrid(embedded_text, ocr_text)) return alloc.dupe(u8, ocr_text);
    return try mergeOcrWithEmbeddedNumericRowsWithLimitsAlloc(
        alloc,
        embedded_text,
        ocr_text,
        max_numeric_recall_unique_tokens,
        max_numeric_recall_token_occurrences,
    );
}

const EmbeddedNumericRow = struct {
    corrupted: bool = false,
    fragmented_prose: bool = false,
    has_bare_digits: bool = false,

    fn numericToken(self: @This(), raw: []const u8) ?[]const u8 {
        if (self.corrupted) return null;
        const token = normalizedNumericToken(raw) orelse return null;
        if (self.fragmented_prose and isBareNumericGlyph(raw, token)) return null;
        return token;
    }
};

fn isBareNumericGlyph(raw: []const u8, normalized: []const u8) bool {
    // Attached signs, currency and percentages are value syntax, rather than
    // isolated digit glyphs. Keep the normalized key and original formatting.
    return normalized.len == 1 and std.ascii.isDigit(normalized[0]) and
        std.mem.indexOfAny(u8, raw, "$%") == null;
}

fn assessEmbeddedNumericRow(line: []const u8) EmbeddedNumericRow {
    const config = TextQualityConfig{ .min_chars = 0 };
    const quality = assessTextQuality(line, config);
    if (quality.font_corrupted or quality.replacement_corrupted) return .{ .corrupted = true };
    // Rows are usually shorter than the page-level garbled-word minimum.
    // Count alphabetic tokens independently so numeric cells neither signal
    // fragmentation nor dilute evidence of a broken label. Also require a
    // sustained run of fragments: interleaved labels such as "Class A Class B"
    // and letter/value pairs are reliable even with many single-letter tokens.
    var words = std.mem.tokenizeAny(u8, line, &std.ascii.whitespace);
    var alphabetic_words: usize = 0;
    var single_letters: usize = 0;
    var fragment_run: usize = 0;
    var run_has_lowercase = false;
    var has_fragmented_word = false;
    var has_bare_digits = false;
    while (words.next()) |raw_word| {
        if (normalizedNumericToken(raw_word)) |token| {
            if (isBareNumericGlyph(raw_word, token)) has_bare_digits = true;
        }
        const word = std.mem.trim(u8, raw_word, ".,!?;:\"'()[]{}");
        if (word.len == 0) continue;
        var alphabetic = true;
        for (word) |byte| {
            if (!std.ascii.isAlphabetic(byte)) {
                alphabetic = false;
                break;
            }
        }
        if (!alphabetic) {
            fragment_run = 0;
            run_has_lowercase = false;
            continue;
        }
        alphabetic_words += 1;
        if (word.len == 1 and std.ascii.isAlphabetic(word[0]) and
            std.mem.indexOfScalar(u8, "Xxv", word[0]) == null)
        {
            single_letters += 1;
            fragment_run += 1;
            run_has_lowercase = run_has_lowercase or std.ascii.isLower(word[0]);
            // All-uppercase single-letter column headings are not prose.
            if (fragment_run >= 4 and run_has_lowercase) has_fragmented_word = true;
        } else {
            fragment_run = 0;
            run_has_lowercase = false;
        }
    }
    return .{
        .fragmented_prose = has_fragmented_word and
            @as(f64, @floatFromInt(single_letters)) / @as(f64, @floatFromInt(alphabetic_words)) > config.max_single_char_word_ratio,
        .has_bare_digits = has_bare_digits,
    };
}

fn mergeOcrWithEmbeddedNumericRowsWithLimitsAlloc(
    alloc: Allocator,
    embedded_text: []const u8,
    ocr_text: []const u8,
    max_unique_tokens: usize,
    max_token_occurrences: usize,
) ![]u8 {
    var candidate_counts = std.StringHashMapUnmanaged(u32).empty;
    defer candidate_counts.deinit(alloc);
    var reference_occurrences: usize = 0;
    var tokens = std.mem.tokenizeAny(u8, "", &std.ascii.whitespace);
    var reference_lines = std.mem.splitScalar(u8, embedded_text, '\n');
    while (reference_lines.next()) |line| {
        const row = assessEmbeddedNumericRow(line);
        tokens = std.mem.tokenizeAny(u8, line, &std.ascii.whitespace);
        while (tokens.next()) |raw| {
            const token = row.numericToken(raw) orelse continue;
            reference_occurrences +|= 1;
            if (reference_occurrences > max_token_occurrences)
                return try appendOcrWithEmbeddedNumericRowsAlloc(alloc, ocr_text, embedded_text);
            const entry = try candidate_counts.getOrPut(alloc, token);
            if (!entry.found_existing) {
                if (candidate_counts.count() > max_unique_tokens)
                    return try appendOcrWithEmbeddedNumericRowsAlloc(alloc, ocr_text, embedded_text);
                entry.value_ptr.* = 0;
            }
        }
    }
    var candidate_occurrences: usize = 0;
    tokens = std.mem.tokenizeAny(u8, ocr_text, &std.ascii.whitespace);
    while (tokens.next()) |raw| {
        const token = normalizedNumericToken(raw) orelse continue;
        candidate_occurrences +|= 1;
        if (candidate_occurrences > max_token_occurrences)
            return try appendOcrWithEmbeddedNumericRowsAlloc(alloc, ocr_text, embedded_text);
        if (candidate_counts.getPtr(token)) |count| count.* +|= 1;
    }

    var retained = std.ArrayList(u8).empty;
    defer retained.deinit(alloc);
    var previous_line: ?[]const u8 = null;
    var previous_line_has_numeric = false;
    var previous_appended = false;
    var lines = std.mem.splitScalar(u8, embedded_text, '\n');
    while (lines.next()) |raw_line| {
        const line = std.mem.trim(u8, raw_line, " \t\r");
        const row = assessEmbeddedNumericRow(line);
        if (row.corrupted) {
            previous_line = null;
            previous_line_has_numeric = false;
            previous_appended = false;
            continue;
        }
        var numeric_count: usize = 0;
        var missing_count: usize = 0;
        tokens = std.mem.tokenizeAny(u8, line, &std.ascii.whitespace);
        while (tokens.next()) |raw| {
            const token = row.numericToken(raw) orelse continue;
            numeric_count += 1;
            if (candidate_counts.getPtr(token)) |count| {
                if (count.* > 0) {
                    count.* -= 1;
                    continue;
                }
            }
            missing_count += 1;
        }
        if (row.fragmented_prose and (row.has_bare_digits or numeric_count == 0)) {
            // Mixed rows must not reintroduce rejected digit fragments or
            // become a broken header for the next row. Recover only intact
            // values, retaining signs, currency and duplicate occurrences.
            if (missing_count > 0) {
                var separator: []const u8 = "";
                tokens = std.mem.tokenizeAny(u8, line, &std.ascii.whitespace);
                while (tokens.next()) |raw| {
                    if (row.numericToken(raw) == null) continue;
                    try retained.appendSlice(alloc, separator);
                    try retained.appendSlice(alloc, raw);
                    separator = " ";
                }
                try retained.append(alloc, '\n');
            }
            previous_line = null;
            previous_line_has_numeric = false;
            previous_appended = false;
            continue;
        }
        if (missing_count > 0) {
            // Retain the complete source line, even when OCR matched some of
            // its values: isolated normalized tokens lose labels, currency,
            // percentages, and the relationships between values.
            if (!previous_appended and !previous_line_has_numeric) if (previous_line) |header| {
                if (header.len > 0) {
                    try retained.appendSlice(alloc, header);
                    try retained.append(alloc, '\n');
                }
            };
            try retained.appendSlice(alloc, line);
            try retained.append(alloc, '\n');
            previous_appended = true;
        } else {
            previous_appended = false;
        }
        previous_line = line;
        previous_line_has_numeric = numeric_count > 0;
    }
    if (retained.items.len == 0) return try alloc.dupe(u8, ocr_text);
    return try appendOcrWithEmbeddedNumericRowsAlloc(alloc, ocr_text, retained.items);
}

fn appendOcrWithEmbeddedNumericRowsAlloc(alloc: Allocator, ocr_text: []const u8, embedded_rows: []const u8) ![]u8 {
    return try std.fmt.allocPrint(
        alloc,
        "{s}\n\n--- Embedded PDF rows preserved for numeric accuracy ---\n{s}",
        .{ std.mem.trimEnd(u8, ocr_text, &std.ascii.whitespace), std.mem.trimEnd(u8, embedded_rows, &std.ascii.whitespace) },
    );
}

const NumericTokenRecall = struct { reference_count: usize, recall: f64, complete: bool = true };

fn numericTokenRecallAlloc(alloc: Allocator, reference: []const u8, candidate: []const u8) !NumericTokenRecall {
    return try numericTokenRecallAllocWithLimits(
        alloc,
        reference,
        candidate,
        max_numeric_recall_unique_tokens,
        max_numeric_recall_token_occurrences,
    );
}

fn numericTokenRecallAllocWithLimits(
    alloc: Allocator,
    reference: []const u8,
    candidate: []const u8,
    max_unique_tokens: usize,
    max_token_occurrences: usize,
) !NumericTokenRecall {
    var remaining = std.StringHashMapUnmanaged(u32).empty;
    defer remaining.deinit(alloc);
    var reference_count: usize = 0;
    var tokens = std.mem.tokenizeAny(u8, "", &std.ascii.whitespace);
    var reference_lines = std.mem.splitScalar(u8, reference, '\n');
    while (reference_lines.next()) |line| {
        const row = assessEmbeddedNumericRow(line);
        tokens = std.mem.tokenizeAny(u8, line, &std.ascii.whitespace);
        while (tokens.next()) |raw| {
            const token = row.numericToken(raw) orelse continue;
            reference_count +|= 1;
            if (reference_count > max_token_occurrences)
                return .{ .reference_count = reference_count, .recall = 0, .complete = false };
            // Keys borrow from `reference`, which outlives this page-local map.
            // Avoid one allocation per table cell while preserving duplicate
            // counts for recall.
            const entry = try remaining.getOrPut(alloc, token);
            if (!entry.found_existing) {
                if (remaining.count() > max_unique_tokens)
                    return .{ .reference_count = reference_count, .recall = 0, .complete = false };
                entry.key_ptr.* = token;
                entry.value_ptr.* = 0;
            }
            entry.value_ptr.* +|= 1;
        }
    }
    if (reference_count == 0) return .{ .reference_count = 0, .recall = 1.0 };

    var matched: usize = 0;
    var candidate_count: usize = 0;
    tokens = std.mem.tokenizeAny(u8, candidate, &std.ascii.whitespace);
    while (tokens.next()) |raw| {
        const token = normalizedNumericToken(raw) orelse continue;
        candidate_count +|= 1;
        if (candidate_count > max_token_occurrences)
            return .{ .reference_count = reference_count, .recall = 0, .complete = false };
        if (remaining.getPtr(token)) |count| if (count.* > 0) {
            count.* -= 1;
            matched += 1;
        };
    }
    return .{
        .reference_count = reference_count,
        .recall = @as(f64, @floatFromInt(matched)) / @as(f64, @floatFromInt(reference_count)),
    };
}

fn normalizedNumericToken(raw: []const u8) ?[]const u8 {
    const token = std.mem.trim(u8, raw, "|,;:()[]{}<>$%*`_\"");
    if (token.len == 0 or token.len > 64) return null;
    for (token) |byte| if (std.ascii.isDigit(byte)) return token;
    return null;
}

// Bind the classification to the fingerprinted output diagnostic. Applying
// new heuristics to old units would invalidate selective retry inventories.
pub fn pdfOutputQualityAlloc(alloc: Allocator, quality: TextQuality, text: []const u8) ![]u8 {
    const json = try ocrQualityJsonAlloc(alloc, quality);
    if (!missingContactLabels(text)) return json;
    defer alloc.free(json);
    // Keep TextQuality's reflected native payload schema unchanged. The
    // extra key belongs only to the opaque JSON for selected OCR output.
    std.debug.assert(json[json.len - 1] == '}');
    return std.mem.concat(alloc, u8, &.{ json[0 .. json.len - 1], ",\"missing_contact_labels\":true}" });
}

pub fn pdfReaderQualityAlloc(alloc: Allocator, quality: TextQuality, text: []const u8, binding: []const u8) ![]u8 {
    const base = try pdfOutputQualityAlloc(alloc, quality, text);
    if (binding.len == 0) return base;
    defer alloc.free(base);
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(binding, &digest, .{});
    const hex = std.fmt.bytesToHex(digest, .lower);
    return std.mem.concat(alloc, u8, &.{ base[0 .. base.len - 1], ",\"configured_reader_sha256\":\"", &hex, "\"}" });
}

// Only a new, complete grounded read can create this receipt. Never
// recompute a legacy manifest's retry histogram from the current heuristic.
pub fn hasCitationConflict(u: Unit) bool {
    return u.grounded_page_json != null and hasStampReceipt(u, "conflicting_label_boxes");
}

pub fn hasSheetGap(u: Unit) bool {
    return u.grounded_page_json != null and (hasStampReceipt(u, "grounded_sheet_gap") or hasCitationConflict(u));
}

pub fn sheetGap(u: Unit, images: usize, literal: []const u8, embedded: bool) bool {
    if (images < 4 or u.page_number == null or u.tables_json != null or
        (@hasField(Unit, "page_review") and u.page_review != null)) return false;
    const trigger = u.ocr_trigger_reasons orelse return false;
    if (!std.mem.eql(u8, trigger, "too_short") and
        !(std.mem.eql(u8, trigger, "garbled") and @import("pdf_corroboration.zig").suspect(u.native_text_diagnostics orelse return false))) return false;
    const stamp = @import("pdf_evidence.zig").nativeStamp(literal) orelse return false;
    if (!std.mem.endsWith(u8, std.mem.trimEnd(u8, literal, &std.ascii.whitespace), stamp)) return false;
    // A complete visual response can still omit every filename. The
    // receipt only routes a bounded alternate read and flags the gap.
    // Preserve the embedded path's stricter hidden-layer requirements.
    if (embedded and sparseHiddenStamp(u) != null) return true;
    const body = std.mem.trimEnd(u8, literal, &std.ascii.whitespace);
    const prefix = std.mem.trim(u8, body[0 .. body.len - stamp.len], &std.ascii.whitespace);
    if (prefix.len == 0) return true;
    // Multiple independently grounded images supply the evidence
    // missing on a lone scan mark. Outside a sheet require margin geometry.
    if (prefix.len <= 48 and isolatedScanMarks(prefix) and
        (!embedded or @import("pdf_corroboration.zig").eligible(u.native_text_diagnostics orelse return false))) return true;
    const counts = contactCounts(literal);
    return counts.labels != 0 and counts.labels < images;
}

pub fn hasMissingContactLabels(u: Unit) bool {
    return u.ocr_used and u.page_number != null and std.mem.indexOf(u8, u.ocr_output_quality orelse return false, "\"missing_contact_labels\":true") != null;
}

pub fn ocrQualityJsonAlloc(alloc: Allocator, quality: TextQuality) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, quality, .{});
}

fn ocrTriggerReasonsAlloc(alloc: Allocator, quality: TextQuality, forced: bool) ![]u8 {
    var out = std.ArrayList(u8).empty;
    defer out.deinit(alloc);
    if (forced) try out.appendSlice(alloc, "always");
    if (quality.too_short) {
        if (out.items.len > 0) try out.append(alloc, ',');
        try out.appendSlice(alloc, "too_short");
    }
    if (quality.garbled) {
        if (out.items.len > 0) try out.append(alloc, ',');
        try out.appendSlice(alloc, "garbled");
    }
    if (quality.font_corrupted) {
        if (out.items.len > 0) try out.append(alloc, ',');
        try out.appendSlice(alloc, "font_corruption");
    }
    if (quality.replacement_corrupted) {
        if (out.items.len > 0) try out.append(alloc, ',');
        try out.appendSlice(alloc, "replacement_chars");
    }
    return try out.toOwnedSlice(alloc);
}

const PendingOcrMetadata = struct {
    trigger_reasons: ?[]u8 = null,
    embedded_quality: ?[]u8 = null,

    fn initAlloc(alloc: Allocator, quality: TextQuality, forced: bool, corroborate: bool) !PendingOcrMetadata {
        var metadata = PendingOcrMetadata{};
        errdefer metadata.deinit(alloc);
        metadata.trigger_reasons = if (corroborate) try alloc.dupe(u8, @import("pdf_corroboration.zig").trigger) else try ocrTriggerReasonsAlloc(alloc, quality, forced);
        metadata.embedded_quality = try ocrQualityJsonAlloc(alloc, quality);
        return metadata;
    }

    pub fn deinit(self: *PendingOcrMetadata, alloc: Allocator) void {
        if (self.trigger_reasons) |value| alloc.free(value);
        if (self.embedded_quality) |value| alloc.free(value);
        self.* = .{};
    }
};

const RoutePreset = enum {
    mixed_files,
    explicit_only,

    fn parse(value: []const u8) ?RoutePreset {
        if (std.mem.eql(u8, value, "mixed_files") or std.mem.eql(u8, value, "default")) return .mixed_files;
        if (std.mem.eql(u8, value, "explicit_only") or std.mem.eql(u8, value, "none")) return .explicit_only;
        return null;
    }
};

const ExtractorType = enum {
    pdf,
    html,
    text,
    email,
    docx,
    pptx,
    xlsx,
    csv,
    archive,
    ocr,
    audio,
    unsupported,

    fn parse(value: []const u8) ?ExtractorType {
        if (std.mem.eql(u8, value, "pdf")) return .pdf;
        if (std.mem.eql(u8, value, "html")) return .html;
        if (std.mem.eql(u8, value, "text")) return .text;
        if (std.mem.eql(u8, value, "email")) return .email;
        if (std.mem.eql(u8, value, "docx")) return .docx;
        if (std.mem.eql(u8, value, "pptx")) return .pptx;
        if (std.mem.eql(u8, value, "csv")) return .csv;
        if (std.mem.eql(u8, value, "xlsx")) return .xlsx;
        if (std.mem.eql(u8, value, "archive")) return .archive;
        if (std.mem.eql(u8, value, "ocr") or std.mem.eql(u8, value, "image")) return .ocr;
        if (std.mem.eql(u8, value, "audio") or std.mem.eql(u8, value, "transcript")) return .audio;
        if (std.mem.eql(u8, value, "unsupported")) return .unsupported;
        return null;
    }
};

const RouteMatch = struct {
    content_type: []const u8 = "",
    content_type_prefix: []const u8 = "",
    extensions: []const []const u8 = &.{},
    magic_prefixes: []const []const u8 = &.{},

    pub fn deinit(self: *const RouteMatch, alloc: Allocator) void {
        if (self.content_type.len > 0) alloc.free(@constCast(self.content_type));
        if (self.content_type_prefix.len > 0) alloc.free(@constCast(self.content_type_prefix));
        for (self.extensions) |extension| alloc.free(@constCast(extension));
        if (self.extensions.len > 0) alloc.free(@constCast(self.extensions));
        for (self.magic_prefixes) |prefix| alloc.free(@constCast(prefix));
        if (self.magic_prefixes.len > 0) alloc.free(@constCast(self.magic_prefixes));
    }
};

const Route = struct {
    match: RouteMatch = .{},
    extractor_type: ExtractorType,
    unit: []const u8 = "",

    pub fn deinit(self: *const Route, alloc: Allocator) void {
        self.match.deinit(alloc);
        if (self.unit.len > 0) alloc.free(@constCast(self.unit));
    }
};

pub fn parseConfig(alloc: Allocator, raw: []const u8) !Config {
    if (raw.len == 0) return .{};
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidDocumentExtractionConfig;

    const object = parsed.value.object;
    var config = Config{};
    errdefer config.deinit(alloc);
    config.filename = try dupeStringField(alloc, object, "filename");
    config.content_type = try dupeStringField(alloc, object, "content_type");
    config.etag = try dupeStringField(alloc, object, "etag");
    config.checksum = try dupeStringField(alloc, object, "checksum");
    if (object.get("checksum_algorithm")) |value| {
        if (value != .string) return error.InvalidDocumentExtractionConfig;
        config.checksum_algorithm = std.meta.stringToEnum(ChecksumAlgorithm, value.string) orelse
            return error.InvalidDocumentExtractionConfig;
    }
    config.version = try dupeStringField(alloc, object, "version");
    config.last_modified = try dupeStringField(alloc, object, "last_modified");
    config.credentials = try dupeStringField(alloc, object, "credentials");
    config.filename_field = try dupeSourceStringField(alloc, object, "filename_field");
    config.content_type_field = try dupeSourceStringField(alloc, object, "content_type_field");
    config.etag_field = try dupeSourceStringField(alloc, object, "etag_field");
    config.checksum_field = try dupeSourceStringField(alloc, object, "checksum_field");
    config.version_field = try dupeSourceStringField(alloc, object, "version_field");
    config.last_modified_field = try dupeSourceStringField(alloc, object, "last_modified_field");
    config.html_strip_tags = (try boolField(object, "html_strip_tags")) orelse true;
    // Removed fields fail loudly rather than being silently ignored.
    inline for (.{ "ocr_fallback", "transcribe_audio", "captioning" }) |removed| {
        if (object.get(removed) != null) return error.InvalidDocumentExtractionConfig;
    }
    try parseNativeTextOptions(object, &config);
    try parseOcrOptions(alloc, object, &config);
    if (config.ocr_enabled) switch (config.ocr_executor) {
        .reader => try validateReaderConfigJson(alloc, config.ocr_config_json, effectiveOcrPrompt(config)),
        .generator => try validateGeneratorConfigJson(alloc, config.ocr_config_json, config.ocr_mode == .visual_descriptions),
    };
    if (config.ocr_mode == .visual_descriptions) {
        const ocr = object.get("ocr").?.object;
        const model = config.ocr_model;
        if (model.len > 512 or config.ocr_max_rendered_pixels > 40_000_000) return error.InvalidDocumentExtractionConfig;
        const visual = @import("visual_descriptions.zig");
        const producer = (ocr.get("reader") orelse ocr.get("generator").?).object;
        const provider = producer.get("provider").?.string;
        if (ocr.contains("prompt") or producer.contains("prompt") or ocr.contains("quality") or config.ocr_recovery_model.len != 0 or
            object.contains("transcription") or std.mem.eql(u8, provider, "apple")) return error.InvalidDocumentExtractionConfig;
        if (std.mem.eql(u8, provider, "antfly")) {
            if (ocr.contains("caption_revision") or !@import("asset_producer.zig").validAntflyModel(model)) return error.InvalidDocumentExtractionConfig;
        } else {
            // Keep provider-native names on the wire. The declared pin is
            // operator metadata, never a claim of installation verification.
            for (model) |c| if (c <= ' ' or c == 0x7f or c == '@') return error.InvalidDocumentExtractionConfig;
            const identity = if (ocr.get("caption_revision")) |rev| blk: {
                if (rev != .string or (rev.string.len != 40 and rev.string.len != 64)) return error.InvalidDocumentExtractionConfig;
                for (rev.string) |c| if (!std.ascii.isHex(c)) return error.InvalidDocumentExtractionConfig;
                break :blk try std.fmt.allocPrint(alloc, "{s}/{s}@{s}", .{ provider, model, rev.string });
            } else try std.fmt.allocPrint(alloc, "{s}/{s}", .{ provider, model });
            if (identity.len > 512) {
                alloc.free(identity);
                return error.InvalidDocumentExtractionConfig;
            }
            alloc.free(model);
            config.ocr_model = identity;
        }
        if (config.ocr_executor == .generator) {
            for ([_][]const u8{ "generator", "output_schema", "instructions", "output", "batch", "tools", "tool_choice", "tool_name", "tool_output", "response_format", "chain", "fallback", "messages", "system_prompt" }) |key| if (producer.contains(key)) return error.InvalidDocumentExtractionConfig;
        }
        config.native_text.captions = try CaptionSelection.parse(alloc, ocr);
        const format = ocr.get("caption_format") orelse std.json.Value{ .string = if (config.ocr_executor == .reader) "grounding" else "regions" };
        if (format != .string) return error.InvalidDocumentExtractionConfig;
        const instruction: []const u8 = if (std.mem.eql(u8, format.string, "page")) visual.page_prompt else if (std.mem.eql(u8, format.string, "regions")) visual.prompt else if (config.ocr_executor == .reader and std.mem.eql(u8, format.string, "grounding")) "grounding" else return error.InvalidDocumentExtractionConfig;
        if (config.native_text.captions.regions.len > 0 and std.mem.eql(u8, format.string, "page")) return error.InvalidDocumentExtractionConfig;
        // Borrow only after external provider qualification has finalized
        // the owned model string. Keep the selector separate from any
        // installation the reader reports for this particular image.
        config.ocr_quality.configured_reader = config.ocr_model;
        config.ocr_quality.caption_regions = config.native_text.captions.regions;
        config.ocr_prompt = try alloc.dupe(u8, instruction);
    }
    try parseTranscriptionOptions(alloc, object, &config);
    config.route_preset = try parseRoutePreset(object);
    config.routes = try parseRoutesAlloc(alloc, object);
    if (config.ocr_mode == .visual_descriptions and
        (config.route_preset != .explicit_only or config.routes.len != 1 or config.routes[0].extractor_type != .pdf)) return error.InvalidDocumentExtractionConfig;
    // An explicit OCR or audio route asks for a producer, so it needs one
    // configured. Presets only detect content: units they route to OCR or
    // transcription without a producer are marked *_not_configured instead.
    for (config.routes) |route| switch (route.extractor_type) {
        .ocr => if (!config.ocr_enabled) return error.DocumentExtractionModelRequired,
        .audio => if (!config.transcription_enabled) return error.DocumentExtractionModelRequired,
        else => {},
    };
    return config;
}

/// The provider config of a reader, generator or transcriber. Every provider
/// except Apple's native frameworks must name a model; there is no implicit
/// default.
fn producerModelName(value: std.json.Value) ![]const u8 {
    if (value != .object) return error.InvalidDocumentExtractionConfig;
    const provider = value.object.get("provider") orelse return error.InvalidDocumentExtractionConfig;
    if (provider != .string or provider.string.len == 0) return error.InvalidDocumentExtractionConfig;
    const model = value.object.get("model");
    if (model) |m| if (m != .string) return error.InvalidDocumentExtractionConfig;
    const model_name = if (model) |m| m.string else "";
    if (model_name.len == 0 and !std.mem.eql(u8, provider.string, "apple")) return error.DocumentExtractionModelRequired;
    return model_name;
}

fn producerConfigJsonAlloc(alloc: Allocator, value: std.json.Value, model_out: ?*[]const u8) ![]const u8 {
    const model_name = try producerModelName(value);
    const raw = try std.json.Stringify.valueAlloc(alloc, value, .{});
    errdefer alloc.free(raw);
    if (model_out) |out| if (model_name.len > 0) {
        out.* = try alloc.dupe(u8, model_name);
    };
    return raw;
}

/// Readers own their OCR task: local readers run their native OCR prompt and
/// hosted readers send their own read instruction when the prompt is empty.
/// Generators are general chat models and receive the transcription
/// instruction.
fn ocrPromptPolicy(executor: OcrExecutor) OcrPromptPolicy {
    return switch (executor) {
        .reader => .plain,
        .generator => .generic,
    };
}

/// Recovery uses the same deployment, credentials, prompt and effective token
/// budget as the primary reader. Allocate the alternate config only on truncation.
pub fn recoveryReaderConfigAlloc(alloc: Allocator, config: Config) !?[]u8 {
    return recoveryInvocationConfigAlloc(alloc, config, false);
}

// A speculative detail is review evidence, not a second full transcription.
// Keep the immutable producer recipe and smaller explicit limits intact.
pub fn recoveryInvocationConfigAlloc(alloc: Allocator, config: Config, detail: bool) !?[]u8 {
    return alternateReaderAlloc(alloc, config, detail, false);
}

pub fn alternateReaderAlloc(alloc: Allocator, config: Config, detail: bool, plain: bool) !?[]u8 {
    if (config.ocr_recovery_generator_json.len != 0) return try alloc.dupe(u8, config.ocr_recovery_generator_json);
    if (config.ocr_recovery_model.len == 0) return null;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, effectiveOcrConfigJson(config), .{});
    defer parsed.deinit();
    const model = parsed.value.object.getPtr("model") orelse return error.DocumentExtractionModelRequired;
    model.* = .{ .string = config.ocr_recovery_model };
    if (plain) _ = parsed.value.object.orderedRemove("prompt");
    if (detail) {
        if (parsed.value.object.getPtr("max_tokens")) |limit| {
            if (limit.* != .integer or limit.integer <= 0) return error.InvalidDocumentExtractionConfig;
            limit.integer = @min(limit.integer, 1024);
        } else try parsed.value.object.put(parsed.arena.allocator(), "max_tokens", .{ .integer = 1024 });
    }
    return try std.json.Stringify.valueAlloc(alloc, parsed.value, .{});
}

fn parseTranscriptionOptions(alloc: Allocator, object: std.json.ObjectMap, config: *Config) !void {
    const value = object.get("transcription") orelse return;
    if (value != .object) return error.InvalidDocumentExtractionConfig;
    try rejectUnknownFields(value.object, &.{"transcriber"});
    const transcriber = value.object.get("transcriber") orelse return error.DocumentExtractionModelRequired;
    config.transcription_config_json = try producerConfigJsonAlloc(alloc, transcriber, null);
    config.transcription_enabled = true;
}

fn parseNativeTextOptions(object: std.json.ObjectMap, config: *Config) !void {
    const value = object.get("native_text") orelse return;
    if (value != .object) return error.InvalidDocumentExtractionConfig;
    const native_text = value.object;
    try rejectUnknownFields(native_text, &.{ "policy", "quality" });
    if (native_text.get("policy")) |policy| {
        if (policy != .string) return error.InvalidDocumentExtractionConfig;
        config.native_text.policy = std.meta.stringToEnum(NativeTextPolicy, policy.string) orelse
            return error.InvalidDocumentExtractionConfig;
    }
    if (native_text.get("quality")) |quality| {
        if (quality != .object) return error.InvalidDocumentExtractionConfig;
        try parseQualityOptions(quality.object, &config.native_text.quality);
    }
}

fn literalProducerName(alloc: Allocator, value: std.json.Value) ![]const u8 {
    if (value != .string) return error.InvalidDocumentExtractionConfig;
    const name = value.string;
    if (name.len == 0 or name.len > 128 or !std.ascii.isAlphanumeric(name[0])) return error.InvalidDocumentExtractionConfig;
    for (name) |ch| if (!(std.ascii.isAlphanumeric(ch) or ch == '-' or ch == '_')) return error.InvalidDocumentExtractionConfig;
    return alloc.dupe(u8, name);
}

fn parseOcrOptions(alloc: Allocator, object: std.json.ObjectMap, config: *Config) !void {
    const value = object.get("ocr") orelse return;
    if (value != .object) return error.InvalidDocumentExtractionConfig;
    const ocr = value.object;
    try rejectUnknownFields(ocr, &.{ "detector", "content_aware", "preserve_from", "compare_with", "recovery_render", "caption_selection", "caption_pages", "caption_regions", "caption_format", "caption_revision", "reader", "generator", "mode", "render", "prompt", "quality", "recovery_model", "recovery_generator" });
    config.content_aware = (try boolField(ocr, "content_aware")) orelse false;
    const reader = ocr.get("reader");
    const generator = ocr.get("generator");
    if (reader != null and generator != null) return error.InvalidDocumentExtractionConfig;
    var producer = reader orelse generator orelse return error.DocumentExtractionModelRequired;
    config.ocr_executor = if (reader != null) .reader else .generator;
    // Preserve the existing document envelope and its admission rules.
    // For a nested generator the provider owns parsing of its options.
    const nested = config.ocr_executor.nested(&producer);
    config.ocr_config_json = try producerConfigJsonAlloc(alloc, producer, if (nested == null) &config.ocr_model else null);
    if (nested) |adapter| config.ocr_model = try alloc.dupe(u8, try producerModelName(adapter.*));
    config.antfly_ocr_reader = reader != null and std.mem.eql(u8, producer.object.get("provider").?.string, "antfly") and
        @import("asset_producer.zig").validAntflyModel(config.ocr_model);
    config.pinned_ocr_reader = config.antfly_ocr_reader and @import("asset_producer.zig").immutableAntflyModel(config.ocr_model);
    if (ocr.get("recovery_generator")) |candidate| {
        if (!config.usesAntflyReader() or ocr.contains("recovery_model") or candidate != .object) return error.InvalidDocumentExtractionConfig;
        // A recovery crop requires ordinary vision transcription. Structured
        // generation and tool dispatch consume a different output contract.
        try rejectUnknownFields(candidate.object, &.{ "provider", "model", "api_url", "temperature", "max_tokens", "top_p", "top_k", "timeout" });
        const provider = candidate.object.get("provider") orelse return error.InvalidDocumentExtractionConfig;
        const model = candidate.object.get("model") orelse return error.InvalidDocumentExtractionConfig;
        if (provider != .string or !std.mem.eql(u8, provider.string, "antfly") or model != .string or
            !@import("asset_producer.zig").validAntflyModel(model.string)) return error.InvalidDocumentExtractionConfig;
        config.ocr_recovery_generator_json = try producerConfigJsonAlloc(alloc, candidate, &config.ocr_recovery_model);
    }
    if (ocr.get("recovery_model")) |model| {
        if (!config.usesAntflyReader() or model != .string or
            !@import("asset_producer.zig").validAntflyModel(model.string))
            return error.InvalidDocumentExtractionConfig;
        config.ocr_recovery_model = try alloc.dupe(u8, model.string);
    }
    config.ocr_enabled = true;
    config.ocr_prompt_policy = ocrPromptPolicy(config.ocr_executor);
    if (ocr.get("render")) |render_value| {
        if (render_value != .object) return error.InvalidDocumentExtractionConfig;
        try parseOcrRenderOptions(render_value.object, config);
    }
    if (ocr.get("mode")) |mode| {
        if (mode != .string) return error.InvalidDocumentExtractionConfig;
        config.ocr_mode = if (std.mem.eql(u8, mode.string, "auto"))
            .auto
        else if (std.mem.eql(u8, mode.string, "visual_descriptions"))
            .visual_descriptions
        else if (std.mem.eql(u8, mode.string, "always"))
            .always
        else
            return error.InvalidDocumentExtractionConfig;
    }
    if (ocr.get("detector")) |detector| {
        if (reader == null or detector != .object or (ocr.contains("content_aware") and !config.content_aware)) return error.InvalidDocumentExtractionConfig;
        config.detector_json = try producerConfigJsonAlloc(alloc, detector, &config.detector_model);
        try validateReaderConfigJson(alloc, config.detector_json, "");
        const provider = detector.object.get("provider") orelse return error.InvalidDocumentExtractionConfig;
        if (provider != .string or !std.mem.eql(u8, provider.string, "antfly") or detector.object.contains("prompt") or detector.object.contains("max_tokens")) return error.InvalidDocumentExtractionConfig;
        config.content_aware = true;
    }
    if (config.content_aware and config.ocr_mode != .auto) return error.InvalidDocumentExtractionConfig;
    if (config.ocr_mode != .visual_descriptions and (ocr.contains("caption_selection") or ocr.contains("caption_pages") or ocr.contains("caption_regions") or ocr.contains("caption_format") or ocr.contains("caption_revision"))) return error.InvalidDocumentExtractionConfig;
    if (ocr.get("prompt")) |prompt| {
        if (prompt != .string) return error.InvalidDocumentExtractionConfig;
        config.ocr_prompt = try alloc.dupe(u8, prompt.string);
    }
    // Visual captions have their own configured identity and can replace the
    // owned model string during parsing. Never borrow it for literal OCR.
    if (config.ocr_mode != .visual_descriptions) config.ocr_quality.configured_reader = config.ocr_model;
    if (config.content_aware and reader != null and std.mem.eql(u8, config.ocr_prompt, "grounding")) config.ocr_quality.grounded_reader = config.ocr_model;
    config.native_text.corroborate_scans = config.ocr_quality.grounded_reader.len != 0 and
        std.mem.eql(u8, producer.object.get("provider").?.string, "antfly") and
        @import("pdf_corroboration.zig").readerPin(config.ocr_model) != null;
    if (ocr.contains("preserve_from") or ocr.contains("compare_with")) {
        if (!config.usesAntflyReader() or config.ocr_quality.grounded_reader.len == 0) return error.InvalidDocumentExtractionConfig;
        if (ocr.get("preserve_from")) |reference| config.preserve_from = try literalProducerName(alloc, reference);
        if (ocr.get("compare_with")) |references| {
            if (references != .array or references.array.items.len == 0 or references.array.items.len > Config.max_comparisons) return error.InvalidDocumentExtractionConfig;
            const owned = try alloc.alloc([]const u8, references.array.items.len);
            var initialized: usize = 0;
            errdefer {
                for (owned[0..initialized]) |name| alloc.free(name);
                alloc.free(owned);
            }
            for (references.array.items) |item| {
                const name = try literalProducerName(alloc, item);
                owned[initialized] = name;
                initialized += 1;
                if (std.mem.eql(u8, config.preserve_from, name)) return error.InvalidDocumentExtractionConfig;
                for (owned[0 .. initialized - 1]) |other| if (std.mem.eql(u8, other, name)) return error.InvalidDocumentExtractionConfig;
            }
            config.compare_with = owned;
        }
    }
    if (ocr.get("recovery_render")) |value_render| {
        if (value_render != .object or !config.content_aware or config.ocr_recovery_model.len == 0 or config.ocr_quality.grounded_reader.len == 0) return error.InvalidDocumentExtractionConfig;
        var detail = config.*;
        try parseOcrRenderOptions(value_render.object, &detail);
        if (detail.ocr_max_rendered_pixels > 40_000_000 or detail.ocr_max_rendered_dimension > 8192) return error.InvalidDocumentExtractionConfig;
        config.recovery_render = .{ .dpi = detail.ocr_render_dpi, .pixels = detail.ocr_max_rendered_pixels, .dimension = detail.ocr_max_rendered_dimension, .sampling = detail.ocr_render_sampling, .resolution = detail.ocr_render_resolution };
    }
    if (ocr.get("quality")) |quality| {
        if (quality != .object) return error.InvalidDocumentExtractionConfig;
        try parseQualityOptions(quality.object, &config.ocr_quality);
    }
}

fn parseQualityOptions(quality: std.json.ObjectMap, config: *TextQualityConfig) !void {
    try rejectUnknownFields(quality, &.{ "min_chars", "garbled_min_words", "garbled_sample_words", "max_single_char_word_ratio", "min_line_chars", "max_corrupted_line_ratio", "max_font_corruption", "max_replacement_ratio" });
    if (try intField(quality, "min_chars")) |v| {
        if (v < 0) return error.InvalidDocumentExtractionConfig;
        config.min_chars = @intCast(v);
    }
    if (try intField(quality, "garbled_min_words")) |v| {
        if (v < 0) return error.InvalidDocumentExtractionConfig;
        config.garbled_min_words = @intCast(v);
    }
    if (try intField(quality, "garbled_sample_words")) |v| {
        if (v < 1) return error.InvalidDocumentExtractionConfig;
        config.garbled_sample_words = @intCast(v);
    }
    if (try floatField(quality, "max_single_char_word_ratio")) |v| config.max_single_char_word_ratio = try ratio(v);
    if (try intField(quality, "min_line_chars")) |v| {
        if (v < 1) return error.InvalidDocumentExtractionConfig;
        config.min_line_chars = @intCast(v);
    }
    if (try floatField(quality, "max_corrupted_line_ratio")) |v| config.max_corrupted_line_ratio = try ratio(v);
    if (try floatField(quality, "max_font_corruption")) |v| config.max_font_corruption = try ratio(v);
    if (try floatField(quality, "max_replacement_ratio")) |v| config.max_replacement_ratio = try ratio(v);
}

fn parseOcrRenderOptions(render: std.json.ObjectMap, config: *Config) !void {
    try rejectUnknownFields(render, &.{ "dpi", "resolution", "sampling", "max_pixels", "max_dimension" });
    if (render.get("sampling")) |sampling| {
        if (sampling != .string) return error.InvalidDocumentExtractionConfig;
        config.ocr_render_sampling = std.meta.stringToEnum(pdf.ImageSamplingPolicy, sampling.string) orelse return error.InvalidDocumentExtractionConfig;
    }
    if (render.get("resolution")) |resolution| {
        if (resolution != .string) return error.InvalidDocumentExtractionConfig;
        config.ocr_render_resolution = std.meta.stringToEnum(pdf.RenderResolutionPolicy, resolution.string) orelse return error.InvalidDocumentExtractionConfig;
    }
    if (try intField(render, "dpi")) |dpi| {
        if (dpi < 72 or dpi > 600) return error.InvalidDocumentExtractionConfig;
        config.ocr_render_dpi = @intCast(dpi);
    }
    if (try intField(render, "max_pixels")) |pixels| {
        if (pixels < 1 or pixels > 100_000_000) return error.InvalidDocumentExtractionConfig;
        config.ocr_max_rendered_pixels = @intCast(pixels);
    }
    if (try intField(render, "max_dimension")) |dimension| {
        if (dimension < 512 or dimension > 16_384) return error.InvalidDocumentExtractionConfig;
        config.ocr_max_rendered_dimension = @intCast(dimension);
    }
}

fn rejectUnknownFields(object: std.json.ObjectMap, allowed: []const []const u8) !void {
    var it = object.iterator();
    while (it.next()) |entry| {
        for (allowed) |field| {
            if (std.mem.eql(u8, entry.key_ptr.*, field)) break;
        } else return error.InvalidDocumentExtractionConfig;
    }
}

fn intField(object: std.json.ObjectMap, field: []const u8) !?i64 {
    const value = object.get(field) orelse return null;
    if (value != .integer) return error.InvalidDocumentExtractionConfig;
    return value.integer;
}

fn floatField(object: std.json.ObjectMap, field: []const u8) !?f64 {
    const value = object.get(field) orelse return null;
    return switch (value) {
        .float => |v| v,
        .integer => |v| @floatFromInt(v),
        else => error.InvalidDocumentExtractionConfig,
    };
}

fn ratio(value: f64) !f64 {
    if (!std.math.isFinite(value) or value < 0 or value > 1) return error.InvalidDocumentExtractionConfig;
    return value;
}

fn parseRoutePreset(object: std.json.ObjectMap) !RoutePreset {
    const value = object.get("route_preset") orelse object.get("routes_preset") orelse return .mixed_files;
    if (value != .string) return error.InvalidDocumentExtractionConfig;
    return RoutePreset.parse(value.string) orelse error.InvalidDocumentExtractionConfig;
}

fn dupeStringField(alloc: Allocator, object: std.json.ObjectMap, field: []const u8) ![]const u8 {
    const value = object.get(field) orelse return "";
    if (value != .string) return error.InvalidDocumentExtractionConfig;
    return try alloc.dupe(u8, value.string);
}

fn dupeSourceStringField(alloc: Allocator, object: std.json.ObjectMap, field: []const u8) ![]const u8 {
    if (object.get("source")) |source| {
        if (source != .object) return error.InvalidDocumentExtractionConfig;
        if (source.object.get(field)) |value| {
            if (value != .string) return error.InvalidDocumentExtractionConfig;
            return try alloc.dupe(u8, value.string);
        }
    }
    return try dupeStringField(alloc, object, field);
}

fn boolField(object: std.json.ObjectMap, field: []const u8) !?bool {
    const value = object.get(field) orelse return null;
    return switch (value) {
        .bool => |v| v,
        else => error.InvalidDocumentExtractionConfig,
    };
}

fn validateReaderConfigJson(alloc: Allocator, raw: []const u8, prompt: []const u8) !void {
    var parsed = record_reader.parseFromSlice(reader_config.Config, alloc, raw, .{
        .allocate = .alloc_always,
        // Provider-owned options remain forward-compatible; the fields known
        // to the active reader contract, especially its provider enum and
        // scalar types, must still be valid at table admission.
        .ignore_unknown_fields = true,
    }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidDocumentExtractionConfig,
    };
    defer parsed.deinit();
    parsed.value.validate() catch return error.InvalidDocumentExtractionConfig;
    if (parsed.value.provider == .apple)
        reader_config.validateAppleRequest(prompt, null) catch return error.InvalidDocumentExtractionConfig;
}

test "document extraction Apple OCR defaults to a plain prompt" {
    const alloc = std.testing.allocator;
    var config = try parseConfig(alloc,
        \\{"ocr":{"reader":{"provider":"apple"}}}
    );
    defer config.deinit(alloc);
    try std.testing.expectEqual(OcrPromptPolicy.plain, config.ocr_prompt_policy);
    try std.testing.expectEqualStrings("", effectiveOcrPrompt(config));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc,
        \\{"ocr":{"prompt":"Describe the page","reader":{"provider":"apple"}}}
    ));
}

fn validateGeneratorConfigJson(alloc: Allocator, raw: []const u8, visual: bool) !void {
    var parsed = std.json.parseFromSlice(std.json.Value, alloc, raw, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidDocumentExtractionConfig,
    };
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidDocumentExtractionConfig;
    const object = parsed.value.object;
    const provider = object.get("provider") orelse return error.InvalidDocumentExtractionConfig;
    const model = object.get("model") orelse return error.InvalidDocumentExtractionConfig;
    if (provider != .string or model != .string or model.string.len == 0)
        return error.InvalidDocumentExtractionConfig;
    const known_provider = std.mem.eql(u8, provider.string, "antfly") or
        std.mem.eql(u8, provider.string, "openai") or
        std.mem.eql(u8, provider.string, "ollama") or
        std.mem.eql(u8, provider.string, "vertex") or
        std.mem.eql(u8, provider.string, "gemini");
    // These adapters also take image parts and report a finish reason.
    // Preserve the existing transcription contract for non-caption recipes.
    const vision_adapter = visual and (std.mem.eql(u8, provider.string, "anthropic") or
        std.mem.eql(u8, provider.string, "bedrock") or
        std.mem.eql(u8, provider.string, "openrouter") or
        std.mem.eql(u8, provider.string, "cloudflare"));
    if (!known_provider and !vision_adapter) return error.InvalidDocumentExtractionConfig;
    if (object.get("max_tokens")) |value| {
        if (value != .integer or value.integer <= 0) return error.InvalidDocumentExtractionConfig;
    }
    inline for (&.{ "temperature", "top_p", "frequency_penalty", "presence_penalty" }) |field| {
        if (object.get(field)) |value| switch (value) {
            .integer, .float => {},
            else => return error.InvalidDocumentExtractionConfig,
        };
    }
    if (object.get("top_k")) |value| {
        if (value != .integer or value.integer < 0) return error.InvalidDocumentExtractionConfig;
    }
}

fn parseRoutesAlloc(alloc: Allocator, object: std.json.ObjectMap) ![]Route {
    const value = object.get("routes") orelse return &.{};
    if (value != .array) return error.InvalidDocumentExtractionConfig;
    if (value.array.items.len == 0) return &.{};

    var routes = try alloc.alloc(Route, value.array.items.len);
    var initialized: usize = 0;
    errdefer {
        for (routes[0..initialized]) |*route| route.deinit(alloc);
        alloc.free(routes);
    }

    for (value.array.items) |item| {
        if (item != .object) return error.InvalidDocumentExtractionConfig;
        const route_object = item.object;
        const extractor_value = route_object.get("extractor") orelse return error.InvalidDocumentExtractionConfig;
        if (extractor_value != .object) return error.InvalidDocumentExtractionConfig;
        const extractor_object = extractor_value.object;
        const type_value = extractor_object.get("type") orelse return error.InvalidDocumentExtractionConfig;
        if (type_value != .string) return error.InvalidDocumentExtractionConfig;
        const extractor_type = ExtractorType.parse(type_value.string) orelse return error.InvalidDocumentExtractionConfig;

        routes[initialized] = blk: {
            var route = Route{ .extractor_type = extractor_type };
            errdefer route.deinit(alloc);
            route.match = if (route_object.get("match")) |match_value| route_match: {
                if (match_value != .object) return error.InvalidDocumentExtractionConfig;
                break :route_match try parseRouteMatchAlloc(alloc, match_value.object);
            } else RouteMatch{};
            route.unit = try dupeStringField(alloc, extractor_object, "unit");
            break :blk route;
        };
        initialized += 1;
    }

    return routes;
}

fn parseRouteMatchAlloc(alloc: Allocator, object: std.json.ObjectMap) !RouteMatch {
    return .{
        .content_type = try dupeStringField(alloc, object, "content_type"),
        .content_type_prefix = try dupeStringField(alloc, object, "content_type_prefix"),
        .extensions = try dupeStringArrayOrStringField(alloc, object, "extension"),
        .magic_prefixes = try dupeStringArrayOrStringField(alloc, object, "magic_prefix"),
    };
}

fn dupeStringArrayOrStringField(alloc: Allocator, object: std.json.ObjectMap, field: []const u8) ![]const []const u8 {
    const value = object.get(field) orelse return &.{};
    switch (value) {
        .string => |string| {
            const out = try alloc.alloc([]const u8, 1);
            errdefer alloc.free(out);
            out[0] = try alloc.dupe(u8, string);
            return out;
        },
        .array => |array| {
            if (array.items.len == 0) return &.{};
            var out = try alloc.alloc([]const u8, array.items.len);
            var initialized: usize = 0;
            errdefer {
                for (out[0..initialized]) |item| alloc.free(@constCast(item));
                alloc.free(out);
            }
            for (array.items) |item| {
                if (item != .string) return error.InvalidDocumentExtractionConfig;
                out[initialized] = try alloc.dupe(u8, item.string);
                initialized += 1;
            }
            return out;
        },
        else => return error.InvalidDocumentExtractionConfig,
    }
}

pub fn applySourceMetadataFromJson(alloc: Allocator, config: *Config, doc_value: []const u8) !void {
    if (config.filename_field.len == 0 and
        config.content_type_field.len == 0 and
        config.etag_field.len == 0 and
        config.checksum_field.len == 0 and
        config.version_field.len == 0 and
        config.last_modified_field.len == 0) return;

    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, doc_value, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return;

    if (config.filename_field.len > 0) {
        if (try dupeOptionalStringField(alloc, parsed.value.object, config.filename_field)) |value| {
            if (config.filename.len > 0) alloc.free(@constCast(config.filename));
            config.filename = value;
        }
    }
    if (config.content_type_field.len > 0) {
        if (try dupeOptionalStringField(alloc, parsed.value.object, config.content_type_field)) |value| {
            if (config.content_type.len > 0) alloc.free(@constCast(config.content_type));
            config.content_type = value;
        }
    }
    if (config.etag_field.len > 0) {
        if (try dupeOptionalStringField(alloc, parsed.value.object, config.etag_field)) |value| {
            if (config.etag.len > 0) alloc.free(@constCast(config.etag));
            config.etag = value;
        }
    }
    if (config.checksum_field.len > 0) {
        if (try dupeOptionalStringField(alloc, parsed.value.object, config.checksum_field)) |value| {
            if (config.checksum.len > 0) alloc.free(@constCast(config.checksum));
            config.checksum = value;
        }
    }
    if (config.version_field.len > 0) {
        if (try dupeOptionalStringField(alloc, parsed.value.object, config.version_field)) |value| {
            if (config.version.len > 0) alloc.free(@constCast(config.version));
            config.version = value;
        }
    }
    if (config.last_modified_field.len > 0) {
        if (try dupeOptionalStringField(alloc, parsed.value.object, config.last_modified_field)) |value| {
            if (config.last_modified.len > 0) alloc.free(@constCast(config.last_modified));
            config.last_modified = value;
        }
    }
}

/// Resolves `field` against `object`, walking a dot-separated path through
/// nested objects when it contains one (e.g. `metadata.sha256`). A field
/// name with no dot is a single top-level lookup, exactly as before this
/// existed, so every existing `*_field` config is unaffected. This exists
/// because `checksum_field` is the only generic way to name where a row's
/// digest lives, and source rows keep every acquisition-derived value
/// (including the verified SHA-256) nested under `metadata`, not at the top
/// level; a path lets `checksum_field` reach it without Antfly knowing
/// anything about the source record's shape, and without inventing a second,
/// top-level copy of the same digest for Antfly's convenience alone.
fn dupeOptionalStringField(alloc: Allocator, object: std.json.ObjectMap, field: []const u8) !?[]const u8 {
    // Existing configs may name a literal top-level key containing dots.
    // Its presence wins, including non-string values; traversal is a fallback.
    if (object.get(field)) |value| {
        if (value != .string) return null;
        return try alloc.dupe(u8, value.string);
    }
    if (std.mem.indexOfScalar(u8, field, '.') == null) return null;
    var current: std.json.Value = .{ .object = object };
    var parts = std.mem.splitScalar(u8, field, '.');
    while (parts.next()) |part| {
        if (part.len == 0 or current != .object) return null;
        current = current.object.get(part) orelse return null;
    }
    if (current != .string) return null;
    return try alloc.dupe(u8, current.string);
}

pub const native_text_extraction_identity = "native-text-v8";

/// True for exactly 64 ASCII hex digits (either case). SHA-256 is the only
/// declared algorithm today.
pub fn isValidSha256Hex(value: []const u8) bool {
    if (value.len != 64) return false;
    for (value) |c| {
        const is_hex = (c >= '0' and c <= '9') or (c >= 'a' and c <= 'f') or (c >= 'A' and c <= 'F');
        if (!is_hex) return false;
    }
    return true;
}

/// Shared byte identity for precommit and supervised extraction. Compose the
/// already computed download digest when available; policy changes invalidate
/// both execution paths identically without a second pass over source bytes.
pub fn contentFingerprintAlloc(
    alloc: Allocator,
    source_url: []const u8,
    config_json: []const u8,
    config: Config,
    configured_content_type: []const u8,
    configured_filename: []const u8,
    downloaded_content_type: []const u8,
    data: []const u8,
) ![]u8 {
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(data, &digest, .{});
    var source_url_digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(source_url, &source_url_digest, .{});
    const identity = source_url_digest;
    return contentFingerprintFromDigestAlloc(alloc, &identity, config_json, config, configured_content_type, configured_filename, downloaded_content_type, &digest);
}

/// Source identity is SHA-256 of the fetch URL; content digest is SHA-256 of
/// the verified download. Hashing parameters identically avoids regenerating
/// precomputed artifacts when their source first enters background replay.
pub fn contentFingerprintFromDigestAlloc(
    alloc: Allocator,
    source_identity: *const [std.crypto.hash.sha2.Sha256.digest_length]u8,
    config_json: []const u8,
    config: Config,
    configured_content_type: []const u8,
    configured_filename: []const u8,
    downloaded_content_type: []const u8,
    content_digest: *const [std.crypto.hash.sha2.Sha256.digest_length]u8,
) ![]u8 {
    const native_text = config.native_text;
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    hashRenderPolicy(&hasher, config);
    hasher.update("antfly.document-extraction.fingerprint.v4\x00");
    hasher.update(source_identity);
    for ([_][]const u8{ config_json, native_text_extraction_identity, @tagName(native_text.policy), configured_content_type, configured_filename, downloaded_content_type }) |field| {
        var size: [8]u8 = undefined;
        std.mem.writeInt(u64, &size, @intCast(field.len), .little);
        hasher.update(&size);
        hasher.update(field);
    }
    for ([_]u64{
        @intCast(native_text.quality.min_chars),
        @intCast(native_text.quality.garbled_min_words),
        @intCast(native_text.quality.garbled_sample_words),
        @bitCast(native_text.quality.max_single_char_word_ratio),
        @intCast(native_text.quality.min_line_chars),
        @bitCast(native_text.quality.max_corrupted_line_ratio),
        @bitCast(native_text.quality.max_font_corruption),
        @bitCast(native_text.quality.max_replacement_ratio),
    }) |value| {
        var encoded: [8]u8 = undefined;
        std.mem.writeInt(u64, &encoded, value, .little);
        hasher.update(&encoded);
    }
    hasher.update(content_digest);
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    hasher.final(&digest);
    return try hexBytesAlloc(alloc, &digest);
}

/// Verified identity binds the digest and extraction inputs, including the URL
/// extension predicates used for routing. Hosts and signed query parameters
/// do not affect it. An unresolved response MIME requires download first.
/// Malformed declared digests fail rather than falling back to legacy identity.
///
/// Without `checksum_algorithm`, or with it declared but no digest resolved
/// for this row, this defers to `metadataFingerprintLegacyAlloc` (the
/// previous, unconditional v3 formula) byte for byte, so a row with only a
/// bare `checksum_field` behaves exactly as it did before this existed.
pub fn metadataFingerprintAlloc(
    alloc: Allocator,
    source_url: []const u8,
    config_json: []const u8,
    config: Config,
) !?[]u8 {
    return metadataFingerprintResolvedAlloc(alloc, source_url, config_json, config, false);
}

fn metadataFingerprintResolvedAlloc(alloc: Allocator, source_url: []const u8, config_json: []const u8, config: Config, mime_resolved: bool) !?[]u8 {
    if (config.checksum_algorithm) |algorithm| {
        if (config.checksum.len > 0) {
            switch (algorithm) {
                .sha256 => {
                    if (!isValidSha256Hex(config.checksum)) return error.InvalidChecksumDigest;
                },
            }
            // Without authoritative MIME, fetch first: HTTP content type can
            // change routing even when the declared byte digest is unchanged.
            if (config.content_type.len == 0 and !mime_resolved) return null;
            var hasher = std.crypto.hash.sha2.Sha256.init(.{});
            hashField(&hasher, "kind", "document_extraction_metadata_fingerprint_v5");
            hashNativeTextConfig(&hasher, config.native_text);
            hashRenderPolicy(&hasher, config);
            hashField(&hasher, "config_json", config_json);
            hashField(&hasher, "filename", config.filename);
            hashField(&hasher, "content_type", config.content_type);
            // Hash the same URL-dependent predicates used by the extractors.
            // Hosts, signed queries and equivalent suffixes do not affect reuse.
            const routing = [_]bool{
                isPdfContent(config.content_type, config.filename, source_url, ""),
                isHtmlContent(config.content_type, config.filename, source_url, ""),
                isEmailContent(config.content_type, config.filename, source_url, ""),
                isDocxContent(config.content_type, config.filename, source_url),
                isPptxContent(config.content_type, config.filename, source_url),
                isXlsxContent(config.content_type, config.filename, source_url),
                isZipArchiveContent(config.content_type, config.filename, source_url),
                isImageContent(config.content_type, config.filename, source_url, ""),
                isAudioContent(config.content_type, config.filename, source_url, ""),
                isTextContent(config.content_type, config.filename, source_url, ""),
            };
            if (isCsvContent(config.content_type, config.filename, source_url)) hashField(&hasher, "native_csv", "1");
            for (routing) |matched| hashField(&hasher, "url_route", if (matched) "1" else "0");
            for (config.routes) |route| {
                hashField(&hasher, "url_route_match", if (routeMatches(route.match, config.content_type, config.filename, source_url, "")) "1" else "0");
            }
            hashField(&hasher, "checksum_algorithm", @tagName(algorithm));
            hashField(&hasher, "checksum", config.checksum);
            var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
            hasher.final(&digest);
            return try hexBytesAlloc(alloc, &digest);
        }
    }
    return metadataFingerprintLegacyAlloc(alloc, source_url, config_json, config);
}

/// Called only after fetching and verifying the declared digest. An absent
/// response MIME is now known, rather than an unresolved routing input.
pub fn downloadedMetadataFingerprintAlloc(alloc: Allocator, source_url: []const u8, config_json: []const u8, config: Config, downloaded_content_type: []const u8) !?[]u8 {
    if (config.checksum_algorithm == null or config.checksum.len == 0) return null;
    var resolved = config;
    if (resolved.content_type.len == 0) resolved.content_type = downloaded_content_type;
    return metadataFingerprintResolvedAlloc(alloc, source_url, config_json, resolved, true);
}

/// The original, location-based v3 formula. Used only when no declared
/// digest is active. A legacy fingerprint does not prove that a digest was
/// checked against downloaded bytes, so it cannot authorize SHA-256 opt-in.
pub fn metadataFingerprintLegacyAlloc(
    alloc: Allocator,
    source_url: []const u8,
    config_json: []const u8,
    config: Config,
) !?[]u8 {
    if (config.etag.len == 0 and
        config.checksum.len == 0 and
        config.version.len == 0 and
        config.last_modified.len == 0) return null;

    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    hashField(&hasher, "kind", "document_extraction_metadata_fingerprint_v3");
    hashNativeTextConfig(&hasher, config.native_text);
    hashRenderPolicy(&hasher, config);
    hashField(&hasher, "source_url", source_url);
    hashField(&hasher, "config_json", config_json);
    hashField(&hasher, "filename", config.filename);
    hashField(&hasher, "content_type", config.content_type);
    hashField(&hasher, "etag", config.etag);
    hashField(&hasher, "checksum", config.checksum);
    hashField(&hasher, "version", config.version);
    hashField(&hasher, "last_modified", config.last_modified);
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    hasher.final(&digest);
    return try hexBytesAlloc(alloc, &digest);
}

/// Compares the declared digest against bytes actually fetched, never bytes
/// assumed from configuration. `digest` is the already-computed SHA-256 of
/// the complete downloaded content (every caller already computes this once
/// for other purposes; this never hashes a second time or buffers beyond
/// what the caller already held). Returns `error.DocumentChecksumMismatch`,
/// a clearly named failure, when they disagree, so a wrong digest can never
/// keep stale output alive: the caller must fail extraction, not fall back
/// to location-based identity, on this error. A no-op when
/// `checksum_algorithm` is unset or no digest resolved for this row.
/// Verifies a fetched SHA-256 value with a typed raw-byte boundary.
pub fn verifyChecksumDigest(config: Config, digest: *const [std.crypto.hash.sha2.Sha256.digest_length]u8) !void {
    if (config.checksum_algorithm == null or config.checksum.len == 0) return;
    var digest_hex: [64]u8 = undefined;
    hexBytesBuf(digest, &digest_hex);
    try verifyChecksumDigestHex(config, &digest_hex);
}

pub fn verifyChecksumDigestHex(config: Config, digest_hex: []const u8) !void {
    const algorithm = config.checksum_algorithm orelse return;
    if (config.checksum.len == 0) return;
    switch (algorithm) {
        .sha256 => {
            if (!isValidSha256Hex(config.checksum)) return error.InvalidChecksumDigest;
            if (!std.ascii.eqlIgnoreCase(config.checksum, digest_hex)) return error.DocumentChecksumMismatch;
        },
    }
}

/// Version of the PNG-only pixel preparation used by page embeddings.
pub fn pngRenderPolicyVersion(config: Config) u16 {
    return if (config.ocr_render_resolution == .model_input) 2 else 1;
}

pub fn renderPolicy(config: Config) pdf.RenderPolicy {
    return .{
        // Either codec can now rescue a previously failed fixed-DPI page or
        // preserve a larger model-input raster under the same wire cap.
        .version = 3,
        .sampling = config.ocr_render_sampling,
        .resolved_profile = config.ocr_render_sampling.profile(),
        .resolution = config.ocr_render_resolution,
    };
}

pub fn hashRenderPolicy(hasher: *std.crypto.hash.sha2.Sha256, config: Config) void {
    if (config.detector_json.len != 0) hashField(hasher, "text_detector_v1", if (config.original_detector_json.len != 0) config.original_detector_json else config.detector_json);
    if (config.recovery_render) |detail| {
        hashU64Field(hasher, "detail_dpi", detail.dpi);
        hashU64Field(hasher, "detail_pixels", detail.pixels);
        hashU64Field(hasher, "detail_dimension", detail.dimension);
        hashField(hasher, "detail_sampling", @tagName(detail.sampling));
        hashField(hasher, "detail_resolution", @tagName(detail.resolution));
    }
    if (config.preserve_from.len != 0) hashField(hasher, "preserve_literal_v1", config.preserve_from);
    for (config.compare_with) |name| hashField(hasher, "compare_literal_v1", name);
    if (config.content_aware) hashField(hasher, "ocr_routing", "ink-v1");
    if (!config.ocr_enabled) return;
    var version: [2]u8 = undefined;
    std.mem.writeInt(u16, &version, renderPolicy(config).version, .big);
    hashField(hasher, "ocr_render_policy_version", &version);
    hashField(hasher, "ocr_render_sampling", @tagName(config.ocr_render_sampling));
    hashField(hasher, "ocr_render_resolution", @tagName(config.ocr_render_resolution));
    hashU64Field(hasher, "ocr_render_dpi", config.ocr_render_dpi);
    hashU64Field(hasher, "ocr_max_rendered_pixels", config.ocr_max_rendered_pixels);
    hashU64Field(hasher, "ocr_max_rendered_dimension", config.ocr_max_rendered_dimension);
}

fn hashNativeTextConfig(hasher: *std.crypto.hash.sha2.Sha256, native_text: NativeTextConfig) void {
    if (native_text.captions.policy != .auto) {
        hashField(hasher, "caption_selection", @tagName(native_text.captions.policy));
        for (native_text.captions.regions) |r| {
            hashU64Field(hasher, "caption_region_page", r.page);
            for (r.bbox) |v| hashU64Field(hasher, "caption_coordinate", v);
        }
        for (native_text.captions.pages) |number| hashU64Field(hasher, "caption_page", number);
    }
    hashField(hasher, "native_text_extraction_identity", native_text_extraction_identity);
    hashField(hasher, "native_text_policy", @tagName(native_text.policy));
    hashU64Field(hasher, "native_text_min_chars", @intCast(native_text.quality.min_chars));
    hashU64Field(hasher, "native_text_garbled_min_words", @intCast(native_text.quality.garbled_min_words));
    hashU64Field(hasher, "native_text_garbled_sample_words", @intCast(native_text.quality.garbled_sample_words));
    hashU64Field(hasher, "native_text_max_single_char_word_ratio", @bitCast(native_text.quality.max_single_char_word_ratio));
    hashU64Field(hasher, "native_text_min_line_chars", @intCast(native_text.quality.min_line_chars));
    hashU64Field(hasher, "native_text_max_corrupted_line_ratio", @bitCast(native_text.quality.max_corrupted_line_ratio));
    hashU64Field(hasher, "native_text_max_font_corruption", @bitCast(native_text.quality.max_font_corruption));
    hashU64Field(hasher, "native_text_max_replacement_ratio", @bitCast(native_text.quality.max_replacement_ratio));
}

fn hashU64Field(hasher: *std.crypto.hash.sha2.Sha256, name: []const u8, value: u64) void {
    var encoded: [@sizeOf(u64)]u8 = undefined;
    std.mem.writeInt(u64, &encoded, value, .big);
    hashField(hasher, name, &encoded);
}

fn hashField(hasher: *std.crypto.hash.sha2.Sha256, name: []const u8, value: []const u8) void {
    var len_buf: [@sizeOf(u64)]u8 = undefined;
    std.mem.writeInt(u64, &len_buf, @intCast(name.len), .big);
    hasher.update(&len_buf);
    hasher.update(name);
    std.mem.writeInt(u64, &len_buf, @intCast(value.len), .big);
    hasher.update(&len_buf);
    hasher.update(value);
}

fn hexBytesAlloc(alloc: Allocator, bytes: []const u8) ![]u8 {
    const out = try alloc.alloc(u8, bytes.len * 2);
    hexBytesBuf(bytes, out);
    return out;
}

/// Non-allocating hex encoding into a caller-owned buffer exactly twice as
/// long as `bytes`, for callers (such as the already-computed content
/// digest at a document extraction boundary) that must not allocate.
pub fn hexBytesBuf(bytes: []const u8, out: []u8) void {
    for (bytes, 0..) |byte, idx| {
        out[idx * 2] = std.fmt.digitToChar(byte >> 4, .lower);
        out[idx * 2 + 1] = std.fmt.digitToChar(byte & 0x0f, .lower);
    }
}

pub fn extractDownloadedAlloc(
    alloc: Allocator,
    downloaded: anytype,
    source_url: []const u8,
    config: Config,
) !Result {
    var result = try extractDownloadedUnmarkedAlloc(alloc, downloaded, source_url, config);
    errdefer result.deinit(alloc);
    try markUnconfiguredGeneratedUnits(alloc, result.units, config, result.route_type);
    return result;
}

fn extractDownloadedUnmarkedAlloc(
    alloc: Allocator,
    downloaded: anytype,
    source_url: []const u8,
    config: Config,
) !Result {
    const content_type = if (config.content_type.len > 0) config.content_type else downloaded.content_type;
    for (config.routes) |route| {
        if (!routeMatches(route.match, content_type, config.filename, source_url, downloaded.data)) continue;
        return try extractWithRouteAlloc(alloc, downloaded.data, content_type, route, config.html_strip_tags, config.native_text, config.ocr_mode, config.pdf_decode_limits);
    }
    if (config.route_preset == .explicit_only) {
        return try unsupportedResultAlloc(alloc, content_type, "no_configured_route_matched");
    }
    if (isCsvContent(content_type, config.filename, source_url)) {
        return extractCsvAlloc(alloc, downloaded.data, content_type);
    }
    if (isPdfContent(content_type, config.filename, source_url, downloaded.data)) {
        return try extractPdfAlloc(alloc, downloaded.data, content_type, config.native_text, config.ocr_mode, config.pdf_decode_limits);
    }
    if (isHtmlContent(content_type, config.filename, source_url, downloaded.data)) {
        return try extractSingleTextUnitAlloc(alloc, downloaded.data, content_type, "article:000001", "article", "html_text", config.html_strip_tags);
    }
    if (isEmailContent(content_type, config.filename, source_url, downloaded.data)) {
        return try extractEmailAlloc(alloc, downloaded.data, content_type, "email");
    }
    if (isDocxContent(content_type, config.filename, source_url)) {
        return try extractDocxAlloc(alloc, downloaded.data, content_type);
    }
    if (isPptxContent(content_type, config.filename, source_url)) {
        return try extractPptxAlloc(alloc, downloaded.data, content_type);
    }
    if (isXlsxContent(content_type, config.filename, source_url)) {
        return try extractXlsxAlloc(alloc, downloaded.data, content_type);
    }
    if (isZipArchiveContent(content_type, config.filename, source_url)) {
        return try extractZipArchiveAlloc(alloc, downloaded.data, content_type);
    }
    if (isImageContent(content_type, config.filename, source_url, downloaded.data)) {
        return try extractMediaPlaceholderAlloc(alloc, downloaded.data, content_type, "image", "image:000001", "image", "ocr_pending", "pending_ocr", false, false);
    }
    if (isAudioContent(content_type, config.filename, source_url, downloaded.data)) {
        return try extractMediaPlaceholderAlloc(alloc, downloaded.data, content_type, "audio", "audio:000001", "audio", "transcript_pending", "pending_transcription", false, false);
    }
    if (isTextContent(content_type, config.filename, source_url, downloaded.data)) {
        return try extractSingleTextUnitAlloc(alloc, downloaded.data, content_type, "document:000001", "document", "text", false);
    }
    return try unsupportedResultAlloc(alloc, content_type, "unsupported_content_type");
}

pub fn extractDownloadedStreaming(
    alloc: Allocator,
    downloaded: anytype,
    source_url: []const u8,
    config: Config,
    sink: UnitSink,
) !void {
    try config.cancellation.check();
    var marking = UnconfiguredGeneratedTextSink{ .alloc = alloc, .config = &config, .inner = sink };
    return extractDownloadedStreamingUnmarked(alloc, downloaded, source_url, config, marking.sink());
}

fn extractDownloadedStreamingUnmarked(
    alloc: Allocator,
    downloaded: anytype,
    source_url: []const u8,
    config: Config,
    sink: UnitSink,
) !void {
    const content_type = if (config.content_type.len > 0) config.content_type else downloaded.content_type;
    for (config.routes) |route| {
        if (!routeMatches(route.match, content_type, config.filename, source_url, downloaded.data)) continue;
        return try extractWithRouteStreaming(alloc, downloaded.data, content_type, route, config.html_strip_tags, config.native_text, config.ocr_mode, config.pdf_decode_limits, config.cancellation, sink);
    }
    if (config.route_preset == .explicit_only) {
        try streamUnsupportedResult(sink, content_type, "no_configured_route_matched");
        return;
    }
    if (isCsvContent(content_type, config.filename, source_url)) {
        return streamBufferedExtraction(alloc, try extractCsvAlloc(alloc, downloaded.data, content_type), sink);
    }
    if (isPdfContent(content_type, config.filename, source_url, downloaded.data)) {
        return try extractPdfStreaming(alloc, downloaded.data, content_type, config.native_text, config.ocr_mode, config.pdf_decode_limits, config.cancellation, sink);
    }
    if (isHtmlContent(content_type, config.filename, source_url, downloaded.data)) {
        return try extractSingleTextUnitStreaming(alloc, downloaded.data, content_type, "article:000001", "article", "html_text", config.html_strip_tags, sink);
    }
    if (isEmailContent(content_type, config.filename, source_url, downloaded.data)) {
        return try streamBufferedExtraction(alloc, try extractEmailAlloc(alloc, downloaded.data, content_type, "email"), sink);
    }
    if (isDocxContent(content_type, config.filename, source_url)) {
        return try streamBufferedExtraction(alloc, try extractDocxAlloc(alloc, downloaded.data, content_type), sink);
    }
    if (isPptxContent(content_type, config.filename, source_url)) {
        return try streamBufferedExtraction(alloc, try extractPptxAlloc(alloc, downloaded.data, content_type), sink);
    }
    if (isXlsxContent(content_type, config.filename, source_url)) {
        return streamXlsx(alloc, downloaded.data, content_type, config.cancellation, sink);
    }
    if (isZipArchiveContent(content_type, config.filename, source_url)) {
        return try streamBufferedExtraction(alloc, try extractZipArchiveAlloc(alloc, downloaded.data, content_type), sink);
    }
    if (isImageContent(content_type, config.filename, source_url, downloaded.data)) {
        return try streamBufferedExtraction(alloc, try extractMediaPlaceholderAlloc(alloc, downloaded.data, content_type, "image", "image:000001", "image", "ocr_pending", "pending_ocr", false, false), sink);
    }
    if (isAudioContent(content_type, config.filename, source_url, downloaded.data)) {
        return try streamBufferedExtraction(alloc, try extractMediaPlaceholderAlloc(alloc, downloaded.data, content_type, "audio", "audio:000001", "audio", "transcript_pending", "pending_transcription", false, false), sink);
    }
    if (isTextContent(content_type, config.filename, source_url, downloaded.data)) {
        return try extractSingleTextUnitStreaming(alloc, downloaded.data, content_type, "document:000001", "document", "text", false, sink);
    }
    try streamUnsupportedResult(sink, content_type, "unsupported_content_type");
}

fn extractWithRouteStreaming(
    alloc: Allocator,
    bytes: []const u8,
    content_type: []const u8,
    route: Route,
    html_strip_tags: bool,
    native_text: NativeTextConfig,
    ocr_mode: OcrMode,
    pdf_decode_limits: pdf.reader.DecodeLimits,
    cancellation: PdfCancellationProbe,
    sink: UnitSink,
) !void {
    switch (route.extractor_type) {
        .pdf => return try extractPdfStreaming(alloc, bytes, content_type, native_text, ocr_mode, pdf_decode_limits, cancellation, sink),
        .html => return try extractSingleConfiguredUnitStreaming(alloc, bytes, content_type, route.unit, "article", "html_text", html_strip_tags, sink),
        .text => return try extractSingleConfiguredUnitStreaming(alloc, bytes, content_type, route.unit, "document", "text", false, sink),
        .email => return try streamBufferedExtraction(alloc, try extractEmailAlloc(alloc, bytes, content_type, if (route.unit.len > 0) route.unit else "email"), sink),
        .docx => return try streamBufferedExtraction(alloc, try extractDocxAlloc(alloc, bytes, content_type), sink),
        .pptx => return try streamBufferedExtraction(alloc, try extractPptxAlloc(alloc, bytes, content_type), sink),
        .csv => return streamBufferedExtraction(alloc, try extractCsvAlloc(alloc, bytes, content_type), sink),
        .xlsx => return streamXlsx(alloc, bytes, content_type, cancellation, sink),
        .archive => return try streamBufferedExtraction(alloc, try extractZipArchiveAlloc(alloc, bytes, content_type), sink),
        .ocr => return try streamBufferedExtraction(alloc, try extractConfiguredMediaPlaceholderAlloc(alloc, bytes, content_type, "image", route.unit, "image", "ocr_pending", "pending_ocr"), sink),
        .audio => return try streamBufferedExtraction(alloc, try extractConfiguredMediaPlaceholderAlloc(alloc, bytes, content_type, "audio", route.unit, "audio", "transcript_pending", "pending_transcription"), sink),
        .unsupported => return try streamUnsupportedResult(sink, content_type, "matched_unsupported_route"),
    }
}

fn extractSingleConfiguredUnitStreaming(
    alloc: Allocator,
    bytes: []const u8,
    content_type: []const u8,
    configured_unit: []const u8,
    default_unit: []const u8,
    method: []const u8,
    strip_html: bool,
    sink: UnitSink,
) !void {
    const unit_type = if (configured_unit.len > 0) configured_unit else default_unit;
    const unit_id = try std.fmt.allocPrint(alloc, "{s}:000001", .{unit_type});
    defer alloc.free(unit_id);
    try extractSingleTextUnitStreaming(alloc, bytes, content_type, unit_id, unit_type, method, strip_html, sink);
}

fn extractSingleTextUnitStreaming(
    alloc: Allocator,
    bytes: []const u8,
    content_type: []const u8,
    unit_id: []const u8,
    unit_type: []const u8,
    method: []const u8,
    strip_html: bool,
    sink: UnitSink,
) !void {
    try sink.on_begin(sink.ptr, .{ .content_type = content_type, .route_type = if (strip_html) "html" else "text" });
    var text = if (strip_html)
        try htmlToTextAlloc(alloc, bytes)
    else
        try alloc.dupe(u8, bytes);
    errdefer alloc.free(text);
    var unit = Unit{
        .unit_id = try alloc.dupe(u8, unit_id),
        .unit_type = try alloc.dupe(u8, unit_type),
        .text = text,
        .method = try alloc.dupe(u8, method),
        .char_start = 0,
        .char_end = std.math.cast(u32, text.len),
    };
    text = &.{};
    defer unit.deinit(alloc);
    try sink.on_unit(sink.ptr, &unit);
    try sink.on_end(sink.ptr);
}

fn streamUnsupportedResult(sink: UnitSink, content_type: []const u8, reason: []const u8) !void {
    try sink.on_begin(sink.ptr, .{ .content_type = content_type, .route_type = "unsupported", .unsupported_reason = reason });
    try sink.on_end(sink.ptr);
}

fn streamBufferedExtraction(alloc: Allocator, result: Result, sink: UnitSink) !void {
    var buffered = result;
    defer buffered.deinit(alloc);
    try sink.on_begin(sink.ptr, .{
        .content_type = buffered.content_type,
        .route_type = buffered.route_type,
        .unsupported_reason = buffered.unsupported_reason,
    });
    for (buffered.units) |*unit| {
        try sink.on_unit(sink.ptr, unit);
    }
    try sink.on_end(sink.ptr);
}

fn routeMatches(match: RouteMatch, content_type: []const u8, filename: []const u8, source_url: []const u8, bytes: []const u8) bool {
    if (match.content_type.len == 0 and match.content_type_prefix.len == 0 and match.extensions.len == 0 and match.magic_prefixes.len == 0) return true;
    if (match.content_type.len > 0 and contentTypeEquals(content_type, match.content_type)) return true;
    if (match.content_type_prefix.len > 0 and contentTypeStartsWith(content_type, match.content_type_prefix)) return true;
    for (match.extensions) |extension| {
        if (hasConfiguredExtension(filename, extension) or hasConfiguredExtension(source_url, extension)) return true;
    }
    for (match.magic_prefixes) |prefix| {
        if (std.mem.startsWith(u8, bytes, prefix)) return true;
    }
    return false;
}

fn extractWithRouteAlloc(
    alloc: Allocator,
    bytes: []const u8,
    content_type: []const u8,
    route: Route,
    html_strip_tags: bool,
    native_text: NativeTextConfig,
    ocr_mode: OcrMode,
    pdf_decode_limits: pdf.reader.DecodeLimits,
) !Result {
    return switch (route.extractor_type) {
        .pdf => try extractPdfAlloc(alloc, bytes, content_type, native_text, ocr_mode, pdf_decode_limits),
        .html => try extractSingleConfiguredUnitAlloc(alloc, bytes, content_type, route.unit, "article", "html_text", html_strip_tags),
        .text => try extractSingleConfiguredUnitAlloc(alloc, bytes, content_type, route.unit, "document", "text", false),
        .email => try extractEmailAlloc(alloc, bytes, content_type, if (route.unit.len > 0) route.unit else "email"),
        .docx => try extractDocxAlloc(alloc, bytes, content_type),
        .pptx => try extractPptxAlloc(alloc, bytes, content_type),
        .csv => try extractCsvAlloc(alloc, bytes, content_type),
        .xlsx => try extractXlsxAlloc(alloc, bytes, content_type),
        .archive => try extractZipArchiveAlloc(alloc, bytes, content_type),
        .ocr => try extractConfiguredMediaPlaceholderAlloc(alloc, bytes, content_type, "image", route.unit, "image", "ocr_pending", "pending_ocr"),
        .audio => try extractConfiguredMediaPlaceholderAlloc(alloc, bytes, content_type, "audio", route.unit, "audio", "transcript_pending", "pending_transcription"),
        .unsupported => try unsupportedResultAlloc(alloc, content_type, "matched_unsupported_route"),
    };
}

fn extractSingleConfiguredUnitAlloc(
    alloc: Allocator,
    bytes: []const u8,
    content_type: []const u8,
    configured_unit: []const u8,
    default_unit: []const u8,
    method: []const u8,
    strip_html: bool,
) !Result {
    const unit_type = if (configured_unit.len > 0) configured_unit else default_unit;
    const unit_id = try std.fmt.allocPrint(alloc, "{s}:000001", .{unit_type});
    defer alloc.free(unit_id);
    return try extractSingleTextUnitAlloc(alloc, bytes, content_type, unit_id, unit_type, method, strip_html);
}

fn unsupportedResultAlloc(alloc: Allocator, content_type: []const u8, reason: []const u8) !Result {
    return .{
        .content_type = try alloc.dupe(u8, content_type),
        .route_type = try alloc.dupe(u8, "unsupported"),
        .unsupported_reason = try alloc.dupe(u8, reason),
        .units = try alloc.alloc(Unit, 0),
    };
}

fn sha256HexAlloc(alloc: Allocator, bytes: []const u8) ![]u8 {
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
    const out = try alloc.alloc(u8, digest.len * 2);
    for (digest, 0..) |byte, idx| {
        out[idx * 2] = std.fmt.digitToChar(byte >> 4, .lower);
        out[idx * 2 + 1] = std.fmt.digitToChar(byte & 0x0f, .lower);
    }
    return out;
}

const PdfPageTextCandidate = struct {
    analysis: pdf.reader.PageTextAnalysis,
    warning: ?[]u8 = null,
    extraction_complete: bool = true,
};

fn extractPdfPageTextBestEffort(alloc: Allocator, parsed: *pdf.reader.Reader, page_num: usize) !PdfPageTextCandidate {
    var analysis = parsed.extractPageTextAnalysisAlloc(page_num) catch |err| {
        if (@import("antfly_pdf").isFatalTextExtractionError(err)) return err;
        const corrected = try parsed.wasStartXrefCorrected();
        var empty_analysis = pdf.reader.PageTextAnalysis{
            .diagnostics = .{ .startxref_corrected = corrected },
            .text = try alloc.dupe(u8, ""),
            .runs = try alloc.alloc(pdf.reader.TextRun, 0),
        };
        errdefer empty_analysis.deinit(alloc);
        return .{
            .analysis = empty_analysis,
            .warning = try std.fmt.allocPrint(alloc, "pdf_text_decode_failed:{s}", .{@errorName(err)}),
            .extraction_complete = false,
        };
    };
    errdefer analysis.deinit(alloc);
    return .{
        .analysis = analysis,
        .warning = if (analysis.outline_fallback)
            try alloc.dupe(u8, "embedded_font_outline_unsupported")
        else
            null,
    };
}

fn nativeTextDiagnostics(
    policy: NativeTextPolicy,
    analysis: pdf.reader.PageTextAnalysis,
    extraction_complete: bool,
) NativeTextDiagnostics {
    const diagnostics = analysis.diagnostics;
    return .{
        .policy = policy,
        .extraction_complete = extraction_complete,
        .semantic_coverage = if (!extraction_complete)
            .unknown
        else if (diagnostics.unaligned_runs > 0 or
            diagnostics.unsupported_ordering_runs > 0 or
            diagnostics.unpositioned_spans > 0 or
            diagnostics.actual_text_incomplete or
            analysis.outline_fallback or
            analysis.has_nontext_visual or
            analysis.has_unrendered_annotations)
            .partial
        else
            .text_only,
        .startxref_corrected = diagnostics.startxref_corrected,
        .glyph_mappings = if (extraction_complete and !diagnostics.actual_text_incomplete) diagnostics.glyph_mappings else null,
        .actual_text_replacements = diagnostics.actual_text_replacements,
        .outside_page_runs = diagnostics.outside_page_runs,
        .invisible_runs = diagnostics.invisible_runs,
        .unaligned_runs = diagnostics.unaligned_runs,
        .unsupported_ordering_runs = diagnostics.unsupported_ordering_runs,
        .source_run_count = diagnostics.source_run_count,
        .emitted_run_count = diagnostics.emitted_run_count,
        .outside_page_spans = diagnostics.outside_page_spans,
        .invisible_spans = diagnostics.invisible_spans,
        .unpositioned_spans = diagnostics.unpositioned_spans,
        .actual_text_incomplete = diagnostics.actual_text_incomplete,
        .outline_fallback = analysis.outline_fallback,
        .has_nontext_visual = analysis.has_nontext_visual,
        .has_unrendered_annotations = analysis.has_unrendered_annotations,
    };
}

pub fn resolvesToPdf(config: Config, source_url: []const u8, content_type: []const u8, bytes: []const u8) bool {
    for (config.routes) |route| {
        if (!routeMatches(route.match, content_type, config.filename, source_url, bytes)) continue;
        return route.extractor_type == .pdf;
    }
    if (config.route_preset == .explicit_only) return false;
    return !isCsvContent(content_type, config.filename, source_url) and isPdfContent(content_type, config.filename, source_url, bytes);
}

const NativeTextAssessment = struct {
    quality: TextQuality,
    needs_ocr: bool,

    // Additional reads only apply to otherwise successful native text.
    // Short or damaged pages keep their existing fallback and recovery policy.
    fn corroborate(self: @This(), config: NativeTextConfig, diagnostics: NativeTextDiagnostics) bool {
        return !self.needs_ocr and config.corroborate_scans and @import("pdf_corroboration.zig").eligible(diagnostics);
    }

    fn init(text: []const u8, config: NativeTextConfig, mode: OcrMode) NativeTextAssessment {
        const quality = assessTextQuality(text, config.quality);
        return .{ .quality = quality, .needs_ocr = mode == .always or quality.needsFallback() };
    }
};

// Retain the native text and publish sparse table geometry only when every
// non-text mark has been accounted for. A forced read and damaged or
// unpositioned text still go through the configured reader.
fn nativeEmptyGridTables(alloc: Allocator, parsed: *pdf.reader.Reader, page_num: usize, mode: OcrMode, quality: TextQuality, diagnostics: NativeTextDiagnostics, regions: []const TextRegion) !?[]u8 {
    if (comptime !@hasDecl(pdf.reader.Reader, "emptyRuledGrid")) return null;
    if (mode != .auto or !quality.too_short or quality.garbled or quality.font_corrupted or quality.replacement_corrupted or
        !diagnostics.extraction_complete or diagnostics.outline_fallback or diagnostics.has_unrendered_annotations or !diagnostics.has_nontext_visual or
        diagnostics.actual_text_incomplete or diagnostics.source_run_count != diagnostics.emitted_run_count or diagnostics.unaligned_runs != 0 or
        diagnostics.outside_page_runs != 0 or diagnostics.invisible_runs != 0 or diagnostics.unsupported_ordering_runs != 0 or
        (quality.non_whitespace_chars != 0 and regions.len == 0) or (quality.non_whitespace_chars == 0 and diagnostics.source_run_count != 0)) return null;
    const grid = (parsed.emptyRuledGrid(page_num) catch |err| return parsed.cancellationProbe().classifyError(err)) orelse return null;
    if (quality.non_whitespace_chars != grid.text_chars) return null;
    const plate = grid.shape.placedBounds(grid.image_box);
    for (regions) |region| {
        const b = region.bbox;
        if (!(b[0] < b[2] and b[1] < b[3]) or !(b[2] <= plate.min_x or b[0] >= plate.max_x or b[3] <= plate.min_y or b[1] >= plate.max_y)) return null;
    }
    return try std.json.Stringify.valueAlloc(alloc, [_]documents.types.Table{.{ .id = 0, .rows = grid.shape.rows, .columns = grid.shape.columns, .cells = &.{} }}, .{});
}

// Caption producers never inherit native text, tables or OCR fallbacks.
// Keep page slots stable for resumable jobs and source citations.
/// Restrict speculative sharing to the typed unconditional PDF route.
/// Arbitrary matching rules still belong to the ordinary dispatcher.
pub fn captionOnlyPdf(config: Config) bool {
    if (config.ocr_mode != .visual_descriptions or config.route_preset != .explicit_only or config.routes.len != 1 or config.routes[0].extractor_type != .pdf) return false;
    const match = config.routes[0].match;
    return match.content_type.len == 0 and match.content_type_prefix.len == 0 and match.extensions.len == 0 and match.magic_prefixes.len == 0;
}

/// Only share pixels from pages selected independently by the visual policy.
/// A new unit keeps native text, warnings, OCR regions and attribution private.
pub fn captionInput(config: Config, source: Unit) ?Unit {
    const number = source.page_number orelse return null;
    if (number == 0 or source.page_bbox == null or (@hasField(Unit, "page_review") and source.page_review != null)) return null;
    const selection = config.native_text.captions;
    switch (selection.policy) {
        .auto => {
            const d = source.native_text_diagnostics orelse return null;
            if (!d.extraction_complete or !d.has_nontext_visual or d.has_unrendered_annotations) return null;
        },
        .explicit => if (!selection.includes(number)) return null,
        .all => {},
    }
    return .{ .unit_id = source.unit_id, .unit_type = @constCast("page"), .method = @constCast("visual_pending"), .text = &.{}, .page_number = number, .page_label = source.page_label, .page_bbox = source.page_bbox, .page_rotation = source.page_rotation, .char_start = 0, .char_end = 0, .extraction_status = @constCast("pending_ocr") };
}

test "PDF evidence sharing passes geometry only to eligible captions" {
    var cfg = Config{ .ocr_mode = .visual_descriptions };
    var u = Unit{ .unit_id = @constCast("page:000001"), .unit_type = @constCast("page"), .method = @constCast("pdf_ocr_pending"), .text = @constCast("private"), .page_number = 1, .page_bbox = .{ 0, 0, 500, 700 }, .ocr_attempted = true, .extraction_warning = @constCast("private"), .reader_model = @constCast("primary") };
    try std.testing.expect(captionInput(cfg, u) == null);
    u.native_text_diagnostics = .{ .has_nontext_visual = true };
    const fresh = captionInput(cfg, u).?;
    try std.testing.expect(fresh.text.len == 0 and fresh.extraction_warning == null and fresh.reader_model == null and !fresh.ocr_attempted);
    try std.testing.expectEqualStrings("visual_pending", fresh.method);
    cfg.native_text.captions = .{ .policy = .explicit, .pages = &.{2} };
    try std.testing.expect(captionInput(cfg, u) == null);
}

fn visualPage(a: Allocator, parsed: *pdf.reader.Reader, number: usize, selection: CaptionSelection) !Unit {
    const selected = switch (selection.policy) {
        .auto => try parsed.pageMayHaveVisuals(number),
        .all => true,
        .explicit => selection.includes(number),
    };
    const box = try parsed.extractPageBox(number);
    const rotation = try parsed.extractPageRotation(number);
    const id = try std.fmt.allocPrint(a, "page:{d:0>6}", .{number});
    errdefer a.free(id);
    const label = try std.fmt.allocPrint(a, "{d}", .{number});
    errdefer a.free(label);
    const kind = try a.dupe(u8, "page");
    errdefer a.free(kind);
    const method = try a.dupe(u8, if (selected) "visual_pending" else "visual_skipped");
    errdefer a.free(method);
    return .{ .unit_id = id, .unit_type = kind, .method = method, .text = &.{}, .page_number = @intCast(number), .page_label = label, .page_bbox = .{ box.min_x, box.min_y, box.max_x, box.max_y }, .page_rotation = rotation, .char_start = 0, .char_end = 0, .extraction_status = if (selected) try a.dupe(u8, "pending_ocr") else null };
}

fn extractPdfAlloc(alloc: Allocator, bytes: []const u8, content_type: []const u8, native_text: NativeTextConfig, ocr_mode: OcrMode, decode_limits: pdf.reader.DecodeLimits) !Result {
    var parsed = try pdf.reader.Reader.initWithDecodeLimits(alloc, bytes, decode_limits);
    defer parsed.deinit();
    parsed.setTextExtractionPolicy(native_text.policy);
    const page_count = try parsed.pageCount();
    var units = try alloc.alloc(Unit, page_count);
    var initialized: usize = 0;
    errdefer {
        for (units[0..initialized]) |*unit| unit.deinit(alloc);
        alloc.free(units);
    }

    var page_num: usize = 1;
    var cursor: usize = 0;
    while (page_num <= page_count) : (page_num += 1) {
        if (ocr_mode == .visual_descriptions) {
            units[initialized] = try visualPage(alloc, &parsed, page_num, native_text.captions);
            initialized += 1;
            continue;
        }
        const force_ocr = ocr_mode == .always;
        // `.always` forces the OCR attempt, but the merger still needs the
        // embedded candidate in order to retain whichever text is better.
        const candidate = try extractPdfPageTextBestEffort(alloc, &parsed, page_num);
        const analysis = candidate.analysis;
        const extraction_warning: ?[]u8 = candidate.warning;
        errdefer if (extraction_warning) |value| alloc.free(value);
        defer {
            for (analysis.runs) |*run| run.deinit(alloc);
            if (analysis.runs.len > 0) alloc.free(analysis.runs);
            for (analysis.semantic_spans) |*span| span.deinit(alloc);
            if (analysis.semantic_spans.len > 0) alloc.free(analysis.semantic_spans);
        }
        const text = analysis.text;
        errdefer alloc.free(text);
        const text_regions: []TextRegion = try extractPdfTextRegionsFromAnalysisAlloc(alloc, analysis.runs, analysis.semantic_spans, text, parsed.cancellationProbe());
        errdefer if (text_regions.len > 0) alloc.free(text_regions);
        const text_blocks = try pdf.text_structure.blocksFromAnalysisAlloc(alloc, text, analysis.runs, analysis.semantic_spans, parsed.cancellationProbe());
        errdefer if (text_blocks.len > 0) alloc.free(text_blocks);
        const native_diagnostics = nativeTextDiagnostics(native_text.policy, analysis, candidate.extraction_complete);
        const assessment = NativeTextAssessment.init(text, native_text, ocr_mode);
        const native_quality = assessment.quality;
        const page_box = parsed.extractPageBox(page_num) catch null;
        const page_rotation = parsed.extractPageRotation(page_num) catch null;
        const char_start = std.math.cast(u32, cursor);
        const char_end = std.math.cast(u32, cursor + text.len);
        var unit_id: ?[]u8 = try std.fmt.allocPrint(alloc, "page:{d:0>6}", .{page_num});
        errdefer if (unit_id) |value| alloc.free(value);
        var unit_type: ?[]u8 = try alloc.dupe(u8, "page");
        errdefer if (unit_type) |value| alloc.free(value);
        const quality = native_quality;
        const native_tables = try nativeEmptyGridTables(alloc, &parsed, page_num, ocr_mode, quality, native_diagnostics, text_regions);
        errdefer if (native_tables) |tables| alloc.free(tables);
        const corroborate = assessment.corroborate(native_text, native_diagnostics);
        const scanned_page = (assessment.needs_ocr or corroborate) and native_tables == null;
        var method: ?[]u8 = try alloc.dupe(u8, if (scanned_page) "pdf_ocr_pending" else "pdf_text");
        errdefer if (method) |value| alloc.free(value);
        var extraction_status: ?[]u8 = if (scanned_page) try alloc.dupe(u8, "pending_ocr") else null;
        errdefer if (extraction_status) |value| alloc.free(value);
        var page_label: ?[]u8 = try std.fmt.allocPrint(alloc, "{d}", .{page_num});
        errdefer if (page_label) |value| alloc.free(value);
        var ocr_metadata = if (scanned_page) try PendingOcrMetadata.initAlloc(alloc, quality, force_ocr, corroborate) else PendingOcrMetadata{};
        defer ocr_metadata.deinit(alloc);
        units[initialized] = .{
            .unit_id = unit_id.?,
            .unit_type = unit_type.?,
            .text = text,
            .method = method.?,
            .tables_json = native_tables,
            .native_text_quality = native_quality,
            .native_text_diagnostics = native_diagnostics,
            .extraction_status = extraction_status,
            .ocr_used = false,
            .ocr_trigger_reasons = ocr_metadata.trigger_reasons,
            .ocr_embedded_quality = ocr_metadata.embedded_quality,
            .extraction_warning = extraction_warning,
            .page_number = @intCast(page_num),
            .page_label = page_label.?,
            .page_bbox = if (page_box) |box| .{ box.min_x, box.min_y, box.max_x, box.max_y } else null,
            .page_rotation = page_rotation,
            .text_regions = text_regions,
            .text_blocks = text_blocks,
            .char_start = char_start,
            .char_end = char_end,
        };
        unit_id = null;
        unit_type = null;
        method = null;
        extraction_status = null;
        page_label = null;
        ocr_metadata = .{};
        cursor += text.len;
        initialized += 1;
    }

    return .{
        .content_type = try alloc.dupe(u8, content_type),
        .route_type = try alloc.dupe(u8, "pdf"),
        .units = units,
    };
}

fn extractPdfStreaming(alloc: Allocator, bytes: []const u8, content_type: []const u8, native_text: NativeTextConfig, ocr_mode: OcrMode, decode_limits: pdf.reader.DecodeLimits, cancellation: PdfCancellationProbe, sink: UnitSink) !void {
    var parsed = try pdf.reader.Reader.initWithDecodeLimitsAndCancellation(alloc, bytes, decode_limits, cancellation);
    defer parsed.deinit();
    parsed.setTextExtractionPolicy(native_text.policy);

    return extractParsedPdfStreaming(alloc, &parsed, content_type, native_text, ocr_mode, sink);
}

/// Stream text through a task-local read fork. The prepared session may be
/// shared by render work and is never mutated with a consumer's text policy.
pub fn extractPreparedPdfStreaming(alloc: Allocator, session: *PdfRenderSession, content_type: []const u8, native_text: NativeTextConfig, ocr_mode: OcrMode, sink: UnitSink) !void {
    const cancellation = session.parsed.cancellationProbe();
    var text_session = PdfRenderSession.initFromPrepared(alloc, session, cancellation) catch |err|
        return cancellation.classifyError(err);
    defer text_session.deinit();
    text_session.parsed.setTextExtractionPolicy(native_text.policy);
    return extractParsedPdfStreaming(alloc, &text_session.parsed, content_type, native_text, ocr_mode, sink);
}

/// Task-neutral text inspection. OCR selection, offsets, prompts and output
/// are intentionally absent; each consumer applies its own policy afterward.
pub const PdfPageText = struct {
    text: []u8,
    text_regions: []TextRegion = &.{},
    text_blocks: []TextBlock = &.{},
    native_text_diagnostics: NativeTextDiagnostics = .{},
    warning: ?[]u8 = null,
    bbox: @FieldType(Unit, "page_bbox") = null,
    rotation: @FieldType(Unit, "page_rotation") = null,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.text);
        alloc.free(self.text_regions);
        alloc.free(self.text_blocks);
        if (self.warning) |warning| alloc.free(warning);
        self.* = undefined;
    }

    pub fn clone(self: *const @This(), alloc: Allocator) !@This() {
        const text = try alloc.dupe(u8, self.text);
        errdefer alloc.free(text);
        const regions = try alloc.dupe(TextRegion, self.text_regions);
        errdefer alloc.free(regions);
        const blocks = try alloc.dupe(TextBlock, self.text_blocks);
        errdefer alloc.free(blocks);
        return .{
            .text = text,
            .text_regions = regions,
            .text_blocks = blocks,
            .native_text_diagnostics = self.native_text_diagnostics,
            .warning = if (self.warning) |w| try alloc.dupe(u8, w) else null,
            .bbox = self.bbox,
            .rotation = self.rotation,
        };
    }
};

pub const PdfPageTextCache = struct {
    ptr: *anyopaque,
    load_fn: *const fn (*anyopaque, Allocator, usize) anyerror!?PdfPageText,
    store_fn: *const fn (*anyopaque, usize, PdfPageText) anyerror!void,
};

pub fn extractPreparedPdfStreamingWithTextCache(alloc: Allocator, session: *PdfRenderSession, content_type: []const u8, native_text: NativeTextConfig, ocr_mode: OcrMode, sink: UnitSink, cache: ?PdfPageTextCache, inspection_budget: ?*PdfOperationDeadline) !void {
    const cancellation = if (inspection_budget) |budget| budget.probe() else session.parsed.cancellationProbe();
    var text_session = PdfRenderSession.initFromPrepared(alloc, session, cancellation) catch |err|
        return cancellation.classifyError(err);
    defer text_session.deinit();
    text_session.parsed.setTextExtractionPolicy(native_text.policy);
    return extractParsedPdfStreamingWithTextCache(alloc, &text_session.parsed, content_type, native_text, ocr_mode, sink, cache, inspection_budget);
}

fn inspectPdfPageText(alloc: Allocator, parsed: *pdf.reader.Reader, page_num: usize, policy: NativeTextPolicy, cache: ?PdfPageTextCache) !PdfPageText {
    if (cache) |c| if (try c.load_fn(c.ptr, alloc, page_num)) |page| return page;
    const cancellation = parsed.cancellationProbe();
    const candidate = extractPdfPageTextBestEffort(alloc, parsed, page_num) catch |err|
        return cancellation.classifyError(err);
    const analysis = candidate.analysis;
    defer {
        for (analysis.runs) |*run| run.deinit(alloc);
        if (analysis.runs.len > 0) alloc.free(analysis.runs);
        for (analysis.semantic_spans) |*span| span.deinit(alloc);
        if (analysis.semantic_spans.len > 0) alloc.free(analysis.semantic_spans);
    }
    var result = PdfPageText{
        .text = analysis.text,
        .warning = candidate.warning,
        .native_text_diagnostics = nativeTextDiagnostics(policy, analysis, candidate.extraction_complete),
    };
    errdefer result.deinit(alloc);
    result.text_regions = extractPdfTextRegionsFromAnalysisAlloc(alloc, analysis.runs, analysis.semantic_spans, result.text, cancellation) catch |err|
        return cancellation.classifyError(err);
    result.text_blocks = pdf.text_structure.blocksFromAnalysisAlloc(alloc, result.text, analysis.runs, analysis.semantic_spans, cancellation) catch |err|
        return cancellation.classifyError(err);
    const box = parsed.extractPageBox(page_num) catch |err| switch (@as(anyerror, err)) {
        error.Canceled, error.Cancelled => return cancellation.classifyError(err),
        else => null,
    };
    result.bbox = if (box) |b| .{ b.min_x, b.min_y, b.max_x, b.max_y } else null;
    result.rotation = parsed.extractPageRotation(page_num) catch |err| switch (@as(anyerror, err)) {
        error.Canceled, error.Cancelled => return cancellation.classifyError(err),
        else => null,
    };
    if (cache) |c| try c.store_fn(c.ptr, page_num, result);
    return result;
}

fn extractParsedPdfStreaming(alloc: Allocator, parsed: *pdf.reader.Reader, content_type: []const u8, native_text: NativeTextConfig, ocr_mode: OcrMode, sink: UnitSink) !void {
    return extractParsedPdfStreamingWithTextCache(alloc, parsed, content_type, native_text, ocr_mode, sink, null, null);
}

fn extractParsedPdfStreamingWithTextCache(alloc: Allocator, parsed: *pdf.reader.Reader, content_type: []const u8, native_text: NativeTextConfig, ocr_mode: OcrMode, sink: UnitSink, cache: ?PdfPageTextCache, inspection_budget: ?*PdfOperationDeadline) !void {
    const page_count = parsed.pageCount() catch |err| return parsed.cancellationProbe().classifyError(err);
    const begin_started_ns = if (inspection_budget) |budget| try budget.beginDownstream() else 0;
    try sink.on_begin(sink.ptr, .{ .content_type = content_type, .route_type = "pdf" });
    if (inspection_budget) |budget| try budget.endDownstream(begin_started_ns);

    var page_num: usize = 1;
    var cursor: usize = 0;
    while (page_num <= page_count) : (page_num += 1) {
        if (inspection_budget) |budget| {
            budget.inspection_page = page_num;
            budget.probe().check() catch |err| return budget.classifyError(err);
        }
        if (ocr_mode == .visual_descriptions) {
            var visual = try visualPage(alloc, parsed, page_num, native_text.captions);
            defer visual.deinit(alloc);
            const started = if (inspection_budget) |budget| try budget.beginDownstream() else 0;
            try sink.on_unit(sink.ptr, &visual);
            if (inspection_budget) |budget| try budget.endDownstream(started);
            continue;
        }
        const force_ocr = ocr_mode == .always;
        // Keep embedded text even in forced mode so OCR is not a blind
        // replacement for usable born-digital content.
        var page = try inspectPdfPageText(alloc, parsed, page_num, native_text.policy, cache);
        defer page.deinit(alloc);
        var text = page.text;
        page.text = &.{};
        errdefer alloc.free(text);
        var text_regions = page.text_regions;
        page.text_regions = &.{};
        errdefer if (text_regions.len > 0) alloc.free(text_regions);
        var text_blocks = page.text_blocks;
        page.text_blocks = &.{};
        errdefer if (text_blocks.len > 0) alloc.free(text_blocks);
        var extraction_warning = page.warning;
        page.warning = null;
        errdefer if (extraction_warning) |value| alloc.free(value);
        const page_text_len = text.len;
        const char_start = std.math.cast(u32, cursor);
        const char_end = std.math.cast(u32, cursor + page_text_len);
        const assessment = NativeTextAssessment.init(text, native_text, ocr_mode);
        const native_quality = assessment.quality;
        const quality = native_quality;
        var native_tables = try nativeEmptyGridTables(alloc, parsed, page_num, ocr_mode, quality, page.native_text_diagnostics, text_regions);
        errdefer if (native_tables) |tables| alloc.free(tables);
        const corroborate = assessment.corroborate(native_text, page.native_text_diagnostics);
        const scanned_page = (assessment.needs_ocr or corroborate) and native_tables == null;
        var unit_id: ?[]u8 = try std.fmt.allocPrint(alloc, "page:{d:0>6}", .{page_num});
        errdefer if (unit_id) |value| alloc.free(value);
        var unit_type: ?[]u8 = try alloc.dupe(u8, "page");
        errdefer if (unit_type) |value| alloc.free(value);
        var method: ?[]u8 = try alloc.dupe(u8, if (scanned_page) "pdf_ocr_pending" else "pdf_text");
        errdefer if (method) |value| alloc.free(value);
        var extraction_status: ?[]u8 = if (scanned_page) try alloc.dupe(u8, "pending_ocr") else null;
        errdefer if (extraction_status) |value| alloc.free(value);
        var page_label: ?[]u8 = try std.fmt.allocPrint(alloc, "{d}", .{page_num});
        errdefer if (page_label) |value| alloc.free(value);
        var ocr_metadata = if (scanned_page) try PendingOcrMetadata.initAlloc(alloc, quality, force_ocr, corroborate) else PendingOcrMetadata{};
        defer ocr_metadata.deinit(alloc);
        var unit = Unit{
            .unit_id = unit_id.?,
            .unit_type = unit_type.?,
            .text = text,
            .method = method.?,
            .tables_json = native_tables,
            .native_text_quality = native_quality,
            .native_text_diagnostics = page.native_text_diagnostics,
            .extraction_status = extraction_status,
            .ocr_used = false,
            .ocr_trigger_reasons = ocr_metadata.trigger_reasons,
            .ocr_embedded_quality = ocr_metadata.embedded_quality,
            .extraction_warning = extraction_warning,
            .page_number = @intCast(page_num),
            .page_label = page_label.?,
            .page_bbox = page.bbox,
            .page_rotation = page.rotation,
            .text_regions = text_regions,
            .text_blocks = text_blocks,
            .char_start = char_start,
            .char_end = char_end,
        };
        native_tables = null;
        unit_id = null;
        unit_type = null;
        method = null;
        extraction_status = null;
        page_label = null;
        ocr_metadata = .{};
        text = &.{};
        text_regions = &.{};
        text_blocks = &.{};
        extraction_warning = null;
        errdefer unit.deinit(alloc);
        const unit_started_ns = if (inspection_budget) |budget| try budget.beginDownstream() else 0;
        try sink.on_unit(sink.ptr, &unit);
        if (inspection_budget) |budget| try budget.endDownstream(unit_started_ns);
        unit.deinit(alloc);
        cursor += page_text_len;
    }

    if (inspection_budget) |budget| {
        // The final callback can flush an OCR batch. The operation's reader
        // budget stops here, but request cancellation remains in force.
        _ = try budget.beginDownstream();
    }
    try sink.on_end(sink.ptr);
    if (inspection_budget) |budget| try budget.checkOwner();
}

fn extractPdfTextRegionsFromRunsAlloc(
    alloc: Allocator,
    runs: []const pdf.reader.TextRun,
    page_text: []const u8,
) ![]TextRegion {
    return extractPdfTextRegionsFromAnalysisAlloc(alloc, runs, &.{}, page_text, .{});
}

fn extractPdfTextRegionsFromAnalysisAlloc(
    alloc: Allocator,
    runs: []const pdf.reader.TextRun,
    spans: []const pdf.reader.SemanticTextSpan,
    page_text: []const u8,
    cancellation: pdf.reader.CancellationProbe,
) ![]TextRegion {
    if (page_text.len == 0) return &.{};

    var regions = std.ArrayListUnmanaged(TextRegion).empty;
    defer regions.deinit(alloc);
    for (runs, 0..) |run, index| {
        if (index % 256 == 0) try cancellation.check();
        if (spans.len > 0 and run.semantic_span_index != std.math.maxInt(usize)) continue;
        // A null span means reconstruction could not align this positioned run
        // with the canonical page text. Substring matching is unsafe here: a
        // degraded run can match unrelated text and receive the wrong bounds.
        const output_span = run.output_span orelse continue;
        if (output_span.start >= output_span.end or output_span.end > page_text.len) continue;
        const start = output_span.start;
        const end = output_span.end;
        const span_start = std.math.cast(u32, start) orelse continue;
        const span_end = std.math.cast(u32, end) orelse continue;
        const bounds = pdf.render.textRunBounds(run);
        const font_size = transformedFontSize(run);
        if (regions.items.len > 0) {
            const previous = &regions.items[regions.items.len - 1];
            if (previous.span[0] == span_start and previous.span[1] == span_end) {
                previous.bbox[0] = @min(previous.bbox[0], bounds.min_x);
                previous.bbox[1] = @min(previous.bbox[1], bounds.min_y);
                previous.bbox[2] = @max(previous.bbox[2], bounds.max_x);
                previous.bbox[3] = @max(previous.bbox[3], bounds.max_y);
                if (previous.font_size != font_size) previous.font_size = null;
                if (previous.bold != run.bold) previous.bold = null;
                if (previous.italic != run.italic) previous.italic = null;
                continue;
            }
        }
        try regions.append(alloc, .{
            .span = .{ span_start, span_end },
            .bbox = .{ bounds.min_x, bounds.min_y, bounds.max_x, bounds.max_y },
            .font_size = font_size,
            .bold = run.bold,
            .italic = run.italic,
        });
    }
    for (spans, 0..) |span, index| {
        if (index % 256 == 0) try cancellation.check();
        const output = span.output_span orelse continue;
        const box = span.output_bounds orelse continue;
        if (output.start >= output.end or output.end > page_text.len) continue;
        try regions.append(alloc, .{
            .span = .{ std.math.cast(u32, output.start) orelse continue, std.math.cast(u32, output.end) orelse continue },
            .bbox = .{ box.min_x, box.min_y, box.max_x, box.max_y },
            .font_size = span.font_size,
            .bold = span.bold,
            .italic = span.italic,
        });
    }
    try cancellation.check();
    stable_sort.sort(TextRegion, regions.items, {}, struct {
        fn less(_: void, left: TextRegion, right: TextRegion) bool {
            return left.span[0] < right.span[0];
        }
    }.less);
    return try regions.toOwnedSlice(alloc);
}

fn transformedFontSize(run: pdf.reader.TextRun) ?f64 {
    const font_size = @abs(run.font_size) * std.math.sqrt(run.c * run.c + run.d * run.d);
    return if (std.math.isFinite(font_size) and font_size > 0) font_size else null;
}

test "PDF text regions use reconstructed output spans" {
    const alloc = std.testing.allocator;
    const CloneCheck = struct {
        fn run(a: Allocator) !void {
            const page = PdfPageText{
                .text = @constCast("Text"),
                .text_regions = @constCast(&[_]TextRegion{.{ .span = .{ 0, 4 }, .bbox = .{ 1, 2, 3, 4 }, .font_size = 12, .bold = true, .italic = false }}),
                .text_blocks = @constCast(&[_]TextBlock{.{ .span = .{ 0, 4 }, .bbox = .{ 1, 2, 3, 4 }, .reading_order = 0, .font_size = 12, .bold = true, .italic = false }}),
                .native_text_diagnostics = .{ .policy = .visible, .actual_text_replacements = 2, .source_run_count = 3, .emitted_run_count = 1 },
                .warning = @constCast("partial extraction"),
                .bbox = .{ 0, 0, 400, 500 },
                .rotation = 90,
            };
            var cloned = try page.clone(a);
            defer cloned.deinit(a);
            try std.testing.expectEqualStrings(page.text, cloned.text);
            try std.testing.expectEqualStrings(page.warning.?, cloned.warning.?);
            try std.testing.expectEqualSlices(TextRegion, page.text_regions, cloned.text_regions);
            try std.testing.expectEqualSlices(TextBlock, page.text_blocks, cloned.text_blocks);
            try std.testing.expectEqualDeep(page.native_text_diagnostics, cloned.native_text_diagnostics);
            try std.testing.expectEqual(page.bbox, cloned.bbox);
            try std.testing.expectEqual(page.rotation, cloned.rotation);
        }
    };
    try std.testing.checkAllAllocationFailures(alloc, CloneCheck.run, .{});
    const runs = [_]pdf.reader.TextRun{
        .{
            .text = "Heading ",
            .x = 10,
            .y = 20,
            .font_size = 10,
            .d = 0.7,
            .advance_width = 40,
            .ascent = 8,
            .descent = 2,
            .output_span = .{ .start = 0, .end = 7 },
            .bold = true,
            .italic = false,
        },
        .{
            .text = "Body",
            .x = 15,
            .y = 5,
            .font_size = 10,
            .advance_width = 20,
            .ascent = 7,
            .descent = 3,
            .output_span = .{ .start = 8, .end = 12 },
        },
    };
    const regions = try extractPdfTextRegionsFromRunsAlloc(alloc, &runs, "Heading\nBody\n");
    defer if (regions.len > 0) alloc.free(regions);

    try std.testing.expectEqual(@as(usize, 2), regions.len);
    try std.testing.expectEqual([2]u32{ 0, 7 }, regions[0].span);
    try std.testing.expectEqual([2]u32{ 8, 12 }, regions[1].span);
    const first_bounds = pdf.render.textRunBounds(runs[0]);
    const second_bounds = pdf.render.textRunBounds(runs[1]);
    try std.testing.expectEqual([4]f64{ first_bounds.min_x, first_bounds.min_y, first_bounds.max_x, first_bounds.max_y }, regions[0].bbox);
    try std.testing.expectEqual([4]f64{ second_bounds.min_x, second_bounds.min_y, second_bounds.max_x, second_bounds.max_y }, regions[1].bbox);
    try std.testing.expectApproxEqAbs(@as(f64, 7), regions[0].font_size.?, 0.000001);
    try std.testing.expectEqual(@as(?bool, true), regions[0].bold);
    try std.testing.expectEqual(@as(?bool, false), regions[0].italic);
    try std.testing.expect(!std.mem.eql(f64, &regions[0].bbox, &regions[1].bbox));

    // ActualText replacements can map several source fragments to one
    // semantic output span. Empty continuation text still contributes its
    // source geometry, but the semantic span must be emitted only once.
    const replacement_runs = [_]pdf.reader.TextRun{
        .{
            .text = "glyph",
            .x = 10,
            .y = 20,
            .font_size = 10,
            .d = 0.7,
            .advance_width = 20,
            .ascent = 8,
            .descent = 2,
            .output_span = .{ .start = 0, .end = 8 },
            .bold = true,
            .italic = false,
        },
        .{
            .text = "",
            .x = 30,
            .y = 20,
            .font_size = 12,
            .d = 0.7,
            .advance_width = 30,
            .ascent = 8,
            .descent = 2,
            .output_span = .{ .start = 0, .end = 8 },
            .bold = false,
            .italic = true,
        },
    };
    const replacement_regions = try extractPdfTextRegionsFromRunsAlloc(alloc, &replacement_runs, "Semantic");
    defer if (replacement_regions.len > 0) alloc.free(replacement_regions);
    try std.testing.expectEqual(@as(usize, 1), replacement_regions.len);
    try std.testing.expectEqual([2]u32{ 0, 8 }, replacement_regions[0].span);
    const replacement_first_bounds = pdf.render.textRunBounds(replacement_runs[0]);
    const replacement_second_bounds = pdf.render.textRunBounds(replacement_runs[1]);
    try std.testing.expectEqual([4]f64{
        @min(replacement_first_bounds.min_x, replacement_second_bounds.min_x),
        @min(replacement_first_bounds.min_y, replacement_second_bounds.min_y),
        @max(replacement_first_bounds.max_x, replacement_second_bounds.max_x),
        @max(replacement_first_bounds.max_y, replacement_second_bounds.max_y),
    }, replacement_regions[0].bbox);
    try std.testing.expect(replacement_regions[0].font_size == null);
    try std.testing.expect(replacement_regions[0].bold == null);
    try std.testing.expect(replacement_regions[0].italic == null);

    var semantic_runs = replacement_runs;
    for (&semantic_runs) |*run| run.semantic_span_index = 0;
    const semantic_spans = [_]pdf.reader.SemanticTextSpan{
        .{ .text = "Semantic", .run_start = 0, .run_end = 2, .output_span = .{ .start = 0, .end = 8 }, .output_bounds = .{ .min_x = 10, .min_y = 18, .max_x = 60, .max_y = 28 } },
        .{ .text = " unpositioned", .run_start = 2, .run_end = 2, .output_span = .{ .start = 8, .end = 21 } },
    };
    const semantic_regions = try extractPdfTextRegionsFromAnalysisAlloc(alloc, &semantic_runs, &semantic_spans, "Semantic unpositioned", .{});
    defer alloc.free(semantic_regions);
    try std.testing.expectEqual(@as(usize, 1), semantic_regions.len);
    try std.testing.expectEqual([4]f64{ 10, 18, 60, 28 }, semantic_regions[0].bbox);
    try std.testing.expectEqual([2]u32{ 0, 8 }, semantic_regions[0].span);

    const unaligned_runs = [_]pdf.reader.TextRun{.{
        .text = "FR",
        .x = 100,
        .y = 200,
        .font_size = 12,
        .advance_width = 80,
        .ascent = 9,
        .descent = 3,
        .output_span = null,
    }};

    // "FR" occurs in the canonical text, but this run has no validated
    // alignment and must not borrow that unrelated span.
    const unaligned_regions = try extractPdfTextRegionsFromRunsAlloc(alloc, &unaligned_runs, "FOURTH EDITION FR");
    defer if (unaligned_regions.len > 0) alloc.free(unaligned_regions);
    try std.testing.expectEqual(@as(usize, 0), unaligned_regions.len);
}
test "native text diagnostics distinguish extraction completion and semantic coverage" {
    const analysis = pdf.reader.PageTextAnalysis{
        .text = @constCast("text"),
        .runs = @constCast(&[_]pdf.reader.TextRun{}),
        .outline_fallback = true,
        .has_nontext_visual = true,
        .has_unrendered_annotations = true,
        .diagnostics = .{
            .glyph_mappings = .{ .direct = 4, .unresolved = 1 },
            .actual_text_replacements = 2,
            .outside_page_runs = 3,
            .invisible_runs = 4,
            .unaligned_runs = 1,
            .unsupported_ordering_runs = 5,
            .source_run_count = 9,
            .emitted_run_count = 6,
            .outside_page_spans = 7,
            .invisible_spans = 8,
            .unpositioned_spans = 9,
        },
    };
    const partial = nativeTextDiagnostics(.page, analysis, true);
    try std.testing.expect(partial.extraction_complete);
    try std.testing.expectEqual(@as(usize, 1), partial.glyph_mappings.?.unresolved);
    try std.testing.expectEqual(NativeTextSemanticCoverage.partial, partial.semantic_coverage);
    try std.testing.expect(partial.outline_fallback and partial.has_nontext_visual and partial.has_unrendered_annotations);
    try std.testing.expectEqual(@as(usize, 3), partial.outside_page_runs);
    try std.testing.expectEqual(@as(usize, 7), partial.outside_page_spans);
    try std.testing.expectEqual(@as(usize, 8), partial.invisible_spans);
    try std.testing.expectEqual(@as(usize, 9), partial.unpositioned_spans);
    const failed = nativeTextDiagnostics(.visible, analysis, false);
    try std.testing.expect(!failed.extraction_complete);
    try std.testing.expectEqual(null, failed.glyph_mappings);
    try std.testing.expectEqual(NativeTextSemanticCoverage.unknown, failed.semantic_coverage);
    try std.testing.expectEqual(NativeTextPolicy.visible, failed.policy);
    const text_only = nativeTextDiagnostics(.page, .{
        .text = @constCast("text"),
        .runs = @constCast(&[_]pdf.reader.TextRun{}),
    }, true);
    try std.testing.expectEqual(NativeTextSemanticCoverage.text_only, text_only.semantic_coverage);
    const unresolved_structure = nativeTextDiagnostics(.page, .{
        .text = @constCast("SOURCE"),
        .runs = &.{},
        .diagnostics = .{ .actual_text_incomplete = true },
    }, true);
    try std.testing.expectEqual(NativeTextSemanticCoverage.partial, unresolved_structure.semantic_coverage);
    try std.testing.expect(unresolved_structure.actual_text_incomplete);
    const unpositioned = nativeTextDiagnostics(.page, .{
        .text = @constCast("semantic label"),
        .runs = &.{},
        .diagnostics = .{ .unpositioned_spans = 1 },
    }, true);
    try std.testing.expectEqual(NativeTextSemanticCoverage.partial, unpositioned.semantic_coverage);
}

test "OCR Reader regions align repeated UTF-8 text monotonically and require native pixel geometry" {
    const alloc = std.testing.allocator;
    const text = "écho\nécho\n東京";
    const unit = Unit{
        .unit_id = @constCast("page:000001"),
        .unit_type = @constCast("page"),
        .text = @constCast(text),
        .method = @constCast("ocr_text"),
        .ocr_effective_render_dpi = 72,
        .ocr_rendered_width = 100,
        .ocr_rendered_height = 100,
        .page_bbox = .{ 0.25, -5, 100.25, 95 },
        .page_rotation = 0,
    };
    const reader_regions = [_]OcrReaderRegion{
        .{ .text = "écho", .bbox = .{ 10, 10, 30, 20 }, .coordinate_space = .image_pixels_top_left },
        .{ .text = "écho", .bbox = .{ 10, 30, 30, 40 }, .coordinate_space = .image_pixels_top_left },
        .{ .text = "東京", .bbox = .{ 20, 60, 50, 80 }, .coordinate_space = .image_pixels_top_left },
    };
    const mapped = try mapOcrReaderRegionsAlloc(alloc, text, text.len, &reader_regions, unit);
    defer alloc.free(mapped);
    try std.testing.expectEqual(@as(usize, 3), mapped.len);
    try std.testing.expectEqual([2]u32{ 0, 5 }, mapped[0].span);
    try std.testing.expectEqual([2]u32{ 6, 11 }, mapped[1].span);
    try std.testing.expectEqual([2]u32{ 12, 18 }, mapped[2].span);
    try std.testing.expectEqual([4]f64{ 10.25, 75, 30.25, 85 }, mapped[0].bbox);
    try std.testing.expectEqual([4]f64{ 10.25, 55, 30.25, 65 }, mapped[1].bbox);

    const prefix_only = try mapOcrReaderRegionsAlloc(alloc, text, 11, &reader_regions, unit);
    defer alloc.free(prefix_only);
    try std.testing.expectEqual(@as(usize, 2), prefix_only.len);

    var compatibility = unit;
    compatibility.extraction_warning = @constCast("pdf_render_quality:compatibility_backend:fallback_groups=0:reason=none");
    const unavailable = try mapOcrReaderRegionsAlloc(alloc, text, text.len, &reader_regions, compatibility);
    try std.testing.expectEqual(@as(usize, 0), unavailable.len);
}

test "OCR Reader region mapping is allocation-failure safe" {
    const Runner = struct {
        fn run(alloc: Allocator) !void {
            const unit = Unit{
                .unit_id = @constCast("page:000001"),
                .unit_type = @constCast("page"),
                .text = @constCast("first\nsecond"),
                .method = @constCast("ocr_text"),
                .ocr_effective_render_dpi = 72,
                .ocr_rendered_width = 100,
                .ocr_rendered_height = 100,
                .page_bbox = .{ 0, 0, 100, 100 },
            };
            const regions = [_]OcrReaderRegion{
                .{ .text = "first", .bbox = .{ 10, 10, 40, 20 }, .coordinate_space = .image_pixels_top_left },
                .{ .text = "second", .bbox = .{ 10, 30, 50, 40 }, .coordinate_space = .image_pixels_top_left },
            };
            const mapped = try mapOcrReaderRegionsAlloc(alloc, unit.text, unit.text.len, &regions, unit);
            defer alloc.free(mapped);
            try std.testing.expectEqual(@as(usize, 2), mapped.len);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

fn extractSingleTextUnitAlloc(
    alloc: Allocator,
    bytes: []const u8,
    content_type: []const u8,
    unit_id: []const u8,
    unit_type: []const u8,
    method: []const u8,
    strip_html: bool,
) !Result {
    const text = if (strip_html) try htmlToTextAlloc(alloc, bytes) else try alloc.dupe(u8, bytes);
    var units: std.ArrayListUnmanaged(Unit) = .empty;
    try appendOwnedUnit(alloc, &units, "{s}", .{unit_id}, unit_type, method, text, null);
    errdefer {
        units.items[0].deinit(alloc);
        units.deinit(alloc);
    }
    units.items[0].char_start = 0;
    units.items[0].char_end = std.math.cast(u32, text.len);
    const mime = try alloc.dupe(u8, content_type);
    errdefer alloc.free(mime);
    const route = try alloc.dupe(u8, if (strip_html) "html" else if (std.mem.eql(u8, method, "csv")) "csv" else "text");
    errdefer alloc.free(route);
    return .{ .content_type = mime, .route_type = route, .units = try units.toOwnedSlice(alloc) };
}

fn extractEmailAlloc(
    alloc: Allocator,
    bytes: []const u8,
    content_type: []const u8,
    unit_prefix: []const u8,
) !Result {
    const split = emailHeaderBodySplit(bytes) orelse return try unsupportedResultAlloc(alloc, content_type, "invalid_rfc822_message");
    const headers = bytes[0..split.header_end];
    const body = bytes[split.body_start..];

    var units = std.ArrayListUnmanaged(Unit).empty;
    errdefer {
        for (units.items) |*unit| unit.deinit(alloc);
        units.deinit(alloc);
    }

    if (headers.len > 0) {
        const header_text = try normalizeEmailHeaderTextAlloc(alloc, headers);
        errdefer alloc.free(header_text);
        if (header_text.len > 0) {
            const unit_id = try std.fmt.allocPrint(alloc, "{s}:headers", .{unit_prefix});
            errdefer alloc.free(unit_id);
            try units.append(alloc, .{
                .unit_id = unit_id,
                .unit_type = try alloc.dupe(u8, "email_headers"),
                .text = header_text,
                .method = try alloc.dupe(u8, "email_rfc822"),
                .char_start = 0,
                .char_end = std.math.cast(u32, split.header_end),
            });
        } else {
            alloc.free(header_text);
        }
    }

    try appendEmailBodyUnits(alloc, &units, headers, body, unit_prefix, split.body_start, bytes.len);

    return .{
        .content_type = try alloc.dupe(u8, content_type),
        .route_type = try alloc.dupe(u8, "email"),
        .units = try units.toOwnedSlice(alloc),
    };
}

fn extractDocxAlloc(alloc: Allocator, bytes: []const u8, content_type: []const u8) !Result {
    const document_xml = (try zipEntryDataAlloc(alloc, bytes, "word/document.xml")) orelse return error.MissingDocxDocumentXml;
    defer alloc.free(document_xml);

    var units = std.ArrayListUnmanaged(Unit).empty;
    errdefer {
        for (units.items) |*unit| unit.deinit(alloc);
        units.deinit(alloc);
    }

    var section_index: usize = 1;
    var segment_start: usize = 0;
    var search_start: usize = 0;
    while (findXmlTagStart(document_xml, search_start, "sectPr")) |tag_start| {
        const section_text = try ooxmlXmlTextAlloc(alloc, document_xml[segment_start..tag_start], .word);
        errdefer alloc.free(section_text);
        if (section_text.len > 0) {
            try appendOwnedUnit(alloc, &units, "section:{d:0>6}", .{section_index}, "section", "docx_text", section_text, null);
            section_index += 1;
        } else {
            alloc.free(section_text);
        }
        const tag_end = xmlTagEnd(document_xml, tag_start) orelse tag_start + 1;
        if (findXmlEndTagAfter(document_xml, tag_end, "sectPr")) |end_tag| {
            segment_start = end_tag;
            search_start = end_tag;
        } else {
            segment_start = tag_end;
            search_start = tag_end;
        }
    }

    const section_text = try ooxmlXmlTextAlloc(alloc, document_xml[segment_start..], .word);
    errdefer alloc.free(section_text);
    if (section_text.len > 0) {
        try appendOwnedUnit(alloc, &units, "section:{d:0>6}", .{section_index}, "section", "docx_text", section_text, null);
    } else {
        alloc.free(section_text);
    }

    return .{
        .content_type = try alloc.dupe(u8, content_type),
        .route_type = try alloc.dupe(u8, "docx"),
        .units = try units.toOwnedSlice(alloc),
    };
}

fn extractPptxAlloc(alloc: Allocator, bytes: []const u8, content_type: []const u8) !Result {
    const entries = try zipEntriesAlloc(alloc, bytes);
    defer alloc.free(entries);

    var parts = std.ArrayListUnmanaged(OoxmlPart).empty;
    defer {
        for (parts.items) |*part| part.deinit(alloc);
        parts.deinit(alloc);
    }
    for (entries) |entry| {
        const slide_index = pptxSlideIndex(entry.name) orelse continue;
        const xml = try zipEntryDataFromEntryAlloc(alloc, bytes, entry);
        defer alloc.free(xml);
        const text = try ooxmlXmlTextAlloc(alloc, xml, .presentation);
        errdefer alloc.free(text);
        if (text.len == 0) {
            alloc.free(text);
            continue;
        }
        try parts.append(alloc, .{ .index = slide_index, .text = text });
    }
    stable_sort.sort(OoxmlPart, parts.items, {}, OoxmlPart.lessThan);

    var units = std.ArrayListUnmanaged(Unit).empty;
    errdefer {
        for (units.items) |*unit| unit.deinit(alloc);
        units.deinit(alloc);
    }
    for (parts.items, 1..) |*part, ordinal| {
        const text = part.text;
        part.text = &.{};
        try appendOwnedUnit(alloc, &units, "slide:{d:0>6}", .{ordinal}, "slide", "pptx_text", text, null);
    }

    return .{
        .content_type = try alloc.dupe(u8, content_type),
        .route_type = try alloc.dupe(u8, "pptx"),
        .units = try units.toOwnedSlice(alloc),
    };
}

fn isCsvContent(content_type: []const u8, filename: []const u8, url: []const u8) bool {
    if (contentTypeEquals(content_type, "text/csv")) return true;
    if (!contentTypeIsUnspecified(content_type) and !contentTypeEquals(content_type, "text/plain")) return false;
    return hasExtension(filename, ".csv") or hasExtension(url, ".csv");
}

fn extractCsvAlloc(alloc: Allocator, bytes: []const u8, content_type: []const u8) !Result {
    var params = std.mem.splitScalar(u8, content_type, ';');
    var header = false;
    while (params.next()) |param| {
        if (std.mem.indexOfScalar(u8, param, '=')) |eq| {
            if (std.ascii.eqlIgnoreCase(std.mem.trim(u8, param[0..eq], " "), "header"))
                header = std.ascii.eqlIgnoreCase(std.mem.trim(u8, param[eq + 1 ..], " \""), "present");
        }
    }
    var result = try extractSingleTextUnitAlloc(alloc, bytes, content_type, "document:000001", "document", "csv", false);
    errdefer result.deinit(alloc);
    if (result.units.len != 0) {
        const limit = @import("../artifact_publication.zig").max_payload_bytes;
        result.units[0].tables_json = documents.tabular.csvTablesAlloc(alloc, bytes, header, limit -| bytes.len) catch |err| fallback: {
            const code = switch (err) {
                error.InvalidCsv => "invalid_csv",
                error.CsvCellLimitExceeded => "csv_cell_limit_exceeded",
                error.DocumentOutputTooLarge => "csv_grid_byte_limit_exceeded",
                else => return err,
            };
            result.units[0].extraction_warning = try alloc.dupe(u8, code);
            break :fallback try alloc.dupe(u8, "[]");
        };
    }
    return result;
}

fn readSheetUnit(alloc: Allocator, book: documents.workbook.Reader, index: usize) !Unit {
    var sheet_arena = std.heap.ArenaAllocator.init(alloc);
    defer sheet_arena.deinit();
    const limit = @import("../artifact_publication.zig").max_payload_bytes;
    const sheet = try book.readSheet(sheet_arena.allocator(), index, limit);
    var unit = try ownedUnit(alloc, "sheet:{d:0>6}", .{index + 1}, "sheet", "xlsx_text", try alloc.dupe(u8, sheet.text), sheet.name);
    errdefer unit.deinit(alloc);
    var grid = documents.output.Writer.init(alloc, limit -| sheet.text.len);
    defer grid.deinit();
    var findings: std.ArrayList([]const u8) = .empty;
    defer findings.deinit(alloc);
    try findings.appendSlice(alloc, sheet.findings);
    unit.tables_json = encoded: {
        grid.value(sheet.tables) catch |err| switch (err) {
            error.DocumentOutputTooLarge => {
                try findings.append(alloc, "xlsx_grid_byte_limit_exceeded");
                break :encoded try alloc.dupe(u8, "[]");
            },
            else => return err,
        };
        break :encoded try grid.toOwnedSlice();
    };
    if (findings.items.len > 0) unit.extraction_warning = try std.mem.join(alloc, ", ", findings.items);
    return unit;
}

fn streamXlsx(alloc: Allocator, bytes: []const u8, content_type: []const u8, cancellation: PdfCancellationProbe, sink: UnitSink) !void {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const book = try documents.workbook.Reader.init(arena.allocator(), bytes);
    try sink.on_begin(sink.ptr, .{ .content_type = content_type, .route_type = "xlsx" });
    for (0..book.sheets.len) |index| {
        try cancellation.check();
        var unit = try readSheetUnit(alloc, book, index);
        defer unit.deinit(alloc);
        try sink.on_unit(sink.ptr, &unit);
    }
    try sink.on_end(sink.ptr);
}

fn extractXlsxAlloc(alloc: Allocator, bytes: []const u8, content_type: []const u8) !Result {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const book = try documents.workbook.Reader.init(arena.allocator(), bytes);
    const units = try alloc.alloc(Unit, book.sheets.len);
    var initialized: usize = 0;
    errdefer {
        for (units[0..initialized]) |*unit| unit.deinit(alloc);
        alloc.free(units);
    }
    for (units, 0..) |*unit, index| {
        unit.* = try readSheetUnit(alloc, book, index);
        initialized += 1;
    }
    const mime = try alloc.dupe(u8, content_type);
    errdefer alloc.free(mime);
    return .{ .content_type = mime, .route_type = try alloc.dupe(u8, "xlsx"), .units = units };
}

fn extractZipArchiveAlloc(alloc: Allocator, bytes: []const u8, content_type: []const u8) !Result {
    const entries = try zipEntriesAlloc(alloc, bytes);
    defer alloc.free(entries);
    stable_sort.sort(ZipEntry, entries, {}, zipEntryLessThanName);

    var units = std.ArrayListUnmanaged(Unit).empty;
    errdefer {
        for (units.items) |*unit| unit.deinit(alloc);
        units.deinit(alloc);
    }
    var unit_index: usize = 1;
    for (entries) |entry| {
        if (entry.name.len == 0 or std.mem.endsWith(u8, entry.name, "/")) continue;
        if (!zipEntryNameIsSafe(entry.name)) continue;
        const extracted = zipEntryDataFromEntryAlloc(alloc, bytes, entry) catch |err| switch (err) {
            error.UnsupportedCompressionMethod, error.ZipDecompressSizeMismatch => continue,
            else => return err,
        };
        defer alloc.free(extracted);

        const entry_text = try archiveEntryTextAlloc(alloc, entry.name, extracted);
        errdefer alloc.free(entry_text);
        if (entry_text.len == 0) {
            alloc.free(entry_text);
            continue;
        }
        const method: []const u8 = if (archiveEntryLooksHtml(entry.name, extracted)) "zip_html" else "zip_text";
        try appendOwnedUnit(alloc, &units, "archive:entry:{d:0>6}", .{unit_index}, "archive_entry", method, entry_text, entry.name);
        unit_index += 1;
    }

    return .{
        .content_type = try alloc.dupe(u8, content_type),
        .route_type = try alloc.dupe(u8, "archive"),
        .units = try units.toOwnedSlice(alloc),
    };
}

fn extractConfiguredMediaPlaceholderAlloc(
    alloc: Allocator,
    bytes: []const u8,
    content_type: []const u8,
    route_type: []const u8,
    configured_unit: []const u8,
    default_unit: []const u8,
    method: []const u8,
    extraction_status: []const u8,
) !Result {
    const unit_type = if (configured_unit.len > 0) configured_unit else default_unit;
    const unit_id = try std.fmt.allocPrint(alloc, "{s}:000001", .{unit_type});
    defer alloc.free(unit_id);
    return try extractMediaPlaceholderAlloc(alloc, bytes, content_type, route_type, unit_id, unit_type, method, extraction_status, false, false);
}

fn extractMediaPlaceholderAlloc(
    alloc: Allocator,
    bytes: []const u8,
    content_type: []const u8,
    route_type: []const u8,
    unit_id: []const u8,
    unit_type: []const u8,
    method: []const u8,
    extraction_status: []const u8,
    ocr_used: bool,
    transcript_used: bool,
) !Result {
    var units = try alloc.alloc(Unit, 1);
    errdefer alloc.free(units);
    const sha256 = try sha256HexAlloc(alloc, bytes);
    errdefer alloc.free(sha256);
    units[0] = .{
        .unit_id = try alloc.dupe(u8, unit_id),
        .unit_type = try alloc.dupe(u8, unit_type),
        .text = try alloc.alloc(u8, 0),
        .method = try alloc.dupe(u8, method),
        .extraction_status = try alloc.dupe(u8, extraction_status),
        .source_sha256 = sha256,
        .byte_length = bytes.len,
        .ocr_used = ocr_used,
        .transcript_used = transcript_used,
        .char_start = 0,
        .char_end = 0,
    };
    return .{
        .content_type = try alloc.dupe(u8, content_type),
        .route_type = try alloc.dupe(u8, route_type),
        .units = units,
    };
}

fn appendOwnedUnit(
    alloc: Allocator,
    units: *std.ArrayListUnmanaged(Unit),
    comptime unit_id_fmt: []const u8,
    unit_id_args: anytype,
    unit_type: []const u8,
    method: []const u8,
    text: []u8,
    source_path: ?[]const u8,
) !void {
    var unit = try ownedUnit(alloc, unit_id_fmt, unit_id_args, unit_type, method, text, source_path);
    errdefer unit.deinit(alloc);
    try units.append(alloc, unit);
}

fn ownedUnit(
    alloc: Allocator,
    comptime unit_id_fmt: []const u8,
    unit_id_args: anytype,
    unit_type: []const u8,
    method: []const u8,
    text: []u8,
    source_path: ?[]const u8,
) !Unit {
    errdefer alloc.free(text);
    const unit_id = try std.fmt.allocPrint(alloc, unit_id_fmt, unit_id_args);
    errdefer alloc.free(unit_id);
    const owned_type = try alloc.dupe(u8, unit_type);
    errdefer alloc.free(owned_type);
    const owned_method = try alloc.dupe(u8, method);
    errdefer alloc.free(owned_method);
    const owned_source_path = if (source_path) |path| try alloc.dupe(u8, path) else null;
    errdefer if (owned_source_path) |path| alloc.free(path);
    return .{
        .unit_id = unit_id,
        .unit_type = owned_type,
        .text = text,
        .method = owned_method,
        .source_path = owned_source_path,
    };
}

const ZipEntry = struct {
    name: []const u8,
    compression_method: std.zip.CompressionMethod,
    compressed_size: usize,
    uncompressed_size: usize,
    local_file_header_offset: usize,
};

fn zipEntryLessThanName(_: void, lhs: ZipEntry, rhs: ZipEntry) bool {
    return std.mem.lessThan(u8, lhs.name, rhs.name);
}

fn zipEntryNameIsSafe(name: []const u8) bool {
    if (name.len == 0 or name[0] == '/' or name[0] == '\\') return false;
    var parts = std.mem.splitAny(u8, name, "/\\");
    while (parts.next()) |part| {
        if (part.len == 0) continue;
        if (std.mem.eql(u8, part, ".") or std.mem.eql(u8, part, "..")) return false;
    }
    return true;
}

fn zipEntriesAlloc(alloc: Allocator, bytes: []const u8) ![]ZipEntry {
    const end_pos = std.mem.lastIndexOf(u8, bytes, &std.zip.end_record_sig) orelse return error.ZipNoEndRecord;
    if (end_pos + 22 > bytes.len) return error.ZipTruncated;
    const record_count = std.mem.readInt(u16, bytes[end_pos + 10 ..][0..2], .little);
    const central_directory_size = std.mem.readInt(u32, bytes[end_pos + 12 ..][0..4], .little);
    const central_directory_offset = std.mem.readInt(u32, bytes[end_pos + 16 ..][0..4], .little);
    const comment_len = std.mem.readInt(u16, bytes[end_pos + 20 ..][0..2], .little);
    if (end_pos + 22 + @as(usize, comment_len) > bytes.len) return error.ZipTruncated;
    if (central_directory_offset == std.math.maxInt(u32) or central_directory_size == std.math.maxInt(u32) or record_count == std.math.maxInt(u16)) {
        return error.Zip64Unsupported;
    }
    const cd_start: usize = @intCast(central_directory_offset);
    const cd_size: usize = @intCast(central_directory_size);
    if (cd_start > bytes.len or cd_size > bytes.len - cd_start) return error.ZipTruncated;

    var entries = try alloc.alloc(ZipEntry, record_count);
    var initialized: usize = 0;
    errdefer alloc.free(entries);

    var cursor = cd_start;
    while (initialized < record_count) : (initialized += 1) {
        if (cursor + 46 > cd_start + cd_size or cursor + 46 > bytes.len) return error.ZipTruncated;
        if (!std.mem.eql(u8, bytes[cursor .. cursor + 4], &std.zip.central_file_header_sig)) return error.ZipBadCdOffset;
        const flags = std.mem.readInt(u16, bytes[cursor + 8 ..][0..2], .little);
        if ((flags & 0x0001) != 0) return error.ZipEncryptionUnsupported;
        const compression_method: std.zip.CompressionMethod = @fromBackingInt(@intCast(std.mem.readInt(u16, bytes[cursor + 10 ..][0..2], .little)));
        const compressed_size_u32 = std.mem.readInt(u32, bytes[cursor + 20 ..][0..4], .little);
        const uncompressed_size_u32 = std.mem.readInt(u32, bytes[cursor + 24 ..][0..4], .little);
        const name_len = std.mem.readInt(u16, bytes[cursor + 28 ..][0..2], .little);
        const extra_len = std.mem.readInt(u16, bytes[cursor + 30 ..][0..2], .little);
        const comment_len_entry = std.mem.readInt(u16, bytes[cursor + 32 ..][0..2], .little);
        const local_offset_u32 = std.mem.readInt(u32, bytes[cursor + 42 ..][0..4], .little);
        if (compressed_size_u32 == std.math.maxInt(u32) or uncompressed_size_u32 == std.math.maxInt(u32) or local_offset_u32 == std.math.maxInt(u32)) {
            return error.Zip64Unsupported;
        }
        const name_start = cursor + 46;
        const name_end = name_start + @as(usize, name_len);
        if (name_end > bytes.len) return error.ZipTruncated;
        entries[initialized] = .{
            .name = bytes[name_start..name_end],
            .compression_method = compression_method,
            .compressed_size = @intCast(compressed_size_u32),
            .uncompressed_size = @intCast(uncompressed_size_u32),
            .local_file_header_offset = @intCast(local_offset_u32),
        };
        cursor = name_end + @as(usize, extra_len) + @as(usize, comment_len_entry);
        if (cursor > cd_start + cd_size) return error.ZipTruncated;
    }
    if (cursor != cd_start + cd_size) return error.ZipCdSizeMismatch;
    return entries;
}

fn zipEntryDataAlloc(alloc: Allocator, bytes: []const u8, wanted_name: []const u8) !?[]u8 {
    const entries = try zipEntriesAlloc(alloc, bytes);
    defer alloc.free(entries);
    for (entries) |entry| {
        if (std.mem.eql(u8, entry.name, wanted_name)) {
            return try zipEntryDataFromEntryAlloc(alloc, bytes, entry);
        }
    }
    return null;
}

fn zipEntryDataFromEntryAlloc(alloc: Allocator, bytes: []const u8, entry: ZipEntry) ![]u8 {
    const offset = entry.local_file_header_offset;
    if (offset + 30 > bytes.len) return error.ZipTruncated;
    if (!std.mem.eql(u8, bytes[offset .. offset + 4], &std.zip.local_file_header_sig)) return error.ZipBadFileOffset;
    const name_len = std.mem.readInt(u16, bytes[offset + 26 ..][0..2], .little);
    const extra_len = std.mem.readInt(u16, bytes[offset + 28 ..][0..2], .little);
    const data_start = offset + 30 + @as(usize, name_len) + @as(usize, extra_len);
    if (data_start > bytes.len or entry.compressed_size > bytes.len - data_start) return error.ZipTruncated;
    const compressed = bytes[data_start .. data_start + entry.compressed_size];
    return switch (entry.compression_method) {
        .store => try alloc.dupe(u8, compressed),
        .deflate => try inflateRawAlloc(alloc, compressed, entry.uncompressed_size),
        else => error.UnsupportedCompressionMethod,
    };
}

fn inflateRawAlloc(alloc: Allocator, compressed: []const u8, expected_size: usize) ![]u8 {
    var in: std.Io.Reader = .fixed(compressed);
    var out: std.Io.Writer.Allocating = .init(alloc);
    defer out.deinit();
    var flate_buffer: [std.compress.flate.max_window_len]u8 = undefined;
    var decompress: std.compress.flate.Decompress = .init(&in, .raw, &flate_buffer);
    _ = try decompress.reader.streamRemaining(&out.writer);
    const inflated = try out.toOwnedSlice();
    errdefer alloc.free(inflated);
    if (inflated.len != expected_size) return error.ZipDecompressSizeMismatch;
    return inflated;
}

fn archiveEntryTextAlloc(alloc: Allocator, name: []const u8, bytes: []const u8) ![]u8 {
    if (archiveEntryLooksHtml(name, bytes)) return try htmlToTextAlloc(alloc, bytes);
    if (!archiveEntryLooksText(name, bytes)) return try alloc.alloc(u8, 0);
    return try alloc.dupe(u8, bytes);
}

fn archiveEntryLooksHtml(name: []const u8, bytes: []const u8) bool {
    return hasExtension(name, ".html") or hasExtension(name, ".htm") or looksLikeHtml(bytes);
}

fn archiveEntryLooksText(name: []const u8, bytes: []const u8) bool {
    if (hasExtension(name, ".txt") or
        hasExtension(name, ".md") or
        hasExtension(name, ".markdown") or
        hasExtension(name, ".csv") or
        hasExtension(name, ".json") or
        hasExtension(name, ".jsonl") or
        hasExtension(name, ".xml") or
        hasExtension(name, ".log"))
    {
        return looksLikePlainText(bytes);
    }
    return looksLikePlainText(bytes);
}

const OoxmlTextMode = enum {
    word,
    presentation,
};

fn ooxmlXmlTextAlloc(alloc: Allocator, xml: []const u8, mode: OoxmlTextMode) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    var in_text = false;
    var cursor: usize = 0;
    while (cursor < xml.len) {
        const tag_start = std.mem.indexOfScalarPos(u8, xml, cursor, '<') orelse {
            if (in_text) try appendXmlDecodedText(alloc, &out, xml[cursor..]);
            break;
        };
        if (in_text and tag_start > cursor) try appendXmlDecodedText(alloc, &out, xml[cursor..tag_start]);
        const tag_end_pos = xmlTagEnd(xml, tag_start) orelse break;
        const tag = xml[tag_start + 1 .. tag_end_pos - 1];
        const local = xmlTagLocalName(tag) orelse {
            cursor = tag_end_pos;
            continue;
        };
        const is_end = xmlTagIsEnd(tag);
        const is_self_closing = xmlTagIsSelfClosing(tag);
        if (std.mem.eql(u8, local, "t")) {
            if (is_end) {
                in_text = false;
            } else if (!is_self_closing) {
                in_text = true;
            }
        } else if (mode == .word and !is_end and (std.mem.eql(u8, local, "tab") or std.mem.eql(u8, local, "br"))) {
            try appendOoxmlSeparator(alloc, &out, if (std.mem.eql(u8, local, "tab")) '\t' else '\n');
        } else if ((mode == .word or mode == .presentation) and is_end and std.mem.eql(u8, local, "p")) {
            try appendOoxmlSeparator(alloc, &out, '\n');
        }
        cursor = tag_end_pos;
    }
    trimTrailingAsciiWhitespace(&out);
    return try out.toOwnedSlice(alloc);
}

fn appendXmlDecodedText(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), text: []const u8) !void {
    var i: usize = 0;
    while (i < text.len) {
        if (text[i] != '&') {
            try out.append(alloc, text[i]);
            i += 1;
            continue;
        }
        const semi_offset = std.mem.indexOfScalar(u8, text[i..], ';') orelse {
            try out.append(alloc, text[i]);
            i += 1;
            continue;
        };
        const entity = text[i + 1 .. i + semi_offset];
        if (std.mem.eql(u8, entity, "amp")) {
            try out.append(alloc, '&');
        } else if (std.mem.eql(u8, entity, "lt")) {
            try out.append(alloc, '<');
        } else if (std.mem.eql(u8, entity, "gt")) {
            try out.append(alloc, '>');
        } else if (std.mem.eql(u8, entity, "quot")) {
            try out.append(alloc, '"');
        } else if (std.mem.eql(u8, entity, "apos")) {
            try out.append(alloc, '\'');
        } else if (entity.len > 1 and entity[0] == '#') {
            const codepoint = if (entity.len > 2 and (entity[1] == 'x' or entity[1] == 'X'))
                std.fmt.parseInt(u21, entity[2..], 16) catch null
            else
                std.fmt.parseInt(u21, entity[1..], 10) catch null;
            if (codepoint) |cp| {
                var buf: [4]u8 = undefined;
                const len = try std.unicode.utf8Encode(cp, &buf);
                try out.appendSlice(alloc, buf[0..len]);
            } else {
                try out.appendSlice(alloc, text[i .. i + semi_offset + 1]);
            }
        } else {
            try out.appendSlice(alloc, text[i .. i + semi_offset + 1]);
        }
        i += semi_offset + 1;
    }
}

fn appendOoxmlSeparator(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), sep: u8) !void {
    if (out.items.len == 0) return;
    const last = out.items[out.items.len - 1];
    if (last == sep) return;
    if (sep == '\n' and (last == ' ' or last == '\t')) trimTrailingHorizontalWhitespace(out);
    try out.append(alloc, sep);
}

fn trimTrailingAsciiWhitespace(out: *std.ArrayListUnmanaged(u8)) void {
    while (out.items.len > 0 and std.ascii.isWhitespace(out.items[out.items.len - 1])) {
        _ = out.pop();
    }
}

fn trimTrailingHorizontalWhitespace(out: *std.ArrayListUnmanaged(u8)) void {
    while (out.items.len > 0 and (out.items[out.items.len - 1] == ' ' or out.items[out.items.len - 1] == '\t')) {
        _ = out.pop();
    }
}

fn findXmlTagStart(xml: []const u8, start: usize, local_name: []const u8) ?usize {
    var cursor = start;
    while (std.mem.indexOfScalarPos(u8, xml, cursor, '<')) |pos| {
        const tag_end_pos = xmlTagEnd(xml, pos) orelse return null;
        const tag = xml[pos + 1 .. tag_end_pos - 1];
        if (!xmlTagIsEnd(tag)) {
            if (xmlTagLocalName(tag)) |local| {
                if (std.mem.eql(u8, local, local_name)) return pos;
            }
        }
        cursor = tag_end_pos;
    }
    return null;
}

fn findXmlEndTagAfter(xml: []const u8, start: usize, local_name: []const u8) ?usize {
    var cursor = start;
    while (std.mem.indexOfScalarPos(u8, xml, cursor, '<')) |pos| {
        const tag_end_pos = xmlTagEnd(xml, pos) orelse return null;
        const tag = xml[pos + 1 .. tag_end_pos - 1];
        if (xmlTagIsEnd(tag)) {
            if (xmlTagLocalName(tag)) |local| {
                if (std.mem.eql(u8, local, local_name)) return tag_end_pos;
            }
        }
        cursor = tag_end_pos;
    }
    return null;
}

fn xmlTagEnd(xml: []const u8, tag_start: usize) ?usize {
    const offset = std.mem.indexOfScalarPos(u8, xml, tag_start, '>') orelse return null;
    return offset + 1;
}

fn xmlTagIsEnd(tag: []const u8) bool {
    const trimmed = std.mem.trim(u8, tag, " \t\r\n");
    return trimmed.len > 0 and trimmed[0] == '/';
}

fn xmlTagIsSelfClosing(tag: []const u8) bool {
    const trimmed = std.mem.trim(u8, tag, " \t\r\n");
    return trimmed.len > 0 and trimmed[trimmed.len - 1] == '/';
}

fn xmlTagLocalName(tag: []const u8) ?[]const u8 {
    var trimmed = std.mem.trim(u8, tag, " \t\r\n");
    if (trimmed.len == 0) return null;
    if (trimmed[0] == '/' or trimmed[0] == '?' or trimmed[0] == '!') {
        trimmed = std.mem.trim(u8, trimmed[1..], " \t\r\n");
    }
    if (trimmed.len == 0) return null;
    const name_end = std.mem.indexOfAny(u8, trimmed, " \t\r\n/") orelse trimmed.len;
    const qname = trimmed[0..name_end];
    const colon = std.mem.lastIndexOfScalar(u8, qname, ':') orelse return qname;
    return qname[colon + 1 ..];
}

const OoxmlPart = struct {
    index: usize,
    text: []u8,

    pub fn deinit(self: *OoxmlPart, alloc: Allocator) void {
        if (self.text.len > 0) alloc.free(self.text);
        self.* = undefined;
    }

    fn lessThan(_: void, lhs: OoxmlPart, rhs: OoxmlPart) bool {
        return lhs.index < rhs.index;
    }
};

fn pptxSlideIndex(name: []const u8) ?usize {
    if (!std.mem.startsWith(u8, name, "ppt/slides/slide") or !std.mem.endsWith(u8, name, ".xml")) return null;
    const start = "ppt/slides/slide".len;
    return std.fmt.parseInt(usize, name[start .. name.len - ".xml".len], 10) catch null;
}

fn xmlTagHasAttrValue(tag: []const u8, attr_name: []const u8, expected: []const u8) bool {
    var cursor: usize = 0;
    while (std.mem.indexOfScalarPos(u8, tag, cursor, '=')) |eq| {
        const name_start = blk: {
            var pos = eq;
            while (pos > 0 and !std.ascii.isWhitespace(tag[pos - 1])) pos -= 1;
            break :blk pos;
        };
        const name = xmlLocalName(std.mem.trim(u8, tag[name_start..eq], " \t\r\n"));
        var value_start = eq + 1;
        while (value_start < tag.len and std.ascii.isWhitespace(tag[value_start])) value_start += 1;
        if (value_start >= tag.len or (tag[value_start] != '"' and tag[value_start] != '\'')) {
            cursor = eq + 1;
            continue;
        }
        const quote = tag[value_start];
        const value_body_start = value_start + 1;
        const value_end_offset = std.mem.indexOfScalar(u8, tag[value_body_start..], quote) orelse return false;
        const value = tag[value_body_start .. value_body_start + value_end_offset];
        if (std.mem.eql(u8, name, attr_name) and std.mem.eql(u8, value, expected)) return true;
        cursor = value_body_start + value_end_offset + 1;
    }
    return false;
}

fn xmlLocalName(qname: []const u8) []const u8 {
    const colon = std.mem.lastIndexOfScalar(u8, qname, ':') orelse return qname;
    return qname[colon + 1 ..];
}

const EmailHeaderBodySplit = struct {
    header_end: usize,
    body_start: usize,
};

fn emailHeaderBodySplit(bytes: []const u8) ?EmailHeaderBodySplit {
    if (std.mem.indexOf(u8, bytes, "\r\n\r\n")) |pos| {
        if (!looksLikeEmailHeaders(bytes[0..pos])) return null;
        return .{ .header_end = pos, .body_start = pos + 4 };
    }
    if (std.mem.indexOf(u8, bytes, "\n\n")) |pos| {
        if (!looksLikeEmailHeaders(bytes[0..pos])) return null;
        return .{ .header_end = pos, .body_start = pos + 2 };
    }
    return null;
}

fn looksLikeEmailHeaders(headers: []const u8) bool {
    var lines = std.mem.splitScalar(u8, headers, '\n');
    while (lines.next()) |raw_line| {
        const line = trimTrailingCarriageReturn(raw_line);
        if (line.len == 0) continue;
        if (line[0] == ' ' or line[0] == '\t') continue;
        if (std.mem.indexOfScalar(u8, line, ':') != null) return true;
    }
    return false;
}

fn normalizeEmailHeaderTextAlloc(alloc: Allocator, headers: []const u8) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    var lines = std.mem.splitScalar(u8, headers, '\n');
    var first = true;
    while (lines.next()) |raw_line| {
        const line = trimTrailingCarriageReturn(raw_line);
        if (line.len == 0) continue;
        if (line[0] == ' ' or line[0] == '\t') {
            try out.append(alloc, ' ');
            try out.appendSlice(alloc, std.mem.trim(u8, line, " \t"));
            continue;
        }
        if (!first) try out.append(alloc, '\n');
        first = false;
        try out.appendSlice(alloc, line);
    }
    return try out.toOwnedSlice(alloc);
}

fn appendEmailBodyUnits(
    alloc: Allocator,
    units: *std.ArrayListUnmanaged(Unit),
    headers: []const u8,
    body: []const u8,
    unit_prefix: []const u8,
    body_start: usize,
    message_len: usize,
) !void {
    if (try emailMultipartBoundaryAlloc(alloc, headers)) |boundary| {
        defer alloc.free(boundary);
        const appended = try appendEmailMultipartTextUnits(alloc, units, body, unit_prefix, body_start, boundary);
        if (appended > 0) return;
    }

    const body_text = try emailBodyTextAlloc(alloc, headers, body, false);
    errdefer alloc.free(body_text);
    if (body_text.len > 0) {
        const unit_id = try std.fmt.allocPrint(alloc, "{s}:body", .{unit_prefix});
        errdefer alloc.free(unit_id);
        try units.append(alloc, .{
            .unit_id = unit_id,
            .unit_type = try alloc.dupe(u8, "email_body"),
            .text = body_text,
            .method = try alloc.dupe(u8, "email_rfc822"),
            .char_start = std.math.cast(u32, body_start),
            .char_end = std.math.cast(u32, message_len),
        });
    } else {
        alloc.free(body_text);
    }
}

fn appendEmailMultipartTextUnits(
    alloc: Allocator,
    units: *std.ArrayListUnmanaged(Unit),
    body: []const u8,
    unit_prefix: []const u8,
    body_start: usize,
    boundary: []const u8,
) !usize {
    if (boundary.len == 0) return 0;
    var appended: usize = 0;
    var in_part = false;
    var part_start: usize = 0;
    var cursor: usize = 0;
    while (nextEmailLine(body, cursor)) |line| {
        if (emailBoundaryLineKind(line.text, boundary)) |kind| {
            if (in_part and line.start >= part_start) {
                if (try appendEmailMultipartTextPartUnit(alloc, units, body[part_start..line.start], unit_prefix, body_start + part_start, appended + 1)) {
                    appended += 1;
                }
            }
            if (kind == .closing) break;
            in_part = true;
            part_start = line.next;
        }
        cursor = line.next;
    }
    return appended;
}

const EmailLine = struct {
    start: usize,
    next: usize,
    text: []const u8,
};

fn nextEmailLine(bytes: []const u8, start: usize) ?EmailLine {
    if (start >= bytes.len) return null;
    const newline_offset = std.mem.indexOfScalar(u8, bytes[start..], '\n');
    const raw_end = if (newline_offset) |offset| start + offset else bytes.len;
    const next = if (newline_offset != null) raw_end + 1 else bytes.len;
    return .{
        .start = start,
        .next = next,
        .text = trimTrailingCarriageReturn(bytes[start..raw_end]),
    };
}

const EmailBoundaryLineKind = enum {
    part,
    closing,
};

fn emailBoundaryLineKind(line: []const u8, boundary: []const u8) ?EmailBoundaryLineKind {
    if (line.len < boundary.len + 2) return null;
    if (line[0] != '-' or line[1] != '-') return null;
    if (!std.mem.eql(u8, line[2 .. 2 + boundary.len], boundary)) return null;
    const suffix = line[2 + boundary.len ..];
    if (suffix.len == 0) return .part;
    if (std.mem.eql(u8, suffix, "--")) return .closing;
    return null;
}

fn appendEmailMultipartTextPartUnit(
    alloc: Allocator,
    units: *std.ArrayListUnmanaged(Unit),
    part: []const u8,
    unit_prefix: []const u8,
    part_message_start: usize,
    part_index: usize,
) !bool {
    const split = emailHeaderBodySplit(part) orelse return false;
    const part_headers = part[0..split.header_end];
    const part_body = part[split.body_start..];
    const part_content_type = emailHeaderValue(part_headers, "content-type") orelse "text/plain";
    const part_content_base = contentTypeBase(part_content_type);
    const strip_html = std.ascii.eqlIgnoreCase(part_content_base, "text/html");
    if (!strip_html and !std.ascii.eqlIgnoreCase(part_content_base, "text/plain")) return false;

    const part_text = try emailBodyTextAlloc(alloc, part_headers, part_body, strip_html);
    errdefer alloc.free(part_text);
    if (part_text.len == 0) {
        alloc.free(part_text);
        return false;
    }

    const unit_id = try std.fmt.allocPrint(alloc, "{s}:part:{d:0>6}", .{ unit_prefix, part_index });
    errdefer alloc.free(unit_id);
    try units.append(alloc, .{
        .unit_id = unit_id,
        .unit_type = try alloc.dupe(u8, "email_part"),
        .text = part_text,
        .method = try alloc.dupe(u8, if (strip_html) "email_html" else "email_text"),
        .char_start = std.math.cast(u32, part_message_start + split.body_start),
        .char_end = std.math.cast(u32, part_message_start + part.len),
    });
    return true;
}

fn emailBodyTextAlloc(alloc: Allocator, headers: []const u8, body: []const u8, strip_html: bool) ![]u8 {
    const encoding = emailHeaderValue(headers, "content-transfer-encoding") orelse "";
    const decoded = if (std.ascii.eqlIgnoreCase(encoding, "base64"))
        decodeBase64BodyAlloc(alloc, body) catch try alloc.dupe(u8, body)
    else if (std.ascii.eqlIgnoreCase(encoding, "quoted-printable"))
        try decodeQuotedPrintableAlloc(alloc, body)
    else
        try alloc.dupe(u8, body);
    errdefer alloc.free(decoded);
    if (!strip_html) return decoded;
    const text = try htmlToTextAlloc(alloc, decoded);
    alloc.free(decoded);
    return text;
}

fn emailHeaderValue(headers: []const u8, name_lower: []const u8) ?[]const u8 {
    var lines = std.mem.splitScalar(u8, headers, '\n');
    while (lines.next()) |raw_line| {
        const line = trimTrailingCarriageReturn(raw_line);
        const colon = std.mem.indexOfScalar(u8, line, ':') orelse continue;
        const name = std.mem.trim(u8, line[0..colon], " \t");
        if (!std.ascii.eqlIgnoreCase(name, name_lower)) continue;
        return std.mem.trim(u8, line[colon + 1 ..], " \t");
    }
    return null;
}

fn emailMultipartBoundaryAlloc(alloc: Allocator, headers: []const u8) !?[]u8 {
    const content_type = emailHeaderValue(headers, "content-type") orelse return null;
    if (!contentTypeStartsWith(content_type, "multipart/")) return null;
    const boundary = contentTypeParameter(content_type, "boundary") orelse return null;
    return try alloc.dupe(u8, boundary);
}

fn contentTypeParameter(content_type: []const u8, name_lower: []const u8) ?[]const u8 {
    var parts = std.mem.splitScalar(u8, content_type, ';');
    _ = parts.next();
    while (parts.next()) |part| {
        const trimmed = std.mem.trim(u8, part, " \t\r\n");
        const eq = std.mem.indexOfScalar(u8, trimmed, '=') orelse continue;
        const name = std.mem.trim(u8, trimmed[0..eq], " \t");
        if (!std.ascii.eqlIgnoreCase(name, name_lower)) continue;
        var value = std.mem.trim(u8, trimmed[eq + 1 ..], " \t");
        if (value.len >= 2 and value[0] == '"' and value[value.len - 1] == '"') {
            value = value[1 .. value.len - 1];
        }
        return value;
    }
    return null;
}

fn trimTrailingCarriageReturn(line: []const u8) []const u8 {
    if (line.len > 0 and line[line.len - 1] == '\r') return line[0 .. line.len - 1];
    return line;
}

fn decodeBase64BodyAlloc(alloc: Allocator, body: []const u8) ![]u8 {
    var compact = std.ArrayListUnmanaged(u8).empty;
    defer compact.deinit(alloc);
    for (body) |byte| {
        if (std.ascii.isWhitespace(byte)) continue;
        try compact.append(alloc, byte);
    }
    const decoded_len = try std.base64.standard.Decoder.calcSizeForSlice(compact.items);
    const decoded = try alloc.alloc(u8, decoded_len);
    errdefer alloc.free(decoded);
    try std.base64.standard.Decoder.decode(decoded, compact.items);
    return decoded;
}

fn decodeQuotedPrintableAlloc(alloc: Allocator, body: []const u8) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    var i: usize = 0;
    while (i < body.len) {
        if (body[i] != '=') {
            try out.append(alloc, body[i]);
            i += 1;
            continue;
        }
        if (i + 1 < body.len and body[i + 1] == '\n') {
            i += 2;
            continue;
        }
        if (i + 2 < body.len and body[i + 1] == '\r' and body[i + 2] == '\n') {
            i += 3;
            continue;
        }
        if (i + 2 < body.len) {
            const hi = std.fmt.charToDigit(body[i + 1], 16) catch null;
            const lo = std.fmt.charToDigit(body[i + 2], 16) catch null;
            if (hi != null and lo != null) {
                try out.append(alloc, @as(u8, @intCast(hi.? * 16 + lo.?)));
                i += 3;
                continue;
            }
        }
        try out.append(alloc, body[i]);
        i += 1;
    }
    return try out.toOwnedSlice(alloc);
}

fn htmlToTextAlloc(alloc: Allocator, bytes: []const u8) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    var in_tag = false;
    var last_was_space = true;
    for (bytes) |c| {
        if (c == '<') {
            in_tag = true;
            if (!last_was_space) {
                try out.append(alloc, ' ');
                last_was_space = true;
            }
            continue;
        }
        if (c == '>') {
            in_tag = false;
            continue;
        }
        if (in_tag) continue;
        if (std.ascii.isWhitespace(c)) {
            if (!last_was_space) {
                try out.append(alloc, ' ');
                last_was_space = true;
            }
            continue;
        }
        try out.append(alloc, c);
        last_was_space = false;
    }
    while (out.items.len > 0 and std.ascii.isWhitespace(out.items[out.items.len - 1])) {
        _ = out.pop();
    }
    return try out.toOwnedSlice(alloc);
}

fn isPdfContent(content_type: []const u8, filename: []const u8, source_url: []const u8, bytes: []const u8) bool {
    if (contentTypeEquals(content_type, "application/pdf")) return true;
    if (hasExtension(filename, ".pdf") or hasExtension(source_url, ".pdf")) return true;
    return std.mem.startsWith(u8, bytes, "%PDF-");
}

fn isHtmlContent(content_type: []const u8, filename: []const u8, source_url: []const u8, bytes: []const u8) bool {
    if (contentTypeEquals(content_type, "text/html")) return true;
    if (hasExtension(filename, ".html") or hasExtension(filename, ".htm") or
        hasExtension(source_url, ".html") or hasExtension(source_url, ".htm"))
    {
        return true;
    }
    return looksLikeHtml(bytes);
}

fn isEmailContent(content_type: []const u8, filename: []const u8, source_url: []const u8, bytes: []const u8) bool {
    if (contentTypeEquals(content_type, "message/rfc822")) return true;
    if (hasExtension(filename, ".eml") or hasExtension(source_url, ".eml")) return true;
    return contentTypeIsUnspecified(content_type) and emailHeaderBodySplit(bytes) != null;
}

fn isImageContent(content_type: []const u8, filename: []const u8, source_url: []const u8, bytes: []const u8) bool {
    if (contentTypeStartsWith(content_type, "image/")) return true;
    if (hasExtension(filename, ".png") or hasExtension(source_url, ".png") or
        hasExtension(filename, ".jpg") or hasExtension(source_url, ".jpg") or
        hasExtension(filename, ".jpeg") or hasExtension(source_url, ".jpeg") or
        hasExtension(filename, ".gif") or hasExtension(source_url, ".gif") or
        hasExtension(filename, ".webp") or hasExtension(source_url, ".webp") or
        hasExtension(filename, ".tif") or hasExtension(source_url, ".tif") or
        hasExtension(filename, ".tiff") or hasExtension(source_url, ".tiff") or
        hasExtension(filename, ".bmp") or hasExtension(source_url, ".bmp"))
    {
        return true;
    }
    const image = @import("antfly_image");
    return switch (image.detectFormat(bytes)) {
        .png, .jpeg, .gif, .webp, .tiff => true,
        // BMP's two ASCII signature bytes also occur at the start of plain text.
        .bmp => if (image.inspectEncoded(bytes)) |_| true else |_| false,
        else => false,
    };
}

/// Whether a source is something the transcription route can decode.
///
/// Recordings do not always arrive labelled `audio/*`: a browser recorder,
/// Zoom or OBS writes WebM/Matroska that a server serves as `video/webm`,
/// and a phone or screen recording arrives as MP4/QuickTime. Those carry an
/// audio track the decoder reads, so they take the audio route; a container
/// with no audio track fails there rather than being filed as an
/// unsupported document.
fn isAudioContent(content_type: []const u8, filename: []const u8, source_url: []const u8, bytes: []const u8) bool {
    if (contentTypeStartsWith(content_type, "audio/")) return true;
    // Containers that carry an audio track, whichever way they are labelled.
    if (contentTypeEquals(content_type, "video/webm") or
        contentTypeEquals(content_type, "video/x-matroska") or
        contentTypeEquals(content_type, "video/mp4") or
        contentTypeEquals(content_type, "video/quicktime") or
        contentTypeEquals(content_type, "application/ogg") or
        contentTypeEquals(content_type, "application/x-matroska"))
    {
        return true;
    }
    const media_extensions = [_][]const u8{
        ".mp3", ".wav",  ".m4a",  ".m4b",  ".aac",  ".ogg",
        ".oga", ".opus", ".flac", ".aif",  ".aiff", ".aifc",
        ".caf", ".au",   ".snd",  ".webm", ".weba", ".mkv",
        ".mka", ".mp4",  ".m4v",  ".mov",
    };
    for (media_extensions) |extension| {
        if (hasExtension(filename, extension) or hasExtension(source_url, extension)) return true;
    }
    if (std.mem.startsWith(u8, bytes, "ID3") or
        std.mem.startsWith(u8, bytes, "OggS") or
        std.mem.startsWith(u8, bytes, "fLaC") or
        // EBML: WebM and Matroska.
        std.mem.startsWith(u8, bytes, "\x1a\x45\xdf\xa3"))
    {
        return true;
    }
    if (bytes.len >= 12) {
        // RIFF/WAVE, ISO base media (MP4, M4A, MOV), AIFF and CAF.
        if (std.mem.startsWith(u8, bytes, "RIFF") and std.mem.eql(u8, bytes[8..12], "WAVE")) return true;
        if (std.mem.eql(u8, bytes[4..8], "ftyp")) return true;
        if (std.mem.startsWith(u8, bytes, "FORM") and
            (std.mem.eql(u8, bytes[8..12], "AIFF") or std.mem.eql(u8, bytes[8..12], "AIFC"))) return true;
        if (std.mem.startsWith(u8, bytes, "caff")) return true;
        if (std.mem.startsWith(u8, bytes, ".snd")) return true;
    }
    return false;
}

fn isDocxContent(content_type: []const u8, filename: []const u8, source_url: []const u8) bool {
    if (contentTypeEquals(content_type, "application/vnd.openxmlformats-officedocument.wordprocessingml.document")) return true;
    return hasExtension(filename, ".docx") or hasExtension(source_url, ".docx");
}

fn isPptxContent(content_type: []const u8, filename: []const u8, source_url: []const u8) bool {
    if (contentTypeEquals(content_type, "application/vnd.openxmlformats-officedocument.presentationml.presentation")) return true;
    return hasExtension(filename, ".pptx") or hasExtension(source_url, ".pptx");
}

fn isXlsxContent(content_type: []const u8, filename: []const u8, source_url: []const u8) bool {
    if (contentTypeEquals(content_type, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")) return true;
    return hasExtension(filename, ".xlsx") or hasExtension(source_url, ".xlsx");
}

fn isZipArchiveContent(content_type: []const u8, filename: []const u8, source_url: []const u8) bool {
    if (contentTypeEquals(content_type, "application/zip")) return true;
    if (contentTypeEquals(content_type, "application/x-zip-compressed")) return true;
    if (contentTypeEquals(content_type, "multipart/x-zip")) return true;
    return hasExtension(filename, ".zip") or hasExtension(source_url, ".zip");
}

fn isTextContent(content_type: []const u8, filename: []const u8, source_url: []const u8, bytes: []const u8) bool {
    if (contentTypeStartsWith(content_type, "text/")) return true;
    if (contentTypeEquals(content_type, "application/json")) return true;
    if (hasExtension(filename, ".txt") or hasExtension(source_url, ".txt") or
        hasExtension(filename, ".json") or hasExtension(source_url, ".json") or
        hasExtension(filename, ".csv") or hasExtension(source_url, ".csv"))
    {
        return true;
    }
    return contentTypeIsUnspecified(content_type) and looksLikePlainText(bytes);
}

fn looksLikeHtml(bytes: []const u8) bool {
    const trimmed = std.mem.trim(u8, bytes, " \t\r\n");
    if (trimmed.len == 0 or trimmed[0] != '<') return false;
    return startsWithIgnoreCase(trimmed, "<!doctype html") or
        startsWithIgnoreCase(trimmed, "<html") or
        startsWithIgnoreCase(trimmed, "<head") or
        startsWithIgnoreCase(trimmed, "<body") or
        startsWithIgnoreCase(trimmed, "<title") or
        startsWithIgnoreCase(trimmed, "<meta");
}

pub fn contentTypeIsUnspecified(content_type: []const u8) bool {
    const base = contentTypeBase(content_type);
    return base.len == 0 or
        std.ascii.eqlIgnoreCase(base, "application/octet-stream") or
        std.ascii.eqlIgnoreCase(base, "binary/octet-stream") or
        std.ascii.eqlIgnoreCase(base, "application/x-unknown-content-type");
}

fn looksLikePlainText(bytes: []const u8) bool {
    if (bytes.len == 0) return false;
    _ = std.unicode.utf8CountCodepoints(bytes) catch return false;
    var printable: usize = 0;
    for (bytes) |byte| {
        if (byte == 0) return false;
        if (byte == '\n' or byte == '\r' or byte == '\t') continue;
        if (byte < 0x20) return false;
        printable += 1;
    }
    return printable > 0;
}

fn startsWithIgnoreCase(value: []const u8, prefix: []const u8) bool {
    if (value.len < prefix.len) return false;
    return std.ascii.eqlIgnoreCase(value[0..prefix.len], prefix);
}

fn hasExtension(value: []const u8, extension: []const u8) bool {
    const cleaned = trimUrlSuffix(value);
    if (cleaned.len < extension.len) return false;
    return std.ascii.eqlIgnoreCase(cleaned[cleaned.len - extension.len ..], extension);
}

fn hasConfiguredExtension(value: []const u8, extension: []const u8) bool {
    if (extension.len == 0) return false;
    if (extension[0] == '.') return hasExtension(value, extension);
    const cleaned = trimUrlSuffix(value);
    if (cleaned.len < extension.len) return false;
    if (!std.ascii.eqlIgnoreCase(cleaned[cleaned.len - extension.len ..], extension)) return false;
    if (cleaned.len == extension.len) return true;
    return cleaned[cleaned.len - extension.len - 1] == '.';
}

fn trimUrlSuffix(value: []const u8) []const u8 {
    var end = value.len;
    if (std.mem.indexOfScalar(u8, value, '?')) |pos| end = @min(end, pos);
    if (std.mem.indexOfScalar(u8, value, '#')) |pos| end = @min(end, pos);
    return value[0..end];
}

fn contentTypeBase(content_type: []const u8) []const u8 {
    const end = std.mem.indexOfScalar(u8, content_type, ';') orelse content_type.len;
    return std.mem.trim(u8, content_type[0..end], " \t\r\n");
}

fn contentTypeEquals(content_type: []const u8, expected: []const u8) bool {
    return std.ascii.eqlIgnoreCase(contentTypeBase(content_type), expected);
}

fn contentTypeStartsWith(content_type: []const u8, prefix: []const u8) bool {
    const base = contentTypeBase(content_type);
    if (base.len < prefix.len) return false;
    return std.ascii.eqlIgnoreCase(base[0..prefix.len], prefix);
}

const TestDownloadedContent = struct {
    content_type: []u8,
    data: []u8,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.content_type);
        alloc.free(self.data);
    }
};

const TestZipEntry = struct {
    name: []const u8,
    data: []const u8,
};

fn buildStoredZipAlloc(alloc: Allocator, entries: []const TestZipEntry) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    var central = std.ArrayListUnmanaged(u8).empty;
    defer central.deinit(alloc);

    for (entries) |entry| {
        const offset = out.items.len;
        const crc = Crc32.hash(entry.data);
        try appendZipLe32(alloc, &out, 0x04034b50);
        try appendZipLe16(alloc, &out, 20);
        try appendZipLe16(alloc, &out, 0);
        try appendZipLe16(alloc, &out, 0);
        try appendZipLe16(alloc, &out, 0);
        try appendZipLe16(alloc, &out, 0);
        try appendZipLe32(alloc, &out, crc);
        try appendZipLe32(alloc, &out, @intCast(entry.data.len));
        try appendZipLe32(alloc, &out, @intCast(entry.data.len));
        try appendZipLe16(alloc, &out, @intCast(entry.name.len));
        try appendZipLe16(alloc, &out, 0);
        try out.appendSlice(alloc, entry.name);
        try out.appendSlice(alloc, entry.data);

        try appendZipLe32(alloc, &central, 0x02014b50);
        try appendZipLe16(alloc, &central, 20);
        try appendZipLe16(alloc, &central, 20);
        try appendZipLe16(alloc, &central, 0);
        try appendZipLe16(alloc, &central, 0);
        try appendZipLe16(alloc, &central, 0);
        try appendZipLe16(alloc, &central, 0);
        try appendZipLe32(alloc, &central, crc);
        try appendZipLe32(alloc, &central, @intCast(entry.data.len));
        try appendZipLe32(alloc, &central, @intCast(entry.data.len));
        try appendZipLe16(alloc, &central, @intCast(entry.name.len));
        try appendZipLe16(alloc, &central, 0);
        try appendZipLe16(alloc, &central, 0);
        try appendZipLe16(alloc, &central, 0);
        try appendZipLe16(alloc, &central, 0);
        try appendZipLe32(alloc, &central, 0);
        try appendZipLe32(alloc, &central, @intCast(offset));
        try central.appendSlice(alloc, entry.name);
    }

    const central_offset = out.items.len;
    try out.appendSlice(alloc, central.items);
    try appendZipLe32(alloc, &out, 0x06054b50);
    try appendZipLe16(alloc, &out, 0);
    try appendZipLe16(alloc, &out, 0);
    try appendZipLe16(alloc, &out, @intCast(entries.len));
    try appendZipLe16(alloc, &out, @intCast(entries.len));
    try appendZipLe32(alloc, &out, @intCast(central.items.len));
    try appendZipLe32(alloc, &out, @intCast(central_offset));
    try appendZipLe16(alloc, &out, 0);
    return try out.toOwnedSlice(alloc);
}

fn appendZipLe16(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: u16) !void {
    var buf: [2]u8 = undefined;
    std.mem.writeInt(u16, &buf, value, .little);
    try out.appendSlice(alloc, &buf);
}

fn appendZipLe32(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: u32) !void {
    var buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &buf, value, .little);
    try out.appendSlice(alloc, &buf);
}

test "document extraction extracts text data uri content as single document unit" {
    const alloc = std.testing.allocator;
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "text/plain"),
        .data = try alloc.dupe(u8, "alpha beta"),
    };
    defer downloaded.deinit(alloc);

    var result = try extractDownloadedAlloc(alloc, downloaded, "data:text/plain,alpha%20beta", .{});
    defer result.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), result.units.len);
    try std.testing.expectEqualStrings("document:000001", result.units[0].unit_id);
    try std.testing.expectEqualStrings("alpha beta", result.units[0].text);
    try std.testing.expectEqual(@as(?u32, 0), result.units[0].char_start);
    try std.testing.expectEqual(@as(?u32, 10), result.units[0].char_end);
}

test "document extraction routes configured extensions into text units" {
    const alloc = std.testing.allocator;
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "application/octet-stream"),
        .data = try alloc.dupe(u8, "alpha beta"),
    };
    defer downloaded.deinit(alloc);

    var config = try parseConfig(alloc,
        \\{"filename":"notes.md","routes":[{"match":{"extension":["md"]},"extractor":{"type":"text","unit":"note"}}]}
    );
    defer config.deinit(alloc);

    var result = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/download?id=1", config);
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("text", result.route_type);
    try std.testing.expectEqualStrings("note:000001", result.units[0].unit_id);
    try std.testing.expectEqualStrings("note", result.units[0].unit_type);
    try std.testing.expectEqualStrings("alpha beta", result.units[0].text);
}

test "document extraction explicit-only route preset disables builtin fallback" {
    const alloc = std.testing.allocator;
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "text/plain"),
        .data = try alloc.dupe(u8, "alpha beta"),
    };
    defer downloaded.deinit(alloc);

    var config = try parseConfig(alloc,
        \\{"route_preset":"explicit_only","routes":[{"match":{"extension":"md"},"extractor":{"type":"text","unit":"note"}}]}
    );
    defer config.deinit(alloc);

    var result = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/file.txt", config);
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("unsupported", result.route_type);
    try std.testing.expectEqualStrings("no_configured_route_matched", result.unsupported_reason);
    try std.testing.expectEqual(@as(usize, 0), result.units.len);
}

test "document extraction explicit-only route preset still uses configured route matches" {
    const alloc = std.testing.allocator;
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "application/octet-stream"),
        .data = try alloc.dupe(u8, "alpha beta"),
    };
    defer downloaded.deinit(alloc);

    var config = try parseConfig(alloc,
        \\{"route_preset":"explicit_only","routes":[{"match":{"extension":"md"},"extractor":{"type":"text","unit":"note"}}]}
    );
    defer config.deinit(alloc);

    var result = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/notes.md", config);
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("text", result.route_type);
    try std.testing.expectEqualStrings("note:000001", result.units[0].unit_id);
    try std.testing.expectEqualStrings("alpha beta", result.units[0].text);
}

test "document extraction routes configured magic prefixes into text units" {
    const alloc = std.testing.allocator;
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "application/octet-stream"),
        .data = try alloc.dupe(u8, "# title\nbody"),
    };
    defer downloaded.deinit(alloc);

    var config = try parseConfig(alloc,
        \\{"routes":[{"match":{"magic_prefix":"# "},"extractor":{"type":"text","unit":"markdown"}}]}
    );
    defer config.deinit(alloc);

    var result = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/download", config);
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("text", result.route_type);
    try std.testing.expectEqualStrings("markdown:000001", result.units[0].unit_id);
    try std.testing.expectEqualStrings("markdown", result.units[0].unit_type);
    try std.testing.expectEqualStrings("# title\nbody", result.units[0].text);
}

test "document extraction sniffs html bytes without metadata" {
    const alloc = std.testing.allocator;
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "application/octet-stream"),
        .data = try alloc.dupe(u8, "  <!doctype html><html><body><h1>Alpha</h1></body></html>"),
    };
    defer downloaded.deinit(alloc);

    var result = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/download", .{});
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("html", result.route_type);
    try std.testing.expectEqualStrings("article:000001", result.units[0].unit_id);
    try std.testing.expectEqualStrings("article", result.units[0].unit_type);
    try std.testing.expectEqualStrings("Alpha", result.units[0].text);
}

test "document extraction sniffs utf8 text bytes without metadata" {
    const alloc = std.testing.allocator;
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "application/octet-stream"),
        .data = try alloc.dupe(u8, "plain text\nsecond line"),
    };
    defer downloaded.deinit(alloc);

    var result = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/download", .{});
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("text", result.route_type);
    try std.testing.expectEqualStrings("document:000001", result.units[0].unit_id);
    try std.testing.expectEqualStrings("document", result.units[0].unit_type);
    try std.testing.expectEqualStrings("plain text\nsecond line", result.units[0].text);
}

test "document extraction routes rfc822 email into header and body units" {
    const alloc = std.testing.allocator;
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "message/rfc822"),
        .data = try alloc.dupe(u8, "Subject: Alpha\r\nFrom: a@example.test\r\nContent-Transfer-Encoding: quoted-printable\r\n\r\nHello=20world=\r\n!"),
    };
    defer downloaded.deinit(alloc);

    var result = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/message.eml", .{});
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("email", result.route_type);
    try std.testing.expectEqual(@as(usize, 2), result.units.len);
    try std.testing.expectEqualStrings("email:headers", result.units[0].unit_id);
    try std.testing.expectEqualStrings("email_headers", result.units[0].unit_type);
    try std.testing.expect(std.mem.indexOf(u8, result.units[0].text, "Subject: Alpha") != null);
    try std.testing.expectEqualStrings("email:body", result.units[1].unit_id);
    try std.testing.expectEqualStrings("email_body", result.units[1].unit_type);
    try std.testing.expectEqualStrings("Hello world!", result.units[1].text);
    try std.testing.expectEqualStrings("email_rfc822", result.units[1].method);
}

test "document extraction routes configured email extractor with unit prefix" {
    const alloc = std.testing.allocator;
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "application/octet-stream"),
        .data = try alloc.dupe(u8, "Subject: Alpha\n\nBody"),
    };
    defer downloaded.deinit(alloc);

    var config = try parseConfig(alloc,
        \\{"routes":[{"match":{"extension":"mail"},"extractor":{"type":"email","unit":"message"}}],"filename":"thread.mail"}
    );
    defer config.deinit(alloc);

    var result = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/download", config);
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("email", result.route_type);
    try std.testing.expectEqual(@as(usize, 2), result.units.len);
    try std.testing.expectEqualStrings("message:headers", result.units[0].unit_id);
    try std.testing.expectEqualStrings("message:body", result.units[1].unit_id);
    try std.testing.expectEqualStrings("Body", result.units[1].text);
}

test "document extraction extracts multipart rfc822 text parts" {
    const alloc = std.testing.allocator;
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "message/rfc822"),
        .data = try alloc.dupe(
            u8,
            "Subject: Alpha\r\nContent-Type: multipart/alternative; boundary=\"b1\"\r\n\r\n" ++
                "--b1\r\nContent-Type: text/plain\r\n\r\nPlain body\r\n" ++
                "--b1\r\nContent-Type: text/html\r\nContent-Transfer-Encoding: quoted-printable\r\n\r\n<p>HTML=20body</p>\r\n" ++
                "--b1\r\nContent-Type: application/octet-stream\r\n\r\nopaque\r\n" ++
                "--b1--\r\n",
        ),
    };
    defer downloaded.deinit(alloc);

    var result = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/message.eml", .{});
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("email", result.route_type);
    try std.testing.expectEqual(@as(usize, 3), result.units.len);
    try std.testing.expectEqualStrings("email:headers", result.units[0].unit_id);
    try std.testing.expectEqualStrings("email:part:000001", result.units[1].unit_id);
    try std.testing.expectEqualStrings("email_part", result.units[1].unit_type);
    try std.testing.expectEqualStrings("email_text", result.units[1].method);
    try std.testing.expectEqualStrings("Plain body\r\n", result.units[1].text);
    try std.testing.expectEqualStrings("email:part:000002", result.units[2].unit_id);
    try std.testing.expectEqualStrings("email_html", result.units[2].method);
    try std.testing.expectEqualStrings("HTML body", result.units[2].text);
}

test "document extraction extracts docx sections from ooxml package" {
    const alloc = std.testing.allocator;
    const zip = try buildStoredZipAlloc(alloc, &.{
        .{
            .name = "word/document.xml",
            .data =
            \\<?xml version="1.0" encoding="UTF-8"?>
            \\<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
            \\  <w:body>
            \\    <w:p><w:r><w:t>Alpha &amp; Beta</w:t></w:r></w:p>
            \\    <w:p><w:r><w:t>First section</w:t></w:r><w:sectPr/></w:p>
            \\    <w:p><w:r><w:t>Second section</w:t></w:r></w:p>
            \\  </w:body>
            \\</w:document>
            ,
        },
    });
    defer alloc.free(zip);
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "application/vnd.openxmlformats-officedocument.wordprocessingml.document"),
        .data = try alloc.dupe(u8, zip),
    };
    defer downloaded.deinit(alloc);

    var result = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/report.docx", .{});
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("docx", result.route_type);
    try std.testing.expectEqual(@as(usize, 2), result.units.len);
    try std.testing.expectEqualStrings("section:000001", result.units[0].unit_id);
    try std.testing.expectEqualStrings("section", result.units[0].unit_type);
    try std.testing.expectEqualStrings("docx_text", result.units[0].method);
    try std.testing.expectEqualStrings("Alpha & Beta\nFirst section", result.units[0].text);
    try std.testing.expectEqualStrings("section:000002", result.units[1].unit_id);
    try std.testing.expectEqualStrings("Second section", result.units[1].text);
}

test "document extraction extracts pptx slides in numeric order" {
    const alloc = std.testing.allocator;
    const zip = try buildStoredZipAlloc(alloc, &.{
        .{
            .name = "ppt/slides/slide2.xml",
            .data = "<p:sld xmlns:a=\"a\" xmlns:p=\"p\"><p:cSld><a:p><a:r><a:t>Second slide</a:t></a:r></a:p></p:cSld></p:sld>",
        },
        .{
            .name = "ppt/slides/slide1.xml",
            .data = "<p:sld xmlns:a=\"a\" xmlns:p=\"p\"><p:cSld><a:p><a:r><a:t>First slide</a:t></a:r></a:p></p:cSld></p:sld>",
        },
    });
    defer alloc.free(zip);
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "application/vnd.openxmlformats-officedocument.presentationml.presentation"),
        .data = try alloc.dupe(u8, zip),
    };
    defer downloaded.deinit(alloc);

    var result = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/deck.pptx", .{});
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("pptx", result.route_type);
    try std.testing.expectEqual(@as(usize, 2), result.units.len);
    try std.testing.expectEqualStrings("slide:000001", result.units[0].unit_id);
    try std.testing.expectEqualStrings("slide", result.units[0].unit_type);
    try std.testing.expectEqualStrings("pptx_text", result.units[0].method);
    try std.testing.expectEqualStrings("First slide", result.units[0].text);
    try std.testing.expectEqualStrings("slide:000002", result.units[1].unit_id);
    try std.testing.expectEqualStrings("Second slide", result.units[1].text);
}

test "document extraction extracts xlsx sheets with shared strings" {
    const alloc = std.testing.allocator;
    const zip = try buildStoredZipAlloc(alloc, &.{
        .{
            .name = "xl/sharedStrings.xml",
            .data = "<sst><si><t>Name</t></si><si><t>Ada &amp; Bob</t></si></sst>",
        },
        .{
            .name = "xl/worksheets/sheet1.xml",
            .data =
            \\<worksheet>
            \\  <sheetData>
            \\    <row><c t="s"><v>0</v></c><c t="inlineStr"><is><t>Score</t></is></c></row>
            \\    <row><c t="s"><v>1</v></c><c><v>42</v></c></row>
            \\  </sheetData>
            \\</worksheet>
            ,
        },
    });
    defer alloc.free(zip);
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
        .data = try alloc.dupe(u8, zip),
    };
    defer downloaded.deinit(alloc);

    var result = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/book.xlsx", .{});
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("xlsx", result.route_type);
    try std.testing.expectEqual(@as(usize, 1), result.units.len);
    try std.testing.expectEqualStrings("sheet:000001", result.units[0].unit_id);
    try std.testing.expectEqualStrings("sheet", result.units[0].unit_type);
    try std.testing.expectEqualStrings("xlsx_text", result.units[0].method);
    try std.testing.expectEqualStrings("Name\tScore\nAda & Bob\t42", result.units[0].text);
}

test "document extraction extracts zip archive text entries with source paths" {
    const alloc = std.testing.allocator;
    const zip = try buildStoredZipAlloc(alloc, &.{
        .{
            .name = "z-last.txt",
            .data = "Last text",
        },
        .{
            .name = "a/page.html",
            .data = "<h1>Heading</h1><p>Body &amp; more</p>",
        },
        .{
            .name = "../escape.txt",
            .data = "skip me",
        },
        .{
            .name = "bin/data.bin",
            .data = "abc\x00def",
        },
    });
    defer alloc.free(zip);
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "application/zip"),
        .data = try alloc.dupe(u8, zip),
    };
    defer downloaded.deinit(alloc);

    var result = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/archive.zip", .{});
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("archive", result.route_type);
    try std.testing.expectEqual(@as(usize, 2), result.units.len);
    try std.testing.expectEqualStrings("archive:entry:000001", result.units[0].unit_id);
    try std.testing.expectEqualStrings("archive_entry", result.units[0].unit_type);
    try std.testing.expectEqualStrings("zip_html", result.units[0].method);
    try std.testing.expectEqualStrings("a/page.html", result.units[0].source_path.?);
    try std.testing.expectEqualStrings("Heading Body &amp; more", result.units[0].text);
    try std.testing.expectEqualStrings("archive:entry:000002", result.units[1].unit_id);
    try std.testing.expectEqualStrings("zip_text", result.units[1].method);
    try std.testing.expectEqualStrings("z-last.txt", result.units[1].source_path.?);
    try std.testing.expectEqualStrings("Last text", result.units[1].text);
}

test "document extraction routes image content to pending OCR unit" {
    const alloc = std.testing.allocator;
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "image/png"),
        .data = try alloc.dupe(u8, "\x89PNG\r\n\x1a\nimage bytes"),
    };
    defer downloaded.deinit(alloc);

    var config = try parseConfig(alloc, "{\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"lightonai/LightOnOCR-3-0.8B\"}}}");
    defer config.deinit(alloc);
    var result = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/image.png", config);
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("image", result.route_type);
    try std.testing.expectEqual(@as(usize, 1), result.units.len);
    try std.testing.expectEqualStrings("image:000001", result.units[0].unit_id);
    try std.testing.expectEqualStrings("image", result.units[0].unit_type);
    try std.testing.expectEqualStrings("ocr_pending", result.units[0].method);
    try std.testing.expectEqualStrings("pending_ocr", result.units[0].extraction_status.?);
    try std.testing.expectEqual(@as(usize, 0), result.units[0].text.len);
    try std.testing.expectEqual(@as(u64, 19), result.units[0].byte_length.?);
    try std.testing.expectEqual(@as(usize, 64), result.units[0].source_sha256.?.len);
    try std.testing.expect(!result.units[0].ocr_used);
    try std.testing.expect(!result.units[0].transcript_used);

    // Without a reader the unit is marked rather than left pending forever.
    var unconfigured = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/image.png", .{});
    defer unconfigured.deinit(alloc);
    try std.testing.expectEqualStrings(ocr_not_configured_status, unconfigured.units[0].extraction_status.?);
}

test "mixed_files preset marks detected audio transcription_not_configured" {
    const alloc = std.testing.allocator;
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "audio/mpeg"),
        .data = try alloc.dupe(u8, "ID3audio bytes"),
    };
    defer downloaded.deinit(alloc);

    var unconfigured = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/audio.mp3", .{});
    defer unconfigured.deinit(alloc);
    try std.testing.expectEqualStrings("audio", unconfigured.route_type);
    try std.testing.expectEqualStrings(transcription_not_configured_status, unconfigured.units[0].extraction_status.?);

    var config = try parseConfig(alloc, "{\"transcription\":{\"transcriber\":{\"provider\":\"antfly\",\"model\":\"openai/whisper-small\"}}}");
    defer config.deinit(alloc);
    var configured = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/audio.mp3", config);
    defer configured.deinit(alloc);
    try std.testing.expectEqualStrings("pending_transcription", configured.units[0].extraction_status.?);
}

test "document extraction applies configured audio transcript route" {
    const alloc = std.testing.allocator;
    var config = try parseConfig(alloc,
        \\{"transcription":{"transcriber":{"provider":"antfly","model":"openai/whisper-small"}},"routes":[{"match":{"content_type_prefix":"audio/"},"extractor":{"type":"transcript","unit":"transcript_segment"}}]}
    );
    defer config.deinit(alloc);
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "audio/mpeg"),
        .data = try alloc.dupe(u8, "ID3audio bytes"),
    };
    defer downloaded.deinit(alloc);

    var result = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/audio.mp3", config);
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("audio", result.route_type);
    try std.testing.expectEqual(@as(usize, 1), result.units.len);
    try std.testing.expectEqualStrings("transcript_segment:000001", result.units[0].unit_id);
    try std.testing.expectEqualStrings("transcript_segment", result.units[0].unit_type);
    try std.testing.expectEqualStrings("transcript_pending", result.units[0].method);
    try std.testing.expectEqualStrings("pending_transcription", result.units[0].extraction_status.?);
    try std.testing.expectEqual(@as(usize, 0), result.units[0].text.len);
    try std.testing.expectEqual(@as(u64, 14), result.units[0].byte_length.?);
    try std.testing.expectEqual(@as(usize, 64), result.units[0].source_sha256.?.len);
    try std.testing.expect(!result.units[0].ocr_used);
    try std.testing.expect(!result.units[0].transcript_used);
}

test "document extraction parses generated OCR and transcription config" {
    const alloc = std.testing.allocator;
    var config = try parseConfig(alloc,
        \\{
        \\  "ocr": {"reader": {"provider": "antfly", "model": "lightonai/LightOnOCR-3-0.8B"}},
        \\  "transcription": {"transcriber": {"provider": "antfly", "model": "openai/whisper-small"}}
        \\}
    );
    defer config.deinit(alloc);

    try std.testing.expect(config.ocr_enabled);
    try std.testing.expect(config.transcription_enabled);
    try std.testing.expectEqualStrings("lightonai/LightOnOCR-3-0.8B", config.ocr_model);
    try std.testing.expect(std.mem.indexOf(u8, config.transcription_config_json, "openai/whisper-small") != null);

    var apple = try parseConfig(alloc, "{\"transcription\":{\"transcriber\":{\"provider\":\"apple\"}}}");
    defer apple.deinit(alloc);
    try std.testing.expect(apple.transcription_enabled);
}

test "document extraction runs OCR only when an ocr block names a model" {
    const alloc = std.testing.allocator;
    var defaults = try parseConfig(alloc, "{}");
    defer defaults.deinit(alloc);
    try std.testing.expect(!defaults.ocr_enabled);
    try std.testing.expect(!defaults.transcription_enabled);
    try std.testing.expect(!ocrEnabledForRoute(defaults, "pdf"));
    try std.testing.expect(!ocrEnabledForRoute(defaults, "image"));
    try std.testing.expectEqualStrings("", effectiveOcrConfigJson(defaults));

    var reader = try parseConfig(alloc, "{\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"lightonai/LightOnOCR-3-0.8B\"}}}");
    defer reader.deinit(alloc);
    try std.testing.expect(ocrEnabledForRoute(reader, "pdf"));
    try std.testing.expect(ocrEnabledForRoute(reader, "image"));
    try std.testing.expectEqualStrings("{\"provider\":\"antfly\",\"model\":\"lightonai/LightOnOCR-3-0.8B\"}", effectiveOcrConfigJson(reader));

    var routed = try parseConfig(alloc, "{\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"lightonai/LightOnOCR-3-0.8B\"}},\"routes\":[{\"extractor\":{\"type\":\"ocr\"}}]}");
    defer routed.deinit(alloc);
    try std.testing.expect(ocrEnabledForRoute(routed, "image"));

    // A model is required, an OCR route needs an ocr block, and removed
    // switches are rejected rather than ignored.
    try std.testing.expectError(error.DocumentExtractionModelRequired, parseConfig(alloc, "{\"routes\":[{\"extractor\":{\"type\":\"ocr\"}}]}"));
    try std.testing.expectError(error.DocumentExtractionModelRequired, parseConfig(alloc, "{\"routes\":[{\"extractor\":{\"type\":\"image\"}}]}"));
    try std.testing.expectError(error.DocumentExtractionModelRequired, parseConfig(alloc, "{\"routes\":[{\"extractor\":{\"type\":\"audio\"}}]}"));
    try std.testing.expectError(error.DocumentExtractionModelRequired, parseConfig(alloc, "{\"routes\":[{\"extractor\":{\"type\":\"transcript\"}}]}"));
    var audio_route = try parseConfig(alloc, "{\"transcription\":{\"transcriber\":{\"provider\":\"apple\"}},\"routes\":[{\"extractor\":{\"type\":\"audio\"}}]}");
    defer audio_route.deinit(alloc);
    try std.testing.expect(audio_route.transcription_enabled);
    // Presets detect content without requesting a producer.
    var preset = try parseConfig(alloc, "{\"route_preset\":\"mixed_files\"}");
    defer preset.deinit(alloc);
    try std.testing.expect(!preset.ocr_enabled and !preset.transcription_enabled);
    try std.testing.expectError(error.DocumentExtractionModelRequired, parseConfig(alloc, "{\"ocr\":{}}"));
    try std.testing.expectError(error.DocumentExtractionModelRequired, parseConfig(alloc, "{\"ocr\":{\"reader\":{\"provider\":\"antfly\"}}}"));
    try std.testing.expectError(error.DocumentExtractionModelRequired, parseConfig(alloc, "{\"transcription\":{\"transcriber\":{\"provider\":\"antfly\"}}}"));
    try std.testing.expectError(error.DocumentExtractionModelRequired, parseConfig(alloc, "{\"transcription\":{}}"));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc, "{\"ocr_fallback\":false}"));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc, "{\"transcribe_audio\":true}"));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc, "{\"ocr\":true}"));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc, "{\"ocr\":{\"enabled\":true,\"reader\":{\"provider\":\"antfly\",\"model\":\"lightonai/LightOnOCR-3-0.8B\"}}}"));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc, "{\"ocr\":{\"config\":{\"provider\":\"antfly\",\"model\":\"lightonai/LightOnOCR-3-0.8B\"}}}"));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc, "{\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"lightonai/LightOnOCR-3-0.8B\"},\"generator\":{\"provider\":\"antfly\",\"model\":\"lightonai/LightOnOCR-3-0.8B\"}}}"));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc, "{\"transcription\":{\"enabled\":true,\"transcriber\":{\"provider\":\"apple\"}}}"));
}

test "unconfigured OCR and transcription units are marked instead of left pending" {
    const alloc = std.testing.allocator;
    var page = Unit{
        .unit_id = @constCast("page:000001"),
        .unit_type = @constCast("page"),
        .text = @constCast(""),
        .method = try alloc.dupe(u8, "pdf_ocr_pending"),
        .extraction_status = try alloc.dupe(u8, "pending_ocr"),
    };
    var audio = Unit{
        .unit_id = @constCast("audio:000001"),
        .unit_type = @constCast("audio"),
        .text = @constCast(""),
        .method = try alloc.dupe(u8, "transcript_pending"),
        .extraction_status = try alloc.dupe(u8, "pending_transcription"),
    };
    defer {
        alloc.free(page.method);
        alloc.free(page.extraction_status.?);
        alloc.free(audio.method);
        alloc.free(audio.extraction_status.?);
    }
    try markUnconfiguredGeneratedUnit(alloc, &page, false, false);
    try markUnconfiguredGeneratedUnit(alloc, &audio, false, false);
    try std.testing.expectEqualStrings(ocr_not_configured_status, page.extraction_status.?);
    try std.testing.expectEqualStrings("pdf_text", page.method);
    try std.testing.expectEqualStrings(transcription_not_configured_status, audio.extraction_status.?);
    try std.testing.expectEqualStrings("transcript_pending", audio.method);

    // A configured producer leaves the unit pending for its run.
    var pending = Unit{
        .unit_id = @constCast("image:000001"),
        .unit_type = @constCast("image"),
        .text = @constCast(""),
        .method = try alloc.dupe(u8, "ocr_pending"),
        .extraction_status = try alloc.dupe(u8, "pending_ocr"),
    };
    defer {
        alloc.free(pending.method);
        alloc.free(pending.extraction_status.?);
    }
    try markUnconfiguredGeneratedUnit(alloc, &pending, true, false);
    try std.testing.expectEqualStrings("pending_ocr", pending.extraction_status.?);
}

test "document extraction OCR parts let local readers run their own task" {
    const alloc = std.testing.allocator;
    const png = &.{ 0x89, 'P', 'N', 'G' };
    var config = try parseConfig(alloc, "{\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"lightonai/LightOnOCR-3-0.8B\"}}}");
    defer config.deinit(alloc);
    const parts = try ocrPagePartsJsonAlloc(alloc, config, "pdf", "application/pdf", .{
        .unit_id = @constCast("page:000001"),
        .unit_type = @constCast("page"),
        .text = @constCast(""),
        .method = @constCast("ocr_pending"),
        .page_number = 1,
    }, png);
    defer alloc.free(parts);
    try std.testing.expect(std.mem.indexOf(u8, parts, "{\"type\":\"text\",\"text\":\"\"}") != null);
    try std.testing.expect(std.mem.indexOf(u8, parts, "Render tables as Markdown") == null);
    try std.testing.expect(std.mem.indexOf(u8, parts, "image/png") != null);
    try std.testing.expect(std.mem.indexOf(u8, parts, "iVBORw==") != null);
}

test "document extraction applies source metadata fields from row json" {
    const alloc = std.testing.allocator;
    var config = try parseConfig(alloc,
        \\{"source":{"filename_field":"filename","content_type_field":"mime_type","etag_field":"etag","checksum_field":"sha256","version_field":"rev","last_modified_field":"updated_at"}}
    );
    defer config.deinit(alloc);

    try applySourceMetadataFromJson(alloc, &config,
        \\{"filename":"contract.pdf","mime_type":"application/pdf","etag":"abc123","sha256":"def456","rev":"7","updated_at":"2026-06-11T12:00:00Z"}
    );
    try std.testing.expectEqualStrings("contract.pdf", config.filename);
    try std.testing.expectEqualStrings("application/pdf", config.content_type);
    try std.testing.expectEqualStrings("abc123", config.etag);
    try std.testing.expectEqualStrings("def456", config.checksum);
    try std.testing.expectEqualStrings("7", config.version);
    try std.testing.expectEqualStrings("2026-06-11T12:00:00Z", config.last_modified);
}

test "document extraction metadata fingerprint requires version metadata" {
    const alloc = std.testing.allocator;
    var config = try parseConfig(alloc,
        \\{"filename":"contract.pdf","content_type":"application/pdf"}
    );
    defer config.deinit(alloc);

    try std.testing.expect((try metadataFingerprintAlloc(alloc, "data:application/pdf;base64,AA==", "{}", config)) == null);

    if (config.version.len > 0) alloc.free(@constCast(config.version));
    config.version = try alloc.dupe(u8, "1");
    const first = (try metadataFingerprintAlloc(alloc, "data:application/pdf;base64,AA==", "{}", config)).?;
    defer alloc.free(first);

    if (config.version.len > 0) alloc.free(@constCast(config.version));
    config.version = try alloc.dupe(u8, "2");
    const second = (try metadataFingerprintAlloc(alloc, "data:application/pdf;base64,AA==", "{}", config)).?;
    defer alloc.free(second);

    try std.testing.expect(!std.mem.eql(u8, first, second));
    config.native_text.policy = .visible;
    const visible = (try metadataFingerprintAlloc(alloc, "data:application/pdf;base64,AA==", "{}", config)).?;
    defer alloc.free(visible);
    try std.testing.expect(!std.mem.eql(u8, second, visible));

    config.native_text.quality.min_chars += 1;
    const tuned = (try metadataFingerprintAlloc(alloc, "data:application/pdf;base64,AA==", "{}", config)).?;
    defer alloc.free(tuned);
    try std.testing.expect(!std.mem.eql(u8, visible, tuned));
}

test "document extraction metadata fingerprint ignores config without checksum_algorithm, byte for byte" {
    const alloc = std.testing.allocator;
    var config = try parseConfig(alloc,
        \\{"source":{"checksum_field":"sha256"}}
    );
    defer config.deinit(alloc);
    try applySourceMetadataFromJson(alloc, &config, "{\"sha256\":\"abc\"}");

    const without_algorithm = (try metadataFingerprintAlloc(alloc, "https://example.test/a", "{}", config)).?;
    defer alloc.free(without_algorithm);
    const legacy = (try metadataFingerprintLegacyAlloc(alloc, "https://example.test/a", "{}", config)).?;
    defer alloc.free(legacy);
    try std.testing.expectEqualStrings(legacy, without_algorithm);
}

test "document extraction checksum_field resolves a dotted path into a source row's nested metadata" {
    const alloc = std.testing.allocator;
    var config = try parseConfig(alloc,
        \\{"checksum_algorithm":"sha256","source":{"checksum_field":"metadata.sha256"}}
    );
    defer config.deinit(alloc);
    const digest = testRepeatedHexDigest('e');
    const row = try std.fmt.allocPrint(
        alloc,
        "{{\"schema_version\":3,\"source\":{{\"id\":\"x\"}},\"metadata\":{{\"sha256\":\"{s}\",\"source_id\":\"src\"}}}}",
        .{digest},
    );
    defer alloc.free(row);
    try applySourceMetadataFromJson(alloc, &config, row);
    try std.testing.expectEqualStrings(&digest, config.checksum);

    // A flat top-level field name is unaffected: no dot means no path walk.
    var flat_config = try parseConfig(alloc,
        \\{"source":{"checksum_field":"sha256"}}
    );
    defer flat_config.deinit(alloc);
    try applySourceMetadataFromJson(alloc, &flat_config, "{\"sha256\":\"abc\"}");
    try std.testing.expectEqualStrings("abc", flat_config.checksum);

    // A dotted path that does not resolve (missing intermediate object, or a
    // non-object in the middle) leaves the field unset rather than erroring.
    var missing_config = try parseConfig(alloc,
        \\{"source":{"checksum_field":"metadata.sha256"}}
    );
    defer missing_config.deinit(alloc);
    try applySourceMetadataFromJson(alloc, &missing_config, "{\"other\":1}");
    try std.testing.expectEqualStrings("", missing_config.checksum);
}

fn testRepeatedHexDigest(byte: u8) [64]u8 {
    var buf: [64]u8 = undefined;
    @memset(&buf, byte);
    return buf;
}

test "document extraction v5 fingerprint ignores equivalent routing locations" {
    const alloc = std.testing.allocator;
    const digest_a = testRepeatedHexDigest('a');
    var config = try parseConfig(alloc,
        \\{"checksum_algorithm":"sha256","content_type":"text/plain"}
    );
    defer config.deinit(alloc);
    alloc.free(@constCast(config.checksum));
    config.checksum = try alloc.dupe(u8, &digest_a);

    const at_one_url = (try metadataFingerprintAlloc(alloc, "https://example.test/one", "{}", config)).?;
    defer alloc.free(at_one_url);
    const at_other_url = (try metadataFingerprintAlloc(alloc, "s3://other-bucket/other/key", "{}", config)).?;
    defer alloc.free(at_other_url);
    try std.testing.expectEqualStrings(at_one_url, at_other_url);

    // Changing the digest itself still changes the fingerprint.
    const digest_b = testRepeatedHexDigest('b');
    alloc.free(@constCast(config.checksum));
    config.checksum = try alloc.dupe(u8, &digest_b);
    const changed_digest = (try metadataFingerprintAlloc(alloc, "https://example.test/one", "{}", config)).?;
    defer alloc.free(changed_digest);
    try std.testing.expect(!std.mem.eql(u8, at_one_url, changed_digest));
}

test "document extraction rejects a malformed digest rather than falling back to location" {
    const alloc = std.testing.allocator;
    var config = try parseConfig(alloc,
        \\{"checksum_algorithm":"sha256","checksum":"not-a-real-digest"}
    );
    defer config.deinit(alloc);
    try std.testing.expectError(error.InvalidChecksumDigest, metadataFingerprintAlloc(alloc, "https://example.test/a", "{}", config));
}

test "document extraction checksum verification matches, mismatches and no-ops" {
    const alloc = std.testing.allocator;
    const digest_c = testRepeatedHexDigest('c');

    var declared = try parseConfig(alloc,
        \\{"checksum_algorithm":"sha256","content_type":"text/plain"}
    );
    defer declared.deinit(alloc);
    alloc.free(@constCast(declared.checksum));
    declared.checksum = try alloc.dupe(u8, &digest_c);
    try verifyChecksumDigestHex(declared, &digest_c);
    try verifyChecksumDigest(declared, &(@as([32]u8, @splat(0xcc))));
    try std.testing.expectError(error.DocumentChecksumMismatch, verifyChecksumDigest(declared, &(@as([32]u8, @splat(0xdd)))));
    const digest_d = testRepeatedHexDigest('d');
    try std.testing.expectError(error.DocumentChecksumMismatch, verifyChecksumDigestHex(declared, &digest_d));
    // Case-insensitive match against an uppercase downloaded digest.
    const digest_c_upper = testRepeatedHexDigest('C');
    try verifyChecksumDigestHex(declared, &digest_c_upper);

    var no_algorithm = try parseConfig(alloc, "{}");
    defer no_algorithm.deinit(alloc);
    try verifyChecksumDigestHex(no_algorithm, "anything-at-all");
    try verifyChecksumDigest(no_algorithm, &(@as([32]u8, @splat(0))));

    var no_digest = try parseConfig(alloc,
        \\{"checksum_algorithm":"sha256","content_type":"text/plain"}
    );
    defer no_digest.deinit(alloc);
    try verifyChecksumDigestHex(no_digest, "anything-at-all");
    try verifyChecksumDigest(no_digest, &(@as([32]u8, @splat(0))));
}

test "document extraction route matching normalizes content type parameters" {
    const alloc = std.testing.allocator;
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "text/html; charset=utf-8"),
        .data = try alloc.dupe(u8, "<h1>Alpha</h1><p>Beta</p>"),
    };
    defer downloaded.deinit(alloc);

    var config = try parseConfig(alloc,
        \\{"routes":[{"match":{"content_type":"text/html"},"extractor":{"type":"html","unit":"article"}}]}
    );
    defer config.deinit(alloc);

    var result = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/doc", config);
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("html", result.route_type);
    try std.testing.expectEqualStrings("article:000001", result.units[0].unit_id);
    try std.testing.expectEqualStrings("Alpha Beta", result.units[0].text);
}

test "document extraction can route configured unsupported files without searchable units" {
    const alloc = std.testing.allocator;
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "application/x-custom"),
        .data = try alloc.dupe(u8, "opaque"),
    };
    defer downloaded.deinit(alloc);

    var config = try parseConfig(alloc,
        \\{"routes":[{"match":{"content_type_prefix":"application/x-"},"extractor":{"type":"unsupported"}}]}
    );
    defer config.deinit(alloc);

    var result = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/file.bin", config);
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("unsupported", result.route_type);
    try std.testing.expectEqualStrings("matched_unsupported_route", result.unsupported_reason);
    try std.testing.expectEqual(@as(usize, 0), result.units.len);
}

test "document extraction strips simple html tags" {
    const alloc = std.testing.allocator;
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "text/html"),
        .data = try alloc.dupe(u8, "<h1>Alpha</h1><p>Beta</p>"),
    };
    defer downloaded.deinit(alloc);

    var result = try extractDownloadedAlloc(alloc, downloaded, "https://example.test/doc.html", .{});
    defer result.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), result.units.len);
    try std.testing.expectEqualStrings("article", result.units[0].unit_type);
    try std.testing.expectEqualStrings("Alpha Beta", result.units[0].text);
}

test "document extraction streaming emits text unit without buffering result" {
    const alloc = std.testing.allocator;
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "text/plain"),
        .data = try alloc.dupe(u8, "alpha beta"),
    };
    defer downloaded.deinit(alloc);

    const Ctx = struct {
        begin_count: usize = 0,
        unit_count: usize = 0,
        end_count: usize = 0,
        route_type: []const u8 = "",
        saw_unit_text: bool = false,

        fn onBegin(ptr: *anyopaque, info: StreamInfo) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.begin_count += 1;
            self.route_type = info.route_type;
        }

        fn onUnit(ptr: *anyopaque, unit: *Unit) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.unit_count += 1;
            try std.testing.expectEqualStrings("alpha beta", unit.text);
            self.saw_unit_text = true;
        }

        fn onEnd(ptr: *anyopaque) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.end_count += 1;
        }
    };

    var ctx = Ctx{};
    try extractDownloadedStreaming(alloc, downloaded, "https://example.test/doc.txt", .{}, .{
        .ptr = &ctx,
        .on_begin = Ctx.onBegin,
        .on_unit = Ctx.onUnit,
        .on_end = Ctx.onEnd,
    });
    try std.testing.expectEqual(@as(usize, 1), ctx.begin_count);
    try std.testing.expectEqual(@as(usize, 1), ctx.unit_count);
    try std.testing.expectEqual(@as(usize, 1), ctx.end_count);
    try std.testing.expectEqualStrings("text", ctx.route_type);
    try std.testing.expect(ctx.saw_unit_text);
}

test "document extraction classifies unsupported content without units" {
    const alloc = std.testing.allocator;
    var downloaded = TestDownloadedContent{
        .content_type = try alloc.dupe(u8, "application/octet-stream"),
        .data = try alloc.dupe(u8, "\x00\x01\x02"),
    };
    defer downloaded.deinit(alloc);

    var result = try extractDownloadedAlloc(alloc, downloaded, "data:application/octet-stream;base64,AAEC", .{});
    defer result.deinit(alloc);
    try std.testing.expectEqualStrings("unsupported", result.route_type);
    try std.testing.expectEqualStrings("unsupported_content_type", result.unsupported_reason);
    try std.testing.expectEqual(@as(usize, 0), result.units.len);
}

test "OCR quality fallback covers born digital scanned garbled and encoding failures" {
    const config = TextQualityConfig{};
    const born_digital = assessTextQuality("This is a normal born-digital document page with enough readable English text to be indexed without optical character recognition.", config);
    try std.testing.expect(!born_digital.needsFallback());
    try std.testing.expect(assessTextQuality("", config).too_short);

    const garbled = assessTextQuality("a b c d e f g h i j k l m n o p q r s t u v w y z a b c d e f", config);
    try std.testing.expect(garbled.garbled);

    const replacement = assessTextQuality("Readable source text that is long enough but contains replacement markers \u{fffd} \u{fffd} \u{fffd} \u{fffd} \u{fffd} \u{fffd}.", config);
    try std.testing.expect(replacement.replacement_corrupted);

    const financial_table = assessTextQuality(
        "JPMORGAN CHASE & CO. CONSOLIDATED FINANCIAL HIGHLIGHTS\n" ++
            "NET REVENUE $33,119 $30,161 10% TOTAL ASSETS $3,689,336 $3,386,071",
        config,
    );
    try std.testing.expect(!financial_table.font_corrupted);
    try std.testing.expect(!financial_table.needsFallback());

    const font_garbled = assessTextQuality(
        "Qzxvbnm Plkghjkl Mnbvcxz Trwqplkj Bcdfghjk\n" ++
            "Zxcvbnml Qwrtplkj Hgfdsqwr Mnbvcxzl Plkjhgfd",
        config,
    );
    try std.testing.expect(font_garbled.font_corrupted);

    try std.testing.expectEqual(@as(u8, 4), (TextQuality{
        .too_short = true,
        .garbled = true,
        .font_corrupted = true,
        .replacement_corrupted = true,
    }).failureCount());
}

test "OCR quality distinguishes a spaced heading from corruption throughout the body" {
    const Text = struct {
        fn repeat(comptime text: []const u8, comptime count: usize) [text.len * count]u8 {
            var out: [text.len * count]u8 = undefined;
            for (0..count) |i| @memcpy(out[i * text.len ..][0..text.len], text);
            return out;
        }
    };
    const config = TextQualityConfig{};
    const sentence = "The report documents completed deliveries and verified records for every district. ";
    const readable_body = Text.repeat(sentence, 24);
    const decorated_page = Text.repeat("D E C O R A T I V E ", 4) ++ "\n" ++ readable_body;
    const decorated = assessTextQuality(decorated_page, config);
    try std.testing.expect(!decorated.needsFallback());

    // Fixed-stride sampling must not repeatedly select only "I".
    const repeated_prose = Text.repeat("The report says I am prepared today ", 50);
    try std.testing.expect(!assessTextQuality(&repeated_prose, config).needsFallback());

    // The first fifty words are ordinary prose; most subsequent words are
    // broken glyphs, so prefix-only sampling would miss the damaged body.
    const damaged_page = Text.repeat(sentence, 5) ++ "\n" ++ Text.repeat("b c d e f g h j k l m n ", 40);
    try std.testing.expect(assessTextQuality(damaged_page, config).garbled);
}

test "OCR pending metadata construction is allocation-failure safe" {
    const Runner = struct {
        fn run(alloc: Allocator) !void {
            var metadata = try PendingOcrMetadata.initAlloc(alloc, .{
                .too_short = true,
                .garbled = true,
                .font_corrupted = true,
                .replacement_corrupted = true,
            }, true, false);
            defer metadata.deinit(alloc);
            try std.testing.expect(std.mem.indexOf(u8, metadata.trigger_reasons.?, "always") != null);
            try std.testing.expect(std.mem.indexOf(u8, metadata.embedded_quality.?, "too_short") != null);
        }
    };

    try std.testing.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

test "OCR text selection retains embedded text on ties and chooses a better transcription" {
    const config = TextQualityConfig{ .min_chars = 20 };
    const embedded = assessTextQuality("a b c d e f g h i j k l m n o p q r s t u v w y z a b c d e f", config);
    const ocr = assessTextQuality("A faithfully transcribed table page with readable headings and enough ordinary English content to pass all quality checks.", config);
    try std.testing.expect(preferOcrText(embedded, ocr));
    try std.testing.expect(!preferOcrText(ocr, ocr));
    const trivial_ocr = assessTextQuality("-", config);
    try std.testing.expect(trivial_ocr.too_short);
    try std.testing.expect(!embedded.too_short);
    try std.testing.expect(!preferOcrText(embedded, trivial_ocr));
}

test "OCR text selection retains clean embedded content despite sampled ratios and OCR length" {
    const alloc = std.testing.allocator;
    const prefix = "The report documents completed deliveries and verified records for every district. ";
    const certification = "I certify these figures and confirm their accuracy. ";
    const embedded = z17RepeatString(prefix, 5) ++ z17RepeatString(certification, 8);
    // Both a shorter incomplete result and a longer repetitive result omit
    // the certification, while scoring better on single-character words.
    const candidates = [_][]const u8{ z17RepeatString(prefix, 8), z17RepeatString(prefix, 16) };
    for ([_]usize{ 0, 25, 50, 100 }) |sample_words| {
        const config = TextQualityConfig{ .garbled_sample_words = sample_words };
        const embedded_quality = assessTextQuality(embedded, config);
        try std.testing.expect(!embedded_quality.needsFallback());
        for (candidates) |ocr| {
            const ocr_quality = assessTextQuality(ocr, config);
            try std.testing.expect(!ocr_quality.needsFallback());
            if (sample_words == 50)
                try std.testing.expect(embedded_quality.single_char_word_ratio > ocr_quality.single_char_word_ratio);
            try std.testing.expectEqual(OcrTextChoice.embedded, try chooseOcrTextForContentAlloc(
                alloc,
                embedded,
                ocr,
                embedded_quality,
                ocr_quality,
            ));
        }
    }

    const table = "Quarter Revenue Cost Margin\nQ1 101 81 20\nQ2 115 90 25\nQ3 124 94 30\nQ4 140 100 40";
    const missing_cells = "The report summarizes quarterly performance in complete readable prose without reproducing the individual numeric table cells.";
    const table_quality = assessTextQuality(table, .{});
    try std.testing.expect(!table_quality.needsFallback());
    try std.testing.expectEqual(OcrTextChoice.embedded, try chooseOcrTextForContentAlloc(
        alloc,
        table,
        missing_cells,
        table_quality,
        assessTextQuality(missing_cells, .{}),
    ));
}

test "OCR text selection checks availability before quality ratios" {
    const alloc = std.testing.allocator;
    const config = TextQualityConfig{};
    // Reproduce the scan's shape: both candidates are too short, but OCR has
    // single-letter words, whereas absent embedded text has a zero ratio.
    const short_text = "A short note with I and a reference";
    const short_quality = assessTextQuality(short_text, config);
    try std.testing.expect(short_quality.too_short);
    try std.testing.expect(short_quality.single_char_word_ratio > 0);
    for ([_][]const u8{ "", " \t\n" }) |absent| {
        const absent_quality = assessTextQuality(absent, config);
        try std.testing.expectEqual(OcrTextChoice.ocr, try chooseOcrTextForContentAlloc(alloc, absent, short_text, absent_quality, short_quality));
        try std.testing.expectEqual(OcrTextChoice.embedded, try chooseOcrTextForContentAlloc(alloc, short_text, absent, short_quality, absent_quality));
        try std.testing.expectEqual(OcrTextChoice.embedded, try chooseOcrTextForContentAlloc(alloc, absent, absent, absent_quality, absent_quality));
    }
    const empty = assessTextQuality("", config);
    try std.testing.expect(preferOcrText(empty, short_quality));
    try std.testing.expect(!preferOcrText(short_quality, empty));
    try std.testing.expect(!preferOcrText(empty, empty));
    const punctuation = "--- ...";
    try std.testing.expectEqual(OcrTextChoice.embedded, try chooseOcrTextForContentAlloc(alloc, "", punctuation, empty, assessTextQuality(punctuation, config)));
    const substantial = "This is substantial readable embedded content that must not be replaced by a short OCR response.";
    const substantial_quality = assessTextQuality(substantial, config);
    try std.testing.expectEqual(OcrTextChoice.embedded, try chooseOcrTextForContentAlloc(alloc, substantial, short_text, substantial_quality, short_quality));
}

test "content aware OCR recognizes exact numeric grids without appending duplicate rows" {
    const alloc = std.testing.allocator;
    const header = "<table border=\"1\" class=\"dataframe\"><thead><tr style=\"text-align: right;\"><th></th><th></th></tr></thead><tbody>";
    const row = "<tr><td>-12</td><td>+13</td></tr>";
    const grid = header ++ row ++ row ++ row ++ "<tr><td>24</td><td>105</td></tr></tbody></table>";
    const stamp = "PAGE00012345";
    const ocr = grid ++ "\n" ++ stamp;
    const native = "-12 +13\r\n-12 +13\n-12 +13\n24 105";
    const exact = native ++ "\n" ++ stamp;
    const matches = @import("grounded_page.zig").matchesEmbeddedGrid;
    try std.testing.expect(matches(native, grid));
    try std.testing.expect(matches(native, ocr)); // A stamp may be visible only in the scan.
    var sheet = std.ArrayList(u8).empty;
    defer sheet.deinit(alloc);
    var values = std.ArrayList(u8).empty;
    defer values.deinit(alloc);
    try sheet.appendSlice(alloc, header);
    for (0..513) |i| {
        try sheet.appendSlice(alloc, row);
        try values.appendSlice(alloc, "-12 +13\n");
        if (i < 511) continue;
        const end = sheet.items.len;
        try sheet.appendSlice(alloc, "</tbody></table>");
        try std.testing.expectEqual(i == 511, matches(values.items, sheet.items));
        sheet.shrinkRetainingCapacity(end);
    }
    try std.testing.expect(matches(exact, ocr));
    try std.testing.expectEqual(OcrTextChoice.ocr, try chooseOcrTextForContentAlloc(alloc, exact, ocr, assessTextQuality(exact, .{}), assessTextQuality(ocr, .{})));
    const same = try mergeOcrWithEmbeddedNumericRowsAlloc(alloc, exact, ocr);
    defer alloc.free(same);
    try std.testing.expectEqualStrings(ocr, same);
    for ([_][]const u8{ native ++ "\nPAGE00012346", native ++ "\n42", native ++ "\n-12 +13", "-12 +13\n-12 +13\n24 105", "-12 +13\n-12 +13\n-12 +13\n105 24", "12 +13\n-12 +13\n-12 +13\n24 105", "-12 +13 -12\n+13\n-12 +13\n24 105" }) |different| {
        try std.testing.expect(!matches(different, ocr));
        const merged = try mergeOcrWithEmbeddedNumericRowsAlloc(alloc, different, ocr);
        defer alloc.free(merged);
        try std.testing.expect(std.mem.indexOf(u8, merged, "Embedded PDF rows") != null);
    }
    try std.testing.expect(!matches(exact, grid));
    try std.testing.expect(!matches(native, grid ++ " 42"));
    try std.testing.expect(!matches(native, grid[0 .. grid.len - 1]));
}

test "OCR text selection preserves dense embedded numeric tables" {
    const alloc = std.testing.allocator;
    const config = TextQualityConfig{};
    // The prose needs OCR, while the decoded table values remain reliable.
    const embedded_text = "T h e s e r v i c e n e t t e d 1 2 0 t i c k e t s a t $ 5 0 e a c h\n" ++
        "Quarter Revenue Cost Margin\nQ1 101 81 20\nQ2 115 90 25\nQ3 124 94 30\nQ4 140 100 40";
    const missing_cells = "Quarterly revenue and margins improved throughout the year. This transcription contains fluent explanatory prose but omits the individual table cells.";
    const preserved_cells = "Quarter Revenue Cost Margin Q1 101 81 20 Q2 115 90 25 Q3 124 94 30 Q4 140 100 40 with complete table values and readable prose.";
    const embedded = assessTextQuality(embedded_text, config);
    try std.testing.expect(embedded.needsFallback());
    const missing = assessTextQuality(missing_cells, config);
    const preserved = assessTextQuality(preserved_cells, config);
    try std.testing.expectEqual(OcrTextChoice.ocr_with_embedded_numeric_rows, try chooseOcrTextForContentAlloc(alloc, embedded_text, missing_cells, embedded, missing));
    try std.testing.expect(try preferOcrTextForContentAlloc(alloc, embedded_text, preserved_cells, embedded, preserved));

    const merged = try mergeOcrWithEmbeddedNumericRowsAlloc(alloc, embedded_text, missing_cells);
    defer alloc.free(merged);
    try std.testing.expect(std.mem.startsWith(u8, merged, missing_cells));
    try std.testing.expect(std.mem.indexOf(u8, merged, "Q1 101 81 20") != null);
    try std.testing.expect(std.mem.indexOf(u8, merged, "Q4 140 100 40") != null);
    try std.testing.expect(std.mem.indexOf(u8, merged, "numeric accuracy") != null);
}

test "numeric recovery rejects broken prose but preserves readable rows and single-digit cells" {
    const alloc = std.testing.allocator;
    const broken = "T h e s e r v i c e n e t t e d 1 2 0 t i c k e t s a t $ 5 0 e a c h";
    const ocr = "The service netted 120 tickets at $50 each. The transcription preserves the complete sentence.";
    const config = TextQualityConfig{};
    try std.testing.expectEqual(OcrTextChoice.ocr, try chooseOcrTextForContentAlloc(
        alloc,
        broken,
        ocr,
        assessTextQuality(broken, config),
        assessTextQuality(ocr, config),
    ));
    const without_broken = try mergeOcrWithEmbeddedNumericRowsAlloc(alloc, broken, ocr);
    defer alloc.free(without_broken);
    try std.testing.expectEqualStrings(ocr, without_broken);

    const digit_cells = "A 1 2 3 4 5 6 7 8 9 1 2 3 4 5 6 7 8 9 1 2 3 4 5";
    const amounts = "Fees -12 -12 $500";
    const embedded = broken ++ "\nAccount Charges Credits\n" ++ digit_cells ++ "\n" ++ amounts;
    const merged = try mergeOcrWithEmbeddedNumericRowsAlloc(alloc, embedded, ocr);
    defer alloc.free(merged);
    try std.testing.expect(std.mem.indexOf(u8, merged, broken) == null);
    try std.testing.expect(std.mem.indexOf(u8, merged, "Account Charges Credits\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, merged, digit_cells) != null);
    try std.testing.expect(std.mem.indexOf(u8, merged, amounts) != null);
}

test "numeric recovery rejects short fragmented labels without counting numeric cells as prose" {
    const alloc = std.testing.allocator;
    const ocr = "Total 120. Total 120. Total 120. Total 120. These totals are verified and preserved in the transcription.";
    const broken_rows = [_][]const u8{
        "T o t a l 1 2 0",
        "T o t a l, 1 2 0",
        "T o t a l 1 2 0 1 2 0 1 2 0 1 2 0 1 2 0 1 2 0",
    };
    for (broken_rows) |broken| {
        const embedded = try std.fmt.allocPrint(alloc, "{s}\n{s}\n{s}\n{s}", .{ broken, broken, broken, broken });
        defer alloc.free(embedded);
        const recall = try numericTokenRecallAlloc(alloc, embedded, ocr);
        try std.testing.expectEqual(@as(usize, 0), recall.reference_count);
        try std.testing.expectEqual(OcrTextChoice.ocr, try chooseOcrTextForContentAlloc(
            alloc,
            embedded,
            ocr,
            assessTextQuality(embedded, .{}),
            assessTextQuality(ocr, .{}),
        ));
        const merged = try mergeOcrWithEmbeddedNumericRowsAlloc(alloc, embedded, ocr);
        defer alloc.free(merged);
        try std.testing.expectEqualStrings(ocr, merged);
    }

    const reliable = "A 1 2 3\nA B C 4 5 6\nFees -12 -12 $500\nAccount Charges Credits 7 8 9";
    const recall = try numericTokenRecallAlloc(alloc, reliable, "");
    try std.testing.expectEqual(@as(usize, 12), recall.reference_count);
    const merged = try mergeOcrWithEmbeddedNumericRowsAlloc(alloc, reliable, ocr);
    defer alloc.free(merged);
    try std.testing.expect(std.mem.indexOf(u8, merged, reliable) != null);
}

test "numeric recovery retains single letter class labels and their balances" {
    const alloc = std.testing.allocator;
    const embedded = "Class A Class B 101 201\nClass C Class D 102 202\nClass E Class F 103 203\nClass G Class H 104 204";
    const ocr = "The report describes the share classes and their balances. It summarizes the results in readable prose without reproducing the individual values.";
    const recall = try numericTokenRecallAlloc(alloc, embedded, ocr);
    try std.testing.expectEqual(@as(usize, 8), recall.reference_count);
    try std.testing.expectEqual(OcrTextChoice.embedded, try chooseOcrTextForContentAlloc(
        alloc,
        embedded,
        ocr,
        assessTextQuality(embedded, .{}),
        assessTextQuality(ocr, .{}),
    ));
    const damaged = "T h e s e r v i c e n e t t e d 1 2 0 t i c k e t s a t $ 5 0 e a c h\n" ++ embedded;
    const damaged_quality = assessTextQuality(damaged, .{});
    try std.testing.expect(damaged_quality.needsFallback());
    try std.testing.expectEqual(OcrTextChoice.ocr_with_embedded_numeric_rows, try chooseOcrTextForContentAlloc(
        alloc,
        damaged,
        ocr,
        damaged_quality,
        assessTextQuality(ocr, .{}),
    ));
    const merged = try mergeOcrWithEmbeddedNumericRowsAlloc(alloc, embedded, ocr);
    defer alloc.free(merged);
    try std.testing.expect(std.mem.indexOf(u8, merged, embedded) != null);

    // Consecutive uppercase columns and letter/value pairs are table structure.
    const labelled_cells = "A B C D 11 12 13 14\nGrade A 10 B 20 C 30 D 40";
    const cell_recall = try numericTokenRecallAlloc(alloc, labelled_cells, "");
    try std.testing.expectEqual(@as(usize, 8), cell_recall.reference_count);
    const merged_cells = try mergeOcrWithEmbeddedNumericRowsAlloc(alloc, labelled_cells, ocr);
    defer alloc.free(merged_cells);
    try std.testing.expect(std.mem.indexOf(u8, merged_cells, labelled_cells) != null);
}

test "numeric recovery preserves intact coefficients beside lowercase variable labels" {
    const alloc = std.testing.allocator;
    const embedded = "Coefficients a b c d 101 201 301 401\nCoefficients a b c d 102 202 302 402\nCoefficients a b c d 103 203 303 403";
    const ocr = "The table lists measured coefficients for several experiments, with each row describing four independent input parameters and their recorded observations.";
    const embedded_quality = assessTextQuality(embedded, .{});
    try std.testing.expect(embedded_quality.needsFallback());
    const recall = try numericTokenRecallAlloc(alloc, embedded, ocr);
    try std.testing.expectEqual(@as(usize, 12), recall.reference_count);
    try std.testing.expectEqual(OcrTextChoice.ocr_with_embedded_numeric_rows, try chooseOcrTextForContentAlloc(
        alloc,
        embedded,
        ocr,
        embedded_quality,
        assessTextQuality(ocr, .{}),
    ));
    const merged = try mergeOcrWithEmbeddedNumericRowsAlloc(alloc, embedded, ocr);
    defer alloc.free(merged);
    try std.testing.expect(std.mem.startsWith(u8, merged, ocr));
    try std.testing.expect(std.mem.indexOf(u8, merged, embedded) != null);
    const complete_recall = try numericTokenRecallAlloc(alloc, embedded, embedded);
    try std.testing.expectEqual(@as(f64, 1.0), complete_recall.recall);
}

test "numeric recovery separates intact values from broken digits and headers" {
    const alloc = std.testing.allocator;
    const embedded = "T o t a l 1 2 0 year 2025 balance -12 -12 $5 7.5%\nT o t a l\nFees 101";
    const ocr = "The readable transcription preserves the report's narrative but omits its numeric values.";
    const recall = try numericTokenRecallAlloc(alloc, embedded, ocr);
    try std.testing.expectEqual(@as(usize, 6), recall.reference_count);
    const merged = try mergeOcrWithEmbeddedNumericRowsAlloc(alloc, embedded, ocr);
    defer alloc.free(merged);
    try std.testing.expect(std.mem.indexOf(u8, merged, "2025 -12 -12 $5 7.5%\nFees 101") != null);
    try std.testing.expect(std.mem.indexOf(u8, merged, "T o t a l") == null);
    try std.testing.expect(std.mem.indexOf(u8, merged, "1 2 0") == null);

    const complete_ocr = ocr ++ " 2025 -12 -12 $5 7.5% 101";
    const complete = try mergeOcrWithEmbeddedNumericRowsAlloc(alloc, embedded, complete_ocr);
    defer alloc.free(complete);
    try std.testing.expectEqualStrings(complete_ocr, complete);
}

test "numeric recall limits preserve embedded text without exhausting scratch memory" {
    const recall = try numericTokenRecallAllocWithLimits(
        std.testing.allocator,
        "row 101 102 103",
        "row 101 102 103",
        2,
        100,
    );
    try std.testing.expect(!recall.complete);

    const occurrence_limited = try numericTokenRecallAllocWithLimits(
        std.testing.allocator,
        "101 101 101",
        "101 101 101",
        10,
        2,
    );
    try std.testing.expect(!occurrence_limited.complete);

    const merged = try mergeOcrWithEmbeddedNumericRowsWithLimitsAlloc(
        std.testing.allocator,
        "row 101 102 103",
        "row 101",
        2,
        100,
    );
    defer std.testing.allocator.free(merged);
    try std.testing.expect(std.mem.startsWith(u8, merged, "row 101"));
    try std.testing.expect(std.mem.indexOf(u8, merged, "row 101 102 103") != null);
}

test "PDF render quality warning preserves prior diagnostics and fallback reason" {
    const alloc = std.testing.allocator;
    var unit = Unit{
        .unit_id = try alloc.dupe(u8, "page-1"),
        .unit_type = try alloc.dupe(u8, "page"),
        .text = try alloc.dupe(u8, "text"),
        .method = try alloc.dupe(u8, "pdf_text"),
        .extraction_warning = try alloc.dupe(u8, "existing"),
    };
    defer unit.deinit(alloc);
    try recordPdfRenderQualityWarningAlloc(alloc, &unit, .{
        .png = @constCast(&.{}),
        .requested_dpi = 150,
        .effective_dpi = 150,
        .width = 1,
        .height = 1,
        .quality = .degraded,
        .diagnostics = @as(?pdf.PageRenderDiagnostics, .{
            .fallback_text_groups = 2,
            .first_fallback_reason = .outline_too_complex,
        }),
    });
    try std.testing.expectEqualStrings("existing;pdf_render_quality:degraded:fallback_groups=2:reason=outline_too_complex", unit.extraction_warning.?);
}

test "OCR meaningful content rejects punctuation while retaining text and table values" {
    try std.testing.expect(!hasMeaningfulOcrContent(""));
    try std.testing.expect(!hasMeaningfulOcrContent(" - … | "));
    try std.testing.expect(hasMeaningfulOcrContent("Revenue | 2025 | $42"));
    try std.testing.expect(hasMeaningfulOcrContent("扫描表格"));
}

test "OCR options parse configurable thresholds resolution model and explicit prompt" {
    const alloc = std.testing.allocator;
    var config = try parseConfig(alloc,
        \\{"ocr":{"mode":"always","prompt":"Preserve tables","render":{"dpi":200,"max_pixels":123456,"max_dimension":3072},"quality":{"min_chars":75,"max_replacement_ratio":0.1},"reader":{"provider":"antfly","model":"lightonai/LightOnOCR-3-0.8B"}}}
    );
    defer config.deinit(alloc);
    try std.testing.expect(config.ocr_enabled);
    try std.testing.expectEqual(OcrMode.always, config.ocr_mode);
    try std.testing.expectEqual(@as(u16, 200), config.ocr_render_dpi);
    try std.testing.expectEqual(@as(u64, 123456), config.ocr_max_rendered_pixels);
    try std.testing.expectEqual(@as(u32, 3072), config.ocr_max_rendered_dimension);
    try std.testing.expectEqual(@as(usize, 75), config.ocr_quality.min_chars);
    try std.testing.expectEqualStrings("lightonai/LightOnOCR-3-0.8B", config.ocr_model);
    try std.testing.expectEqualStrings("Preserve tables", config.ocr_prompt);
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc,
        \\{"ocr":{"render":{"max_pixels":100000001},"reader":{"provider":"antfly","model":"r"}}}
    ));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc,
        \\{"ocr":{"render":{"max_dimension":511},"reader":{"provider":"antfly","model":"r"}}}
    ));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc,
        \\{"ocr":{"render_dpi":200,"reader":{"provider":"antfly","model":"r"}}}
    ));
}

test "document extraction validates generator-backed OCR with generator contract" {
    const alloc = std.testing.allocator;
    var config = try parseConfig(alloc,
        \\{"ocr":{"prompt":"Transcribe exactly","generator":{"provider":"antfly","model":"google/gemma-4-mm"}}}
    );
    defer config.deinit(alloc);
    try std.testing.expectEqual(OcrExecutor.generator, config.ocr_executor);
    try std.testing.expectEqual(OcrPromptPolicy.generic, config.ocr_prompt_policy);
    try std.testing.expectEqualStrings("google/gemma-4-mm", config.ocr_model);
    try std.testing.expectEqualStrings("Transcribe exactly", effectiveOcrPrompt(config));
    try std.testing.expectEqual(
        @import("asset_producer.zig").ProducerType.generator,
        ocrProducerType(config),
    );

    try std.testing.expectError(
        error.DocumentExtractionModelRequired,
        parseConfig(alloc, "{\"ocr\":{\"generator\":{\"provider\":\"antfly\",\"model\":\"\"}}}"),
    );
}

test "OCR prompt policy follows the executor" {
    const alloc = std.testing.allocator;
    inline for (.{ "antflydb/Florence-2-base", "lightonai/LightOnOCR-3-0.8B", "monkt/paddleocr-onnx" }) |model| {
        var local = try parseConfig(alloc, "{\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"" ++ model ++ "\"}}}");
        defer local.deinit(alloc);
        try std.testing.expectEqual(OcrPromptPolicy.plain, local.ocr_prompt_policy);
        try std.testing.expectEqualStrings("", effectiveOcrPrompt(local));
    }

    // Hosted readers send their own read instruction for an empty prompt.
    var remote = try parseConfig(alloc,
        \\{"ocr":{"reader":{"provider":"openai","model":"gpt-4o"}}}
    );
    defer remote.deinit(alloc);
    try std.testing.expectEqualStrings("", effectiveOcrPrompt(remote));

    var generator = try parseConfig(alloc,
        \\{"ocr":{"generator":{"provider":"antfly","model":"ggml-org/gemma-4-E4B-it-GGUF"}}}
    );
    defer generator.deinit(alloc);
    try std.testing.expectEqualStrings(default_ocr_prompt, effectiveOcrPrompt(generator));

    var explicit = try parseConfig(alloc,
        \\{"ocr":{"prompt":"<OCR_WITH_REGION>","reader":{"provider":"antfly","model":"antflydb/Florence-2-base"}}}
    );
    defer explicit.deinit(alloc);
    try std.testing.expectEqualStrings("<OCR_WITH_REGION>", effectiveOcrPrompt(explicit));
}

test "generated text provider config is validated while parsing extraction config" {
    const alloc = std.testing.allocator;
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc,
        \\{"ocr":{"reader":{"model":"missing-provider"}}}
    ));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc,
        \\{"ocr":{"reader":{"provider":"antfyl","model":"reader"}}}
    ));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc,
        \\{"ocr":{"reader":{"provider":"antfly","model":"r","max_tokens":"many"}}}
    ));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc,
        \\{"ocr":{"reader":"not-an-object"}}
    ));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc,
        \\{"ocr":{"reader":{"provider":"antfly","model":"r"},"render":{"dpi":"150"}}}
    ));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc,
        \\{"ocr":{"reader":{"provider":"antfly","model":"r"},"quality":{"min_chars":"50"}}}
    ));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc,
        \\{"ocr":{"reader":{"provider":"antfly","model":"r"},"render":{"dp":150}}}
    ));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(alloc,
        \\{"ocr":{"reader":{"provider":"antfly","model":"r"},"quality":{"min_content_char":50}}}
    ));
}

test "OCR page request preserves explicit and generic reader prompts" {
    const alloc = std.testing.allocator;
    const unit = Unit{
        .unit_id = @constCast("page:000001"),
        .unit_type = @constCast("page"),
        .text = @constCast(""),
        .method = @constCast("pdf_ocr_pending"),
        .page_number = 1,
    };
    {
        const explicit = try ocrPagePartsJsonAlloc(alloc, .{ .ocr_model = "antflydb/Florence-2-base", .ocr_prompt = "custom instruction" }, "pdf", "application/pdf", unit, "png");
        defer alloc.free(explicit);
        try std.testing.expect(std.mem.indexOf(u8, explicit, "custom instruction") != null);
    }
    {
        const generic = try ocrPagePartsJsonAlloc(alloc, .{
            .ocr_config_json = "{\"provider\":\"openai\",\"model\":\"gpt-4o\"}",
            .ocr_model = "gpt-4o",
            .ocr_prompt_policy = .generic,
        }, "pdf", "application/pdf", unit, "png");
        defer alloc.free(generic);
        try std.testing.expect(std.mem.indexOf(u8, generic, "Render tables as Markdown") != null);
        try std.testing.expect(std.mem.indexOf(u8, generic, "page:000001") != null);
        try std.testing.expect(std.mem.indexOf(u8, generic, "cG5n") != null);
    }
}

test "OCR prompt echo detection covers Florence task and canonical prompts" {
    try std.testing.expect(isOcrPromptEcho(" <OCR>\n", florence_ocr_prompt));
    try std.testing.expect(isOcrPromptEcho("what is the text in the image", florence_ocr_prompt));
    // Local readers receive an empty prompt; Florence expands it to the same
    // canonical question.
    try std.testing.expect(isOcrPromptEcho("What is the text in the image?", ""));
    try std.testing.expect(isOcrPromptEcho("<OCR>", ""));
    try std.testing.expect(!isOcrPromptEcho("Invoice total: $123.45", ""));
    try std.testing.expect(isOcrPromptEcho("TRANSCRIBE this page faithfully!", "Transcribe this page faithfully."));
    try std.testing.expect(!isOcrPromptEcho("Invoice total: $123.45", florence_ocr_prompt));
}

test "OCR numeric hybrid preserves fragmented single-value lines" {
    const alloc = std.testing.allocator;
    const config = TextQualityConfig{};
    const embedded_text =
        \\T h e s e r v i c e n e t t e d 1 2 0 t i c k e t s a t $ 5 0 e a c h
        \\Classified references
        \\Alpha listing
        \\101
        \\Bravo listing
        \\202
        \\Charlie listing
        \\303
        \\Delta listing
        \\404
        \\Echo listing
        \\505
        \\Foxtrot listing
        \\606
        \\Golf listing
        \\707
        \\Hotel listing
        \\808
    ;
    const ocr_text = "The OCR transcription makes every classified listing readable and preserves the descriptive prose, but the small reference values are absent from the clearer transcription.";
    const embedded_quality = assessTextQuality(embedded_text, config);
    try std.testing.expect(embedded_quality.needsFallback());
    const ocr_quality = assessTextQuality(ocr_text, config);
    try std.testing.expectEqual(
        OcrTextChoice.ocr_with_embedded_numeric_rows,
        try chooseOcrTextForContentAlloc(alloc, embedded_text, ocr_text, embedded_quality, ocr_quality),
    );

    const merged = try mergeOcrWithEmbeddedNumericRowsAlloc(alloc, embedded_text, ocr_text);
    defer alloc.free(merged);
    const exact_ocr_prefix = std.mem.trimEnd(u8, ocr_text, &std.ascii.whitespace);
    try std.testing.expect(std.mem.startsWith(u8, merged, exact_ocr_prefix));
    inline for (.{ "101", "202", "303", "404", "505", "606", "707", "808" }) |value|
        try std.testing.expect(std.mem.indexOf(u8, merged, value) != null);
}

test "OCR numeric hybrid preserves signed duplicate values and source row context" {
    const alloc = std.testing.allocator;
    const embedded_text =
        \\Ledger
        \\-12
        \\-12
        \\+12
        \\Account Alpha 101 $40 5%
    ;
    const ocr_text = "Readable ledger transcription retained debit -12 and account 101.";

    const merged = try mergeOcrWithEmbeddedNumericRowsAlloc(alloc, embedded_text, ocr_text);
    defer alloc.free(merged);
    try std.testing.expect(std.mem.startsWith(u8, merged, ocr_text));
    try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, merged, "-12"));
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, merged, "+12"));
    try std.testing.expect(std.mem.indexOf(u8, merged, "Account Alpha 101 $40 5%") != null);
}

test "numeric hybrid bounds candidate accounting and preserves OCR provenance on fallback" {
    const candidate_limited = try numericTokenRecallAllocWithLimits(
        std.testing.allocator,
        "101 202",
        "101 101 101",
        10,
        2,
    );
    try std.testing.expect(!candidate_limited.complete);

    const ocr_text = "OCR retained 101";
    const merged = try mergeOcrWithEmbeddedNumericRowsWithLimitsAlloc(
        std.testing.allocator,
        "row 101 202",
        ocr_text,
        1,
        100,
    );
    defer std.testing.allocator.free(merged);
    try std.testing.expect(std.mem.startsWith(u8, merged, ocr_text));
    try std.testing.expect(std.mem.indexOf(u8, merged, "row 101 202") != null);
}

test "OCR selection rejects partial transcription without rejecting whitespace reconstruction" {
    const alloc = std.testing.allocator;
    const config = TextQualityConfig{};
    const partial = "Project Alpha retains the original delivery records.";
    const complete = partial ++
        " The supplier delivered all requested materials to the receiving warehouse." ++
        " Each package has a recorded destination and a responsible contact." ++
        " The following instructions describe inspection, storage, and dispatch.";
    var fragmented = std.ArrayListUnmanaged(u8).empty;
    defer fragmented.deinit(alloc);
    for (complete) |byte| {
        try fragmented.append(alloc, byte);
        try fragmented.append(alloc, '\n');
    }
    const embedded_quality = assessTextQuality(fragmented.items, config);
    const partial_quality = assessTextQuality(partial, config);
    try std.testing.expectEqual(
        OcrTextChoice.embedded,
        try chooseOcrTextForContentAlloc(alloc, fragmented.items, partial, embedded_quality, partial_quality),
    );
    try std.testing.expectEqual(
        OcrTextChoice.ocr,
        try chooseOcrTextForContentAlloc(alloc, fragmented.items, complete, embedded_quality, assessTextQuality(complete, config)),
    );
    // A shorter usable transcription can still replace genuinely undecodable
    // source text; the content-retention guard is not a blanket length rule.
    const undecodable = z17RepeatString("\u{fffd}", 200);
    try std.testing.expectEqual(
        OcrTextChoice.ocr,
        try chooseOcrTextForContentAlloc(alloc, undecodable, partial, assessTextQuality(undecodable, config), partial_quality),
    );
}

test "transcript spans locate provider segments inside the joined transcript" {
    const alloc = std.testing.allocator;
    const text = "Hello there. How are you? I am fine.";
    const segments = [_]TranscriptSegmentInput{
        .{ .text = " Hello there.", .start_ms = 0, .end_ms = 900 },
        .{ .text = "How are you?", .start_ms = 900, .end_ms = 1800 },
        .{ .text = "", .start_ms = 1800, .end_ms = 1800 },
        .{ .text = "I am fine.", .start_ms = 2000, .end_ms = 1500 },
        .{ .text = "never said", .start_ms = 3000, .end_ms = 4000 },
    };
    const spans = try transcriptSpansFromSegmentsAlloc(alloc, text, &segments);
    defer alloc.free(spans);
    try std.testing.expectEqual(@as(usize, 2), spans.len);
    try std.testing.expectEqual(TranscriptSpan{ .char_start = 0, .char_end = 12, .start_ms = 0, .end_ms = 900 }, spans[0]);
    try std.testing.expectEqual(TranscriptSpan{ .char_start = 13, .char_end = 25, .start_ms = 900, .end_ms = 1800 }, spans[1]);
}

test "transcript spans keep repeated untimed text separate and fall back to a valid phrase clock" {
    const alloc = std.testing.allocator;
    const words = [_]TranscriptWordInput{
        .{ .text = "Yes.", .start_ms = 10, .end_ms = 12 },
        .{ .text = "No.", .start_ms = 12, .end_ms = 12 },
    };
    const segments = [_]TranscriptSegmentInput{
        .{ .text = "Yes.", .start_ms = 10, .end_ms = 10 },
        .{ .text = "Yes. No.", .start_ms = 10, .end_ms = 20, .words = &words },
    };
    const spans = try transcriptSpansFromSegmentsAlloc(alloc, "Yes. Yes. No.", &segments);
    defer alloc.free(spans);
    try std.testing.expectEqual(@as(usize, 1), spans.len);
    try std.testing.expectEqual(TranscriptSpan{ .char_start = 5, .char_end = 13, .start_ms = 10, .end_ms = 20 }, spans[0]);
}

test "transcript spans use the phrase clock when words leave text uncovered" {
    const a = std.testing.allocator;
    const words = [_]TranscriptWordInput{
        .{ .text = "One.", .start_ms = 11, .end_ms = 12 },
        .{ .text = "Two.", .start_ms = 13, .end_ms = 14 },
    };
    for ([_][]const u8{ "Before One. Two.", "One. Between Two.", "One. Two. After" }) |text| {
        const spans = try transcriptSpansFromSegmentsAlloc(a, text, &.{.{ .text = text, .start_ms = 10, .end_ms = 20, .words = &words }});
        defer a.free(spans);
        try std.testing.expectEqual(@as(usize, 1), spans.len);
        try std.testing.expectEqual(TranscriptSpan{ .char_start = 0, .char_end = @intCast(text.len), .start_ms = 10, .end_ms = 20 }, spans[0]);
    }
}

test "transcript spans split a timed phrase at sentence ends using its words" {
    const alloc = std.testing.allocator;
    const text = "Okay, let's start. First item is the date. Any questions?";
    const words = [_]TranscriptWordInput{
        .{ .text = "Okay,", .start_ms = 0, .end_ms = 300 },
        .{ .text = "let's", .start_ms = 300, .end_ms = 600 },
        .{ .text = "start.", .start_ms = 600, .end_ms = 1000 },
        .{ .text = "First", .start_ms = 1400, .end_ms = 1700 },
        .{ .text = "item", .start_ms = 1700, .end_ms = 1900 },
        .{ .text = "is", .start_ms = 1900, .end_ms = 2000 },
        .{ .text = "the", .start_ms = 2000, .end_ms = 2100 },
        .{ .text = "date.", .start_ms = 2100, .end_ms = 2500 },
        .{ .text = "Any", .start_ms = 3000, .end_ms = 3200 },
        .{ .text = "questions?", .start_ms = 3200, .end_ms = 9000 },
    };
    const segments = [_]TranscriptSegmentInput{
        .{ .text = text, .start_ms = 0, .end_ms = 4000, .words = &words },
    };
    const spans = try transcriptSpansFromSegmentsAlloc(alloc, text, &segments);
    defer alloc.free(spans);
    try std.testing.expectEqual(@as(usize, 3), spans.len);
    try std.testing.expectEqual(TranscriptSpan{ .char_start = 0, .char_end = 18, .start_ms = 0, .end_ms = 1000 }, spans[0]);
    try std.testing.expectEqual(TranscriptSpan{ .char_start = 19, .char_end = 42, .start_ms = 1400, .end_ms = 2500 }, spans[1]);
    // Word timing never escapes the phrase it belongs to.
    try std.testing.expectEqual(TranscriptSpan{ .char_start = 43, .char_end = 57, .start_ms = 3000, .end_ms = 4000 }, spans[2]);

    // Words that cannot be located leave the phrase as one span.
    const stray = [_]TranscriptWordInput{.{ .text = "missing", .start_ms = 0, .end_ms = 100 }};
    const fallback = [_]TranscriptSegmentInput{
        .{ .text = text, .start_ms = 0, .end_ms = 4000, .words = &stray },
    };
    const single = try transcriptSpansFromSegmentsAlloc(alloc, text, &fallback);
    defer alloc.free(single);
    try std.testing.expectEqual(@as(usize, 1), single.len);
    try std.testing.expectEqual(TranscriptSpan{ .char_start = 0, .char_end = 57, .start_ms = 0, .end_ms = 4000 }, single[0]);
}

test "recordings in video containers take the transcription route" {
    // A browser recorder, Zoom or OBS writes WebM the server labels
    // video/webm; a phone writes MP4. Both carry the audio track the
    // decoder reads, so both must route to transcription rather than being
    // filed as an unsupported document.
    const ebml = "\x1a\x45\xdf\xa3\x01\x00\x00\x00\x00\x00\x00\x23";
    const mp4 = "\x00\x00\x00\x20ftypisom";
    try std.testing.expect(isAudioContent("video/webm", "", "", ebml));
    try std.testing.expect(isAudioContent("video/x-matroska", "", "", ebml));
    try std.testing.expect(isAudioContent("video/mp4", "", "", mp4));
    try std.testing.expect(isAudioContent("video/quicktime", "", "", mp4));
    // Unlabelled downloads are recognised by name or by signature.
    try std.testing.expect(isAudioContent("application/octet-stream", "call.webm", "", ""));
    try std.testing.expect(isAudioContent("application/octet-stream", "", "https://example.com/call.mkv?sig=1", ""));
    try std.testing.expect(isAudioContent("application/octet-stream", "", "", ebml));
    try std.testing.expect(isAudioContent("application/octet-stream", "", "", mp4));
    // The formats that were already routed keep working.
    try std.testing.expect(isAudioContent("audio/mpeg", "", "", ""));
    try std.testing.expect(isAudioContent("", "memo.m4a", "", ""));
    try std.testing.expect(isAudioContent("", "", "", "OggS"));
    try std.testing.expect(isAudioContent("", "", "", "RIFF\x00\x00\x00\x00WAVE"));
    // Documents still are not audio.
    try std.testing.expect(!isAudioContent("application/pdf", "report.pdf", "", "%PDF-1.4"));
    try std.testing.expect(!isAudioContent("text/plain", "notes.txt", "", "hello"));
}

test "speech no span claims blocks chunk attribution" {
    const alloc = std.testing.allocator;
    // The provider worded the middle phrase differently from its own
    // transcript, so it has no span. A chunk covering the whole transcript
    // holds that unclaimed speech: attributing it to the speaker on either
    // side would credit A with what B said.
    const text = "Hello. $20. Bye.";
    const segments = [_]TranscriptSegmentInput{
        .{ .text = "Hello.", .start_ms = 0, .end_ms = 500, .speaker = "A" },
        .{ .text = "twenty dollars.", .start_ms = 500, .end_ms = 1500, .speaker = "B" },
        .{ .text = "Bye.", .start_ms = 1500, .end_ms = 2000, .speaker = "A" },
    };
    const spans = try transcriptSpansFromSegmentsAlloc(alloc, text, &segments);
    defer alloc.free(spans);
    try std.testing.expectEqual(@as(usize, 2), spans.len);

    const TestChunk = struct {
        start_offset: ?u32 = null,
        end_offset: ?u32 = null,
        start_time_ms: ?f32 = null,
        end_time_ms: ?f32 = null,
        speaker_index: ?u8 = null,
        speakers: u8 = 0,
    };
    const unit = Unit{
        .unit_id = @constCast("audio:000001"),
        .unit_type = @constCast("audio"),
        .text = @constCast(text),
        .method = @constCast("transcription"),
        .transcript_spans = spans,
    };
    var chunks = [_]TestChunk{
        // The whole transcript, including the phrase nothing claims.
        .{ .start_offset = 0, .end_offset = 16 },
        // Just the opening, which one span covers completely.
        .{ .start_offset = 0, .end_offset = 6 },
        // The closing, reached across the unclaimed middle.
        .{ .start_offset = 12, .end_offset = 16 },
    };
    try applyTranscriptTiming(std.testing.allocator, unit, &chunks);

    try std.testing.expectEqual(@as(?u8, null), chunks[0].speaker_index);
    // Timing still brackets what is known, which is a true range.
    try std.testing.expectEqual(@as(?f32, 0), chunks[0].start_time_ms);
    try std.testing.expectEqual(@as(?f32, 2000), chunks[0].end_time_ms);
    try std.testing.expectEqual(@as(?u8, 0), chunks[1].speaker_index);
    try std.testing.expectEqual(@as(?u8, 0), chunks[2].speaker_index);
}

test "whitespace between phrases does not block attribution" {
    const alloc = std.testing.allocator;
    // Providers join phrases with spaces and punctuation of their own, and
    // a gap of those is not somebody else talking.
    const text = "Hello there.   And hello again.";
    const segments = [_]TranscriptSegmentInput{
        .{ .text = "Hello there.", .start_ms = 0, .end_ms = 500, .speaker = "A" },
        .{ .text = "And hello again.", .start_ms = 600, .end_ms = 1200, .speaker = "A" },
    };
    const spans = try transcriptSpansFromSegmentsAlloc(alloc, text, &segments);
    defer alloc.free(spans);

    const TestChunk = struct {
        start_offset: ?u32 = null,
        end_offset: ?u32 = null,
        start_time_ms: ?f32 = null,
        end_time_ms: ?f32 = null,
        speaker_index: ?u8 = null,
        speakers: u8 = 0,
    };
    const unit = Unit{
        .unit_id = @constCast("audio:000001"),
        .unit_type = @constCast("audio"),
        .text = @constCast(text),
        .method = @constCast("transcription"),
        .transcript_spans = spans,
    };
    var chunks = [_]TestChunk{.{ .start_offset = 0, .end_offset = @intCast(text.len) }};
    try applyTranscriptTiming(std.testing.allocator, unit, &chunks);
    try std.testing.expectEqual(@as(?u8, 0), chunks[0].speaker_index);
}

test "a repeated phrase after a mismatch stays untimed" {
    const alloc = std.testing.allocator;
    // The provider worded its own transcript differently, so the phrases
    // before this one could not be located and the cursor no longer marks
    // where the next phrase begins. "Yes." appears twice: pinning it to the
    // first occurrence would give the closing "Yes." the opening's moment
    // and speaker, so it is left untimed instead.
    const text = "Yes. $20. Yes.";
    const segments = [_]TranscriptSegmentInput{
        .{ .text = "Yeah.", .start_ms = 0, .end_ms = 500, .speaker = "A" },
        .{ .text = "twenty dollars.", .start_ms = 500, .end_ms = 1500, .speaker = "B" },
        .{ .text = "Yes.", .start_ms = 1500, .end_ms = 2000, .speaker = "A" },
    };
    const spans = try transcriptSpansFromSegmentsAlloc(alloc, text, &segments);
    defer alloc.free(spans);
    try std.testing.expectEqual(@as(usize, 0), spans.len);

    // A phrase that occurs only once is certainly the right one, so it
    // re-anchors the walk and what follows is timed again.
    const recovering = [_]TranscriptSegmentInput{
        .{ .text = "Yeah.", .start_ms = 0, .end_ms = 500, .speaker = "A" },
        .{ .text = "twenty dollars.", .start_ms = 500, .end_ms = 1500, .speaker = "B" },
        .{ .text = "No thanks.", .start_ms = 1500, .end_ms = 2000, .speaker = "A" },
        .{ .text = "Bye.", .start_ms = 2000, .end_ms = 2500, .speaker = "B" },
    };
    const recovered = try transcriptSpansFromSegmentsAlloc(alloc, "Yes. $20. No thanks. Bye.", &recovering);
    defer alloc.free(recovered);
    try std.testing.expectEqual(@as(usize, 2), recovered.len);
    try std.testing.expectEqual(@as(u32, 10), recovered[0].char_start);
    try std.testing.expectEqual(@as(u64, 1500), recovered[0].start_ms);
    try std.testing.expectEqual(@as(u32, 21), recovered[1].char_start);
    try std.testing.expectEqual(@as(u64, 2000), recovered[1].start_ms);

    // With every phrase located, a repeat is not ambiguous at all: the
    // cursor says which one is meant.
    const located = [_]TranscriptSegmentInput{
        .{ .text = "Yes.", .start_ms = 0, .end_ms = 500, .speaker = "A" },
        .{ .text = "$20.", .start_ms = 500, .end_ms = 1500, .speaker = "B" },
        .{ .text = "Yes.", .start_ms = 1500, .end_ms = 2000, .speaker = "A" },
    };
    const all = try transcriptSpansFromSegmentsAlloc(alloc, text, &located);
    defer alloc.free(all);
    try std.testing.expectEqual(@as(usize, 3), all.len);
    try std.testing.expectEqual(@as(u32, 0), all[0].char_start);
    try std.testing.expectEqual(@as(u32, 10), all[2].char_start);
    try std.testing.expectEqual(@as(u64, 1500), all[2].start_ms);
}

test "an unlocatable phrase costs only its own timing" {
    const alloc = std.testing.allocator;
    const text = "alpha alpha alpha. gamma gamma gamma.";
    const segments = [_]TranscriptSegmentInput{
        .{ .text = "alpha alpha alpha.", .start_ms = 0, .end_ms = 1000, .speaker = "A" },
        // The provider reworded this one, so it appears nowhere in the text.
        .{ .text = "beta beta beta.", .start_ms = 1000, .end_ms = 2000, .speaker = "B" },
        .{ .text = "gamma gamma gamma.", .start_ms = 2000, .end_ms = 3000, .speaker = "A" },
    };
    const spans = try transcriptSpansFromSegmentsAlloc(alloc, text, &segments);
    defer alloc.free(spans);

    try std.testing.expectEqual(@as(usize, 2), spans.len);
    try std.testing.expectEqual(@as(u32, 0), spans[0].char_start);
    try std.testing.expectEqual(@as(u64, 2000), spans[1].start_ms);
    try std.testing.expectEqual(@as(u32, 19), spans[1].char_start);
    // Both located phrases are the same speaker, numbered from what was found.
    try std.testing.expectEqual(@as(?u8, 0), spans[0].speaker_index);
    try std.testing.expectEqual(@as(?u8, 0), spans[1].speaker_index);
}

test "diarized phrases carry their speaker into spans and chunks" {
    const alloc = std.testing.allocator;
    const text = "alpha alpha alpha. beta beta beta. alpha again.";
    const segments = [_]TranscriptSegmentInput{
        .{ .text = "alpha alpha alpha.", .start_ms = 0, .end_ms = 1000, .speaker = "SPEAKER_00" },
        .{ .text = "beta beta beta.", .start_ms = 1000, .end_ms = 2000, .speaker = "SPEAKER_01" },
        // A provider that labels speakers its own way is numbered the same
        // way: in order of first appearance.
        .{ .text = "alpha again.", .start_ms = 2000, .end_ms = 3000, .speaker = "SPEAKER_00" },
    };
    const spans = try transcriptSpansFromSegmentsAlloc(alloc, text, &segments);
    defer alloc.free(spans);
    try std.testing.expectEqual(@as(usize, 3), spans.len);
    try std.testing.expectEqual(@as(?u8, 0), spans[0].speaker_index);
    try std.testing.expectEqual(@as(?u8, 1), spans[1].speaker_index);
    try std.testing.expectEqual(@as(?u8, 0), spans[2].speaker_index);
    try std.testing.expectEqual(@as(u8, 2), transcriptSpeakerCount(spans));

    var label_buf: [11]u8 = undefined;
    try std.testing.expectEqualStrings("SPEAKER_01", speakerLabel(&label_buf, 1));

    const TestChunk = struct {
        start_offset: ?u32 = null,
        end_offset: ?u32 = null,
        start_time_ms: ?f32 = null,
        end_time_ms: ?f32 = null,
        speaker_index: ?u8 = null,
        speakers: u8 = 0,
    };
    const unit = Unit{
        .unit_id = @constCast("audio:000001"),
        .unit_type = @constCast("audio"),
        .text = @constCast(text),
        .method = @constCast("transcription"),
        .transcript_spans = spans,
    };
    var chunks = [_]TestChunk{
        .{ .start_offset = 0, .end_offset = 18 },
        .{ .start_offset = 19, .end_offset = 33 },
        // Straddles the turn, so it belongs to neither speaker.
        .{ .start_offset = 0, .end_offset = 33 },
    };
    try applyTranscriptTiming(std.testing.allocator, unit, &chunks);
    try std.testing.expectEqual(@as(?u8, 0), chunks[0].speaker_index);
    try std.testing.expectEqual(@as(?u8, 1), chunks[1].speaker_index);
    try std.testing.expectEqual(@as(?u8, null), chunks[2].speaker_index);

    // An undiarized transcript leaves every chunk unattributed.
    const plain_segments = [_]TranscriptSegmentInput{
        .{ .text = "alpha alpha alpha.", .start_ms = 0, .end_ms = 1000 },
    };
    const plain_spans = try transcriptSpansFromSegmentsAlloc(alloc, text, &plain_segments);
    defer alloc.free(plain_spans);
    try std.testing.expectEqual(@as(?u8, null), plain_spans[0].speaker_index);
    try std.testing.expectEqual(@as(u8, 0), transcriptSpeakerCount(plain_spans));
}

test "transcript timing stamps chunks with the phrases they overlap" {
    const TestChunk = struct {
        start_offset: ?u32 = null,
        end_offset: ?u32 = null,
        start_time_ms: ?f32 = null,
        end_time_ms: ?f32 = null,
        speaker_index: ?u8 = null,
        speakers: u8 = 0,
    };
    var spans = [_]TranscriptSpan{
        .{ .char_start = 0, .char_end = 12, .start_ms = 0, .end_ms = 900 },
        .{ .char_start = 13, .char_end = 25, .start_ms = 900, .end_ms = 1800 },
        .{ .char_start = 26, .char_end = 36, .start_ms = 2000, .end_ms = 2600 },
    };
    const unit = Unit{
        .unit_id = @constCast("audio:000001"),
        .unit_type = @constCast("audio"),
        .text = @constCast("Hello there. How are you? I am fine."),
        .method = @constCast("transcription"),
        .transcript_spans = &spans,
    };
    var chunks = [_]TestChunk{
        .{ .start_offset = 0, .end_offset = 20 },
        .{ .start_offset = 20, .end_offset = 36 },
        .{ .start_offset = 12, .end_offset = 13 },
        .{},
    };
    try applyTranscriptTiming(std.testing.allocator, unit, &chunks);
    try std.testing.expectEqual(@as(?f32, 0), chunks[0].start_time_ms);
    try std.testing.expectEqual(@as(?f32, 1800), chunks[0].end_time_ms);
    try std.testing.expectEqual(@as(?f32, 900), chunks[1].start_time_ms);
    try std.testing.expectEqual(@as(?f32, 2600), chunks[1].end_time_ms);
    // The separator between phrases belongs to no span.
    try std.testing.expectEqual(@as(?f32, null), chunks[2].start_time_ms);
    try std.testing.expectEqual(@as(?f32, null), chunks[3].start_time_ms);

    const untimed = Unit{
        .unit_id = @constCast("document:000001"),
        .unit_type = @constCast("document"),
        .text = @constCast("plain"),
        .method = @constCast("text"),
    };
    var plain = [_]TestChunk{.{ .start_offset = 0, .end_offset = 5 }};
    try applyTranscriptTiming(std.testing.allocator, untimed, &plain);
    try std.testing.expectEqual(@as(?f32, null), plain[0].start_time_ms);
}

fn z17RepeatString(comptime bytes: []const u8, comptime repetitions: usize) *const [bytes.len * repetitions:0]u8 {
    const result = comptime blk: {
        @setEvalBranchQuota(@intCast(@min(std.math.maxInt(u32), 100000 +| (repetitions *| 16))));
        var repeated: [bytes.len * repetitions:0]u8 = undefined;
        for (0..repetitions) |i| @memcpy(repeated[i * bytes.len ..][0..bytes.len], bytes);
        repeated[bytes.len * repetitions] = 0;
        break :blk repeated;
    };
    return &result;
}

test "native text routes independently of OCR output thresholds and counts Unicode characters" {
    const alloc = std.testing.allocator;
    var config = try parseConfig(alloc,
        \\{"native_text":{"quality":{"min_chars":3}},"ocr":{"reader":{"provider":"antfly","model":"reader"},"quality":{"min_chars":50}}}
    );
    defer config.deinit(alloc);
    const native = NativeTextAssessment.init("世 界!", config.native_text, .auto);
    try std.testing.expect(!native.needs_ocr);
    try std.testing.expectEqual(@as(usize, 3), native.quality.non_whitespace_chars);
    try std.testing.expect(assessTextQuality("世 界!", config.ocr_quality).too_short);
    try std.testing.expect(NativeTextAssessment.init("世界", config.native_text, .auto).needs_ocr);
    try std.testing.expect(NativeTextAssessment.init("世 界!", config.native_text, .always).needs_ocr);
    config.native_text.quality.min_chars = 50;
    config.ocr_quality.min_chars = 1;
    try std.testing.expect(NativeTextAssessment.init("Readable text", config.native_text, .auto).needs_ocr);
    try std.testing.expect(!assessTextQuality("Readable text", config.ocr_quality).too_short);
    try std.testing.expect(assessTextQuality("     ", .{ .min_chars = 1 }).too_short);
    try std.testing.expect(assessTextQuality("\u{a0}\u{2003}\u{3000}", .{ .min_chars = 1 }).too_short);
    try std.testing.expectEqual(@as(usize, 2), assessTextQuality("世\u{3000}界", .{}).non_whitespace_chars);
}

test "document extraction dotted metadata fields preserve literal keys before traversal" {
    const a = std.testing.allocator;
    var config = try parseConfig(a,
        \\{"source":{"checksum_field":"file.sha256","filename_field":"file.name","etag_field":"file.etag","content_type_field":"file.mime","version_field":"file.version","last_modified_field":"file.modified"}}
    );
    defer config.deinit(a);
    try applySourceMetadataFromJson(a, &config,
        \\{"file.sha256":"literal","file.name":"original.pdf","file.etag":"etag","file.mime":"application/pdf","file.version":"1","file.modified":"today","file":{"sha256":"nested","name":"other.pdf"}}
    );
    try std.testing.expectEqualStrings("literal", config.checksum);
    try std.testing.expectEqualStrings("original.pdf", config.filename);
    try std.testing.expectEqualStrings("etag", config.etag);
    try std.testing.expectEqualStrings("application/pdf", config.content_type);
    try std.testing.expectEqualStrings("1", config.version);
    try std.testing.expectEqualStrings("today", config.last_modified);
    // A present non-string literal also retains the legacy no-value behavior.
    const parsed = try std.json.parseFromSlice(std.json.Value, a, "{\"a.b\":null,\"a\":{\"b\":\"nested\"}}", .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(?[]const u8, null), try dupeOptionalStringField(a, parsed.value.object, "a.b"));
}

test "document extraction checksum opt in requires verified identity then reuses relocation" {
    const a = std.testing.allocator;
    const old_json = "{\"source\":{\"checksum_field\":\"metadata.sha256\"}}";
    const new_json = "{\"content_type\":\"text/plain\",\"checksum_algorithm\":\"sha256\",\"source\":{\"checksum_field\":\"metadata.sha256\"}}";
    const digest = testRepeatedHexDigest('a');
    const row = try std.fmt.allocPrint(a, "{{\"metadata\":{{\"sha256\":\"{s}\"}}}}", .{digest});
    defer a.free(row);
    var old = try parseConfig(a, old_json);
    defer old.deinit(a);
    var new = try parseConfig(a, new_json);
    defer new.deinit(a);
    try applySourceMetadataFromJson(a, &old, row);
    try applySourceMetadataFromJson(a, &new, row);
    const legacy = (try metadataFingerprintAlloc(a, "https://old/a", old_json, old)).?;
    defer a.free(legacy);
    const verified = (try metadataFingerprintAlloc(a, "https://old/a", new_json, new)).?;
    defer a.free(verified);
    const moved = (try metadataFingerprintAlloc(a, "https://new/b", new_json, new)).?;
    defer a.free(moved);
    try std.testing.expect(!std.mem.eql(u8, legacy, verified));
    try std.testing.expectEqualStrings(verified, moved);
    // An unchanged legacy config cannot waive the opt-in integrity check.
    const legacy_same_config = (try metadataFingerprintLegacyAlloc(a, "https://old/a", new_json, new)).?;
    defer a.free(legacy_same_config);
    try std.testing.expect(!std.mem.eql(u8, legacy_same_config, verified));
    const wrong = testRepeatedHexDigest('b');
    try std.testing.expectError(error.DocumentChecksumMismatch, verifyChecksumDigestHex(new, &wrong));
}

test "document extraction verified fingerprints bind URL routing and resolved MIME" {
    const a = std.testing.allocator;
    const digest = testRepeatedHexDigest('a');
    const config: Config = .{ .checksum_algorithm = .sha256, .checksum = &digest, .content_type = "text/plain" };
    const downloaded: TestDownloadedContent = .{ .data = @constCast("<b>hello</b>"), .content_type = @constCast("text/plain") };
    var html_result = try extractDownloadedAlloc(a, downloaded, "https://old/file.html", config);
    defer html_result.deinit(a);
    var text_result = try extractDownloadedAlloc(a, downloaded, "https://old/file.txt", config);
    defer text_result.deinit(a);
    try std.testing.expect(!std.mem.eql(u8, html_result.units[0].text, text_result.units[0].text));

    const html = (try metadataFingerprintAlloc(a, "https://old/file.html?sig=1", "{}", config)).?;
    defer a.free(html);
    const moved = (try metadataFingerprintAlloc(a, "https://new/other.HTM#fragment", "{}", config)).?;
    defer a.free(moved);
    const text = (try metadataFingerprintAlloc(a, "https://old/file.txt", "{}", config)).?;
    defer a.free(text);
    try std.testing.expectEqualStrings(html, moved);
    try std.testing.expect(!std.mem.eql(u8, html, text));
    // MIME already selects text for both suffixes: retain relocation reuse.
    const markdown = (try metadataFingerprintAlloc(a, "https://new/notes.md", "{}", config)).?;
    defer a.free(markdown);
    try std.testing.expectEqualStrings(text, markdown);

    var unknown = config;
    unknown.content_type = "";
    try std.testing.expectEqual(@as(?[]u8, null), try metadataFingerprintAlloc(a, "https://old/file", "{}", unknown));
    const resolved_html = (try downloadedMetadataFingerprintAlloc(a, "https://old/file", "{}", unknown, "text/html")).?;
    defer a.free(resolved_html);
    const resolved_text = (try downloadedMetadataFingerprintAlloc(a, "https://old/file", "{}", unknown, "text/plain")).?;
    defer a.free(resolved_text);
    try std.testing.expect(!std.mem.eql(u8, resolved_html, resolved_text));
    const absent = (try downloadedMetadataFingerprintAlloc(a, "https://old/file", "{}", unknown, "")).?;
    defer a.free(absent);
    const absent_moved = (try downloadedMetadataFingerprintAlloc(a, "https://new/other", "{}", unknown, "")).?;
    defer a.free(absent_moved);
    try std.testing.expectEqualStrings(absent, absent_moved);
}

test "document extraction fingerprint binds custom extension routing" {
    const a = std.testing.allocator;
    var config = try parseConfig(a,
        \\{"checksum_algorithm":"sha256","content_type":"application/octet-stream","routes":[{"match":{"extension":["custom"]},"extractor":{"type":"text","unit":"note"}}]}
    );
    defer config.deinit(a);
    const digest = testRepeatedHexDigest('a');
    a.free(@constCast(config.checksum));
    config.checksum = try a.dupe(u8, &digest);
    const custom = (try metadataFingerprintAlloc(a, "https://old/file.custom", "{}", config)).?;
    defer a.free(custom);
    const moved = (try metadataFingerprintAlloc(a, "https://new/other.CUSTOM?x=1", "{}", config)).?;
    defer a.free(moved);
    const other = (try metadataFingerprintAlloc(a, "https://old/file.other", "{}", config)).?;
    defer a.free(other);
    try std.testing.expectEqualStrings(custom, moved);
    try std.testing.expect(!std.mem.eql(u8, custom, other));
}

test "OCR sampling configuration is strict and defaults to automatic" {
    const a = std.testing.allocator;
    var default = try parseConfig(a, "{}");
    defer default.deinit(a);
    try std.testing.expectEqual(ImageSamplingPolicy.auto, default.ocr_render_sampling);
    for ([_][]const u8{ "auto", "pdf", "smooth" }) |name| {
        const json = try std.json.Stringify.valueAlloc(a, .{ .ocr = .{ .reader = .{ .provider = "antfly", .model = "fixture" }, .render = .{ .sampling = name } } }, .{});
        defer a.free(json);
        var config = try parseConfig(a, json);
        defer config.deinit(a);
        try std.testing.expectEqualStrings(name, @tagName(config.ocr_render_sampling));
        const policy = renderPolicy(config);
        try std.testing.expectEqual(config.ocr_render_sampling.profile(), policy.resolved_profile);
        try std.testing.expectEqual(@as(u16, 3), policy.version);
    }
    for ([_][]const u8{ "123", "null", "\"nearest\"", "\"bicubic\"" }) |invalid| {
        const json = try std.mem.concat(a, u8, &.{ "{\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"fixture\"},\"render\":{\"sampling\":", invalid, "}}}" });
        defer a.free(json);
        try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(a, json));
    }
}

test "OCR sampling recipe identity changes even when config JSON is unchanged" {
    const a = std.testing.allocator;
    const base = Config{ .version = "v1", .ocr_enabled = true };
    const first = (try metadataFingerprintLegacyAlloc(a, "https://example.test/page.pdf", "{}", base)).?;
    defer a.free(first);
    var changed = base;
    changed.ocr_render_sampling = .pdf;
    const second = (try metadataFingerprintLegacyAlloc(a, "https://example.test/page.pdf", "{}", changed)).?;
    defer a.free(second);
    try std.testing.expect(!std.mem.eql(u8, first, second));
}

test "execution budgets preserve extraction fingerprints while model changes invalidate" {
    const a = std.testing.allocator;
    const recipe = "{\"content_type\":\"application/pdf\",\"version\":\"v1\",\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"reader@revision\",\"max_tokens\":512}}}";
    var config = try parseConfig(a, recipe);
    defer config.deinit(a);
    const before = (try metadataFingerprintAlloc(a, "https://example.test/source.pdf", recipe, config)).?;
    defer a.free(before);
    inline for (.{ "{\"max_output_tokens_per_item\":8192}", "{\"max_output_tokens_per_item\":64}", "{\"max_encoded_bytes_per_attachment\":1024}", "{\"max_encoded_bytes_per_attachment\":16777216}", "{\"max_ocr_recovery_regions\":1}", "{\"max_ocr_recovery_regions\":8}" }) |policy| {
        try applyExecutionPolicy(a, &config, policy);
        const after = (try metadataFingerprintAlloc(a, "https://example.test/source.pdf", recipe, config)).?;
        defer a.free(after);
        try std.testing.expectEqualStrings(before, after);
    }
    const changed = "{\"content_type\":\"application/pdf\",\"version\":\"v1\",\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"reader@new-revision\",\"max_tokens\":512}}}";
    var other = try parseConfig(a, changed);
    defer other.deinit(a);
    const fingerprint = (try metadataFingerprintAlloc(a, "https://example.test/source.pdf", changed, other)).?;
    defer a.free(fingerprint);
    try std.testing.expect(!std.mem.eql(u8, before, fingerprint));
}

test "content aware OCR visual descriptions support rolling and fixed PDF producers" {
    const a = std.testing.allocator;
    const prefix = "{\"route_preset\":\"explicit_only\",\"routes\":[{\"extractor\":{\"type\":\"pdf\"}}],\"ocr\":{\"mode\":\"visual_descriptions\",";
    const pin = "@0123456789abcdef0123456789abcdef01234567";
    inline for (.{ "reader", "generator" }, .{ "example/new-reader", "example/new-vision" }) |field, model| {
        const head = prefix ++ "\"" ++ field ++ "\":{\"provider\":\"antfly\",\"model\":\"" ++ model;
        var config = try parseConfig(a, head ++ pin ++ "\"}}}");
        defer config.deinit(a);
        try std.testing.expectEqual(OcrMode.visual_descriptions, config.ocr_mode);
        try std.testing.expect(config.ocr_prompt.len > 0);
        var rolling = try parseConfig(a, head ++ "\"}}}");
        defer rolling.deinit(a);
        try std.testing.expectEqualStrings(model, rolling.ocr_model);
        try applyExecutionPolicy(a, &rolling, "{\"ocr_reader_model\":\"next\"}");
        try std.testing.expectEqualStrings("next", rolling.ocr_model);
        try std.testing.expectEqualStrings("next", rolling.ocr_quality.configured_reader);
    }
}

test "content aware OCR visual descriptions keep external provider model names separate from configured identity" {
    const a = std.testing.allocator;
    const raw =
        \\{"route_preset":"explicit_only","routes":[{"extractor":{"type":"pdf"}}],"ocr":{"mode":"visual_descriptions","caption_format":"page","caption_revision":"0123456789abcdef0123456789abcdef01234567","generator":{"provider":"openai","model":"vision-2026"}}}
    ;
    var config = try parseConfig(a, raw);
    defer config.deinit(a);
    try std.testing.expectEqualStrings(@import("visual_descriptions.zig").page_prompt, config.ocr_prompt);
    try std.testing.expect(std.mem.indexOf(u8, config.ocr_config_json, "vision-2026@") == null);
    try std.testing.expect(std.mem.startsWith(u8, config.ocr_model, "openai/vision-2026@"));
    const pin = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    try applyExecutionPolicy(a, &config, "{\"ocr_reader_model\":\"next@" ++ pin ++ "\"}");
    try std.testing.expectEqualStrings("openai/next@" ++ pin, config.ocr_model);
    try std.testing.expect(std.mem.indexOf(u8, config.ocr_config_json, "\"model\":\"next\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, config.ocr_config_json, pin) == null);
    try applyExecutionPolicy(a, &config, "{\"ocr_reader_model\":\"rolling\"}");
    try std.testing.expectEqualStrings("openai/rolling", config.ocr_model);
    try std.testing.expectEqualStrings("openai/rolling", config.ocr_quality.configured_reader);
    try std.testing.expect(std.mem.indexOf(u8, config.ocr_config_json, "\"model\":\"rolling\"") != null);
    var plain = try parseConfig(a,
        \\{"route_preset":"explicit_only","routes":[{"extractor":{"type":"pdf"}}],"ocr":{"mode":"visual_descriptions","caption_format":"page","generator":{"provider":"openai","model":"rolling"}}}
    );
    defer plain.deinit(a);
    try std.testing.expectEqualStrings(config.ocr_model, plain.ocr_model);
}

test "visual descriptions cannot override the pinned generator or use constrained output" {
    const prefix =
        \\{"route_preset":"explicit_only","routes":[{"extractor":{"type":"pdf"}}],"ocr":{"mode":"visual_descriptions","caption_revision":"0123456789abcdef0123456789abcdef01234567","generator":{"provider":"anthropic","model":"vision"
    ;
    const a = std.testing.allocator;
    var valid = try parseConfig(a, prefix ++ "}}}");
    defer valid.deinit(a);
    inline for (.{ ",\"generator\":{\"provider\":\"openai\",\"model\":\"other\"}", ",\"output_schema\":{\"type\":\"string\"}", ",\"tool_output\":\"arguments\"" }) |field| {
        try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(a, prefix ++ field ++ "}}}"));
    }
}

test "captioning explicit selection is bounded and never broadens malformed criteria" {
    const a = std.testing.allocator;
    const prefix =
        \\{"route_preset":"explicit_only","routes":[{"extractor":{"type":"pdf"}}],"ocr":{"mode":"visual_descriptions","reader":{"provider":"antfly","model":"acme/photos@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},"caption_selection":"explicit","caption_pages":
    ;
    var config = try parseConfig(a, prefix ++ "[1,3,99]}}");
    defer config.deinit(a);
    for ([_]usize{ 1, 3, 99 }) |n| try std.testing.expect(config.native_text.captions.includes(n));
    for ([_]usize{ 2, 4, 100 }) |n| try std.testing.expect(!config.native_text.captions.includes(n));
    inline for (.{ "[]", "[0]", "[1,1]", "[3,2]", "[1.5]", "null" }) |bad| try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(a, prefix ++ bad ++ "}}"));
}

test "captioning explicit regions select only their pages and require grounded output" {
    const a = std.testing.allocator;
    const raw =
        \\{"route_preset":"explicit_only","routes":[{"extractor":{"type":"pdf"}}],"ocr":{"mode":"visual_descriptions","reader":{"provider":"antfly","model":"acme/photos@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},"caption_selection":"explicit","caption_regions":[{"page":3,"bbox":[0,0,400,400]}],
    ;
    var cfg = try parseConfig(a, raw ++ "\"caption_format\":\"grounding\"}}");
    defer cfg.deinit(a);
    try std.testing.expect(cfg.native_text.captions.includes(3) and !cfg.native_text.captions.includes(1));
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(a, raw ++ "\"caption_format\":\"page\"}}"));
}

test "content aware OCR is opt in and rejects non-boolean values" {
    const a = std.testing.allocator;
    var config = try parseConfig(a,
        \\{"ocr":{"reader":{"provider":"antfly","model":"fixture"},"content_aware":true}}
    );
    defer config.deinit(a);
    try std.testing.expect(config.content_aware);
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(a,
        \\{"ocr":{"reader":{"provider":"antfly","model":"fixture"},"content_aware":"true"}}
    ));
    var legacy = try parseConfig(a,
        \\{"ocr":{"reader":{"provider":"antfly","model":"fixture"}}}
    );
    defer legacy.deinit(a);
    try std.testing.expect(!legacy.content_aware);
    var h = std.crypto.hash.sha2.Sha256.init(.{});
    var g = h;
    hashRenderPolicy(&h, config);
    hashRenderPolicy(&g, legacy);
    try std.testing.expect(!std.mem.eql(u8, &h.finalResult(), &g.finalResult()));
}

test "content aware OCR caption success cannot clear missing literal evidence" {
    var page = Unit{ .unit_id = @constCast("page:1"), .unit_type = @constCast("page"), .page_number = 1, .method = @constCast("reader"), .text = &.{}, .ocr_attempted = true, .extraction_status = @constCast("completed_no_text"), .grounded_page_json = @constCast("{\"generated\":[{\"text\":\"photo\"}],\"missing\":[[10,10,30,30]]}") };
    try std.testing.expect(pageTasks(page).?.captioning == .completed);
    try std.testing.expect(pageTasks(page).?.ocr == .partial);
    try std.testing.expect(pageQuality(page).status == .needs_review);
    page.grounded_page_json = @constCast("{\"generated\":[{\"text\":\"photo\"}],\"missing\":[]}");
    try std.testing.expect(pageTasks(page).?.ocr == .completed);
}

test "content aware OCR detail caps are independent of the primary and full-page recovery" {
    const a = std.testing.allocator;
    inline for (.{ "64", "8192" }, .{ 64, 1024 }) |budget, expected| {
        const recipe = "{\"model\":\"primary\",\"max_tokens\":" ++ budget ++ "}";
        const config = Config{ .ocr_config_json = recipe, .ocr_recovery_model = "alternate" };
        const detail = (try recoveryInvocationConfigAlloc(a, config, true)).?;
        defer a.free(detail);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, detail, .{});
        defer parsed.deinit();
        try std.testing.expectEqualStrings("alternate", parsed.value.object.get("model").?.string);
        try std.testing.expectEqual(@as(i64, expected), parsed.value.object.get("max_tokens").?.integer);
        const full = (try recoveryReaderConfigAlloc(a, config)).?;
        defer a.free(full);
        try std.testing.expect(std.mem.endsWith(u8, full, budget ++ "}"));
        try std.testing.expectEqualStrings(recipe, config.ocr_config_json);
    }
}

test "content aware OCR literal preservation requires an Antfly grounded reader and physical producer" {
    const a = std.testing.allocator;
    const reader =
        \\{"ocr":{"reader":{"provider":"antfly","model":"org/model@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},"content_aware":true,"prompt":"grounding","preserve_from":
    ;
    var cfg = try parseConfig(a, reader ++ "\"units_v1\"}}");
    defer cfg.deinit(a);
    try std.testing.expectEqualStrings("units_v1", cfg.preserve_from);
    const prefix = reader ++ "\"units_v1\",\"compare_with\":";
    var many = try parseConfig(a, prefix ++ "[\"units_v2\",\"units_v3\"]}}");
    defer many.deinit(a);
    try std.testing.expectEqualStrings("units_v2", many.compare_with[0]);
    var ab = std.crypto.hash.sha2.Sha256.init(.{});
    var single = ab;
    hashRenderPolicy(&ab, many);
    hashRenderPolicy(&single, cfg);
    try std.testing.expect(!std.mem.eql(u8, &ab.finalResult(), &single.finalResult()));
    inline for (.{ "null", "\"a\"", "[]", "[\"units_v1\"]", "[\"a\",\"a\"]", "[\"a\",null]", "[\"a\",\"/b\"]", "[\"a\",\"b\",\"c\",\"d\",\"e\"]" }) |bad| {
        try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(a, prefix ++ bad ++ "}}"));
    }
    var h = std.crypto.hash.sha2.Sha256.init(.{});
    var g = h;
    hashRenderPolicy(&h, cfg);
    var legacy = cfg;
    legacy.preserve_from = "";
    hashRenderPolicy(&g, legacy);
    try std.testing.expect(!std.mem.eql(u8, &h.finalResult(), &g.finalResult()));
    inline for (.{ "null", "true", "\"\"", "\"../secret\"", "\"_privacy_document\"" }) |bad| {
        try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(a, reader ++ bad ++ "}}"));
    }
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(a,
        \\{"ocr":{"reader":{"provider":"openai","model":"fixture"},"content_aware":true,"prompt":"grounding","preserve_from":"units"}}
    ));
}

test "content aware OCR review policy is pinned bounded and distinct from the primary render" {
    const a = std.testing.allocator;
    const prefix =
        \\{"ocr":{"reader":{"provider":"antfly","model":"org/model@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},"content_aware":true,"prompt":"grounding","recovery_model":"org/big@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","render":{"dpi":150,"max_dimension":1600,"max_pixels":2000000},
    ;
    const detail =
        \\"recovery_render":{"dpi":240,"max_pixels":6000000,"max_dimension":2880}}}
    ;
    var cfg = try parseConfig(a, prefix ++ detail);
    defer cfg.deinit(a);
    try std.testing.expect(cfg.recovery_render.?.dpi == 240 and cfg.recovery_render.?.pixels == 6000000 and cfg.ocr_render_dpi == 150 and cfg.ocr_max_rendered_pixels == 2000000);
    inline for (.{ "\"corrections_field\":\"a.b\"", "\"recovery_render\":{\"max_pixels\":40000001}", "\"recovery_render\":{\"max_dimension\":8193}" }) |bad| {
        try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(a, prefix ++ bad ++ "}}"));
    }
}

test "content aware OCR routes only eligible hidden scans through pinned grounding" {
    const a = std.testing.allocator;
    const text = "This large embedded layer previously looked complete without reading the visible page.";
    var d = NativeTextDiagnostics{ .source_run_count = 2, .emitted_run_count = 2, .invisible_runs = 1, .has_nontext_visual = true, .semantic_coverage = .partial, .glyph_mappings = .{ .fallback = 60, .direct = 12 } };
    const model = "org/reader@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    inline for (.{ model, "org/mutable" }) |name| {
        var config = try parseConfig(a, "{\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"" ++ name ++ "\"},\"content_aware\":true,\"prompt\":\"grounding\"}}");
        defer config.deinit(a);
        const cfg = config.native_text;
        const assessment = NativeTextAssessment.init(text, cfg, .auto);
        try std.testing.expect(!assessment.needs_ocr);
        try std.testing.expectEqual(config.pinned_ocr_reader, assessment.corroborate(cfg, d));
        try std.testing.expect(!assessment.corroborate(.{}, d));
        try std.testing.expect(!NativeTextAssessment.init("short", cfg, .auto).corroborate(cfg, d));
        try std.testing.expect(!NativeTextAssessment.init(text, cfg, .always).corroborate(cfg, d));
        d.has_unrendered_annotations = true;
        try std.testing.expect(!assessment.corroborate(cfg, d));
        d.has_unrendered_annotations = false;
        d.invisible_runs = 0;
        try std.testing.expect(!assessment.corroborate(cfg, d));
        d.invisible_runs = 1;
        try applyExecutionPolicy(a, &config, "{\"ocr_reader_model\":\"" ++ model ++ "\"}");
        try std.testing.expect(assessment.corroborate(config.native_text, d));
        try std.testing.expectEqualStrings(model, config.ocr_quality.configured_reader);
        try std.testing.expectEqualStrings(model, config.ocr_quality.grounded_reader);
    }
}

test "content aware OCR checks a managed reader pin without changing the recovery route" {
    const a = std.testing.allocator;
    const route = "connections/vision/models/";
    const first = route ++ "hf:org/reader@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const next = route ++ "org/reader@bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const prefix = "{\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"";
    const suffix = "\"},\"content_aware\":true,\"prompt\":\"grounding\"}}";
    var config = try parseConfig(a, prefix ++ first ++ suffix);
    defer config.deinit(a);
    try std.testing.expect(config.native_text.corroborate_scans);
    try std.testing.expectEqualStrings(first, config.ocr_quality.grounded_reader);
    try std.testing.expectError(error.InvalidEnrichmentExecutionConfig, applyExecutionPolicy(a, &config, "{\"ocr_reader_model\":\"org/reader@bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\"}"));
    try applyExecutionPolicy(a, &config, "{\"ocr_reader_model\":\"" ++ next ++ "\"}");
    try std.testing.expect(config.native_text.corroborate_scans);
    try std.testing.expectEqualStrings(next, config.ocr_quality.grounded_reader);
    var mutable = try parseConfig(a, prefix ++ route ++ "org/reader" ++ suffix);
    defer mutable.deinit(a);
    try std.testing.expect(!mutable.native_text.corroborate_scans);
    try std.testing.expectError(error.InvalidDocumentExtractionConfig, parseConfig(a, prefix ++ first ++ "\"},\"recovery_model\":\"org/other@bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\"}}"));
}

test "content aware OCR model rotation changes the invocation without changing the grounding recipe" {
    const a = std.testing.allocator;
    const rev = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const pin = "@" ++ rev;
    const recipe = "{\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"owner/read" ++ pin ++ "\",\"api_url\":\"https://inference.example\"},\"recovery_model\":\"owner/recover" ++ pin ++ "\",\"content_aware\":true,\"prompt\":\"grounding\"}}";
    var cfg = try parseConfig(a, recipe);
    defer cfg.deinit(a);
    try std.testing.expectError(error.InvalidEnrichmentExecutionConfig, applyExecutionPolicy(a, &cfg, "{\"ocr_reader_model\":\"owner/unstable@bad\"}"));
    try applyExecutionPolicy(a, &cfg, "{\"ocr_reader_model\":\"owner/new" ++ pin ++ "\",\"ocr_recovery_model\":\"owner/large" ++ pin ++ "\",\"max_output_tokens_per_item\":8192}");
    try std.testing.expectEqualStrings("owner/new" ++ pin, cfg.ocr_quality.grounded_reader);
    try std.testing.expectEqualStrings("owner/new" ++ pin, cfg.ocr_model);
    const raw = (try recoveryReaderConfigAlloc(a, cfg)).?;
    defer a.free(raw);
    try std.testing.expect(std.mem.indexOf(u8, raw, "owner/large" ++ pin) != null);
    try std.testing.expect(std.mem.indexOf(u8, raw, "https://inference.example") != null);
    try std.testing.expect(std.mem.indexOf(u8, raw, "8192") != null);
}

test "content aware OCR model rotation validates provider IDs for media adapters" {
    const a = std.testing.allocator;
    var config = try parseConfig(a,
        \\{"transcription":{"transcriber":{"provider":"cloudflare","account_id":"account","model":"@cf/openai/whisper"}}}
    );
    defer config.deinit(a);
    try std.testing.expectError(error.InvalidEnrichmentExecutionConfig, applyExecutionPolicy(a, &config,
        \\{"invocation_model":"@cf/openai/whisper@fake"}
    ));
    try std.testing.expectError(error.InvalidEnrichmentExecutionConfig, applyExecutionPolicy(a, &config,
        \\{"invocation_model":"@cf/cloudflare/clef"}
    ));
    try applyExecutionPolicy(a, &config,
        \\{"invocation_model":"@cf/openai/whisper-large-v3-turbo"}
    );
    try std.testing.expectEqualStrings(
        \\{"provider":"cloudflare","account_id":"account","model":"@cf/openai/whisper-large-v3-turbo"}
    , config.transcription_config_json);
}

test "content aware OCR detector rotation keeps render identity and changes the detection cache model" {
    const a = std.testing.allocator;
    const pin = "@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const recipe = "{\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"owner/read" ++ pin ++ "\"},\"detector\":{\"provider\":\"antfly\",\"model\":\"owner/old" ++ pin ++ "\"},\"content_aware\":true,\"prompt\":\"grounding\"}}";
    var cfg = try parseConfig(a, recipe);
    defer cfg.deinit(a);
    var before = std.crypto.hash.sha2.Sha256.init(.{});
    hashRenderPolicy(&before, cfg);
    try applyExecutionPolicy(a, &cfg, "{\"ocr_detector_model\":\"owner/new" ++ pin ++ "\"}");
    var after = std.crypto.hash.sha2.Sha256.init(.{});
    hashRenderPolicy(&after, cfg);
    try std.testing.expectEqual(before.finalResult(), after.finalResult());
    try std.testing.expectEqualStrings("owner/new" ++ pin, cfg.detector_model);
    try std.testing.expect(std.mem.indexOf(u8, cfg.detector_json, "owner/new") != null);
    try std.testing.expectEqualStrings("owner/read" ++ pin, cfg.ocr_model);
}

test "content aware OCR standalone transcription replacement does not require a PDF reader" {
    const a = std.testing.allocator;
    var cfg = try parseConfig(a, "{\"transcription\":{\"transcriber\":{\"provider\":\"antfly\",\"model\":\"owner/audio\"}}}");
    defer cfg.deinit(a);
    try applyExecutionPolicy(a, &cfg, "{\"invocation_model\":\"owner/next@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"}");
    try std.testing.expect(std.mem.indexOf(u8, cfg.transcription_config_json, "owner/next@") != null);
    try std.testing.expectError(error.InvalidEnrichmentExecutionConfig, applyExecutionPolicy(a, &cfg, "{\"ocr_detector_model\":\"owner/det@bad\"}"));
}

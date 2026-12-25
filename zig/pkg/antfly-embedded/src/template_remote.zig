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
const hbs = @import("handlebars");
const template_mod = @import("template.zig");
const pdf_mod = @import("antfly_pdf");
const scraping = @import("antfly_scraping");
const common_secrets = @import("common/secrets.zig");
const platform_time = @import("antfly_platform").time;

const Allocator = std.mem.Allocator;

pub const RenderError = error{
    PermanentPromptFailure,
    TransientPromptFailure,
};

const FatalRenderError = error{
    Canceled,
    Timeout,
    OutOfMemory,
};

const PdfOperation = enum { extract_text, render_first_page_png };
const PdfFailure = struct {
    local: ?anyerror = null,
    name_bytes: [127]u8 = @splat(0),
    name_len: u8 = 0,
    fatal: ?FatalRenderError = null,

    fn fromError(err: anyerror) @This() {
        return .{ .local = err, .fatal = switch (err) {
            error.Canceled => error.Canceled,
            error.Timeout => error.Timeout,
            error.OutOfMemory => error.OutOfMemory,
            else => null,
        } };
    }

    fn name(self: *const @This()) []const u8 {
        return if (self.local) |err| @errorName(err) else self.name_bytes[0..self.name_len];
    }
};
const PdfOutcome = union(enum) { bytes: []u8, failure: PdfFailure };

/// Borrowed for synchronous rendering. A template can issue many downloads
/// from a single row, each of which may wait on an earlier download.
pub const FetchGuard = struct {
    ptr: *anyopaque,
    check: *const fn (*anyopaque) anyerror!void,
};

const RenderContext = struct {
    alloc: Allocator,
    pdf_backend: ?pdf_mod.Backend = null,
    remote_content: ?*const scraping.RemoteContentConfig = null,
    secret_store: ?*common_secrets.FileStore = null,
    io: ?std.Io = null,
    connections: ?*scraping.ConnectionCache = null,
    deadline_ns: ?u64 = null,
    cancellation: ?scraping.CancellationToken = null,
    remote_bytes_remaining: u64,
    max_media_parts: ?usize = null,
    retry_hint: ?RetryHintObserver = null,
    fetch_guard: ?FetchGuard = null,
    emitted_media_parts: usize = 0,
    fatal_error: ?anyerror = null,

    fn pdfBytes(self: *@This(), bytes: []const u8, operation: PdfOperation) PdfOutcome {
        const options = @import("build_options");
        const shared = @hasDecl(options, "shared_pdf_templates") and options.shared_pdf_templates;
        if (shared and self.pdf_backend == null) {
            const client = @import("antfly_pdf_backend_client");
            const outcome = client.compute(self.alloc, bytes, switch (operation) {
                .extract_text => .extract_text,
                .render_first_page_png => .render_first_page_png,
            }) catch |err| return .{ .failure = .fromError(err) };
            return switch (outcome) {
                .bytes => |value| .{ .bytes = value },
                .failure => |value| .{ .failure = .{
                    .name_bytes = value.error_name,
                    .name_len = @intCast(value.error_name_len),
                    .fatal = switch (value.status) {
                        .out_of_memory => error.OutOfMemory,
                        .canceled => error.Canceled,
                        .timeout => error.Timeout,
                        else => null,
                    },
                } },
            };
        }
        // A shared production default must not refer to source backend
        // factories: even storing their pointers retains the complete renderer.
        // Explicit overrides still work without adding a second default owner.
        if (shared) {
            return callPdfBackend(self.alloc, self.pdf_backend.?, bytes, operation);
        } else {
            return callPdfBackend(self.alloc, self.pdf_backend orelse pdf_mod.Backend.system(), bytes, operation);
        }
    }
};

fn callPdfBackend(allocator: Allocator, backend: pdf_mod.Backend, bytes: []const u8, operation: PdfOperation) PdfOutcome {
    const result = switch (operation) {
        .extract_text => backend.extractText(allocator, bytes),
        .render_first_page_png => backend.renderFirstPagePng(allocator, bytes),
    } catch |err| return .{ .failure = .fromError(err) };
    return .{ .bytes = result };
}

fn pdfBytesForHelper(arena: Allocator, render_ctx: *RenderContext, bytes: []const u8, operation: PdfOperation) !union(enum) { bytes: []u8, directive: []const u8 } {
    return switch (render_ctx.pdfBytes(bytes, operation)) {
        .bytes => |value| .{ .bytes = value },
        .failure => |failure| blk: {
            if (failure.fatal) |err| {
                _ = latchFatalRenderError(render_ctx, err);
                return err;
            }
            break :blk .{ .directive = try template_mod.formatErrorDirective(arena, 0, failure.name()) };
        },
    };
}
pub const RetryHintObserver = @import("template_inspection.zig").RetryHintObserver;

pub const RenderConfig = struct {
    /// Optional explicit backend override (including source-only test backends).
    /// Native production roots select their compiled default in pdfBytes.
    pdf_backend: ?pdf_mod.Backend = null,
    remote_content: ?*const scraping.RemoteContentConfig = null,
    secret_store: ?*common_secrets.FileStore = null,
    /// Request-scoped I/O used by remote template helpers when provided.
    io: ?std.Io = null,
    /// Object-store connections that outlive this request, when the caller has them.
    connections: ?*scraping.ConnectionCache = null,
    /// Absolute monotonic request deadline shared by every remote helper.
    deadline_ns: ?u64 = null,
    /// Operation cancellation shared by template evaluation and every remote
    /// transport it invokes.
    cancellation: ?scraping.CancellationToken = null,
    max_media_parts: ?usize = null,
    retry_hint: ?RetryHintObserver = null,
    fetch_guard: ?FetchGuard = null,
};

pub const default_remote_fetch_max_download_size_bytes: u64 = 100 * 1024 * 1024;

const remote_fetch_security = scraping.ContentSecurityConfig{
    .block_private_ips = true,
    .max_download_size_bytes = default_remote_fetch_max_download_size_bytes,
};

fn remoteByteBudget(remote_content: ?*const scraping.RemoteContentConfig) !u64 {
    var snapshot = if (remote_content) |cfg| try cfg.acquire() else null;
    defer if (snapshot) |*held| held.deinit();

    const configured = if (snapshot) |held|
        if (held.config.security) |security| security.max_download_size_bytes else null
    else
        null;
    // An explicit operator setting may raise or lower the budget; the default
    // applies only when nothing is configured.
    return configured orelse default_remote_fetch_max_download_size_bytes;
}

test "template remote byte budget reads the reloadable config snapshot" {
    const Harness = struct {
        config: scraping.RemoteContentConfig,
        releases: usize = 0,

        fn acquire(context: *anyopaque, output: *scraping.RemoteContentConfig.Snapshot) callconv(.c) scraping.RemoteContentConfig.RemoteContentRuntime.AcquireStatus {
            const self: *@This() = @ptrCast(@alignCast(context));
            output.* = .{
                .config = &self.config,
                .context = context,
                .release_fn = release,
            };
            return .ok;
        }

        fn release(context: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(context));
            self.releases += 1;
        }

        fn health(_: *anyopaque) scraping.RemoteContentConfig.RuntimeHealth {
            return .{
                .generation = 1,
                .hash = @as([32]u8, @splat(0)),
                .last_reload_failed = false,
                .stale_snapshot = false,
                .reload_successes = 0,
                .reload_failures = 0,
            };
        }
    };

    var harness = Harness{
        .config = .{ .security = .{ .max_download_size_bytes = 4096 } },
    };
    var facade = scraping.RemoteContentConfig{
        .security = .{ .max_download_size_bytes = 8192 },
        .runtime = .{
            .context = &harness,
            .acquire_fn = Harness.acquire,
            .health_fn = Harness.health,
        },
    };

    try std.testing.expectEqual(@as(u64, 4096), try remoteByteBudget(&facade));
    try std.testing.expectEqual(@as(usize, 1), harness.releases);
    harness.config.security.?.max_download_size_bytes = 1024 * 1024 * 1024;
    try std.testing.expectEqual(@as(u64, 1024 * 1024 * 1024), try remoteByteBudget(&facade));
    harness.config.security.?.max_download_size_bytes = null;
    try std.testing.expectEqual(default_remote_fetch_max_download_size_bytes, try remoteByteBudget(&facade));
}

pub fn renderJsonToText(
    alloc: Allocator,
    template_source: []const u8,
    json_doc: []const u8,
) ![]const u8 {
    return try renderJsonToTextWithConfig(alloc, template_source, json_doc, .{});
}

pub fn renderJsonToTextWithConfig(
    alloc: Allocator,
    template_source: []const u8,
    json_doc: []const u8,
    config: RenderConfig,
) ![]const u8 {
    var render_ctx = RenderContext{
        .alloc = alloc,
        .pdf_backend = config.pdf_backend,
        .remote_content = config.remote_content,
        .secret_store = config.secret_store,
        .io = config.io,
        .connections = config.connections,
        .deadline_ns = config.deadline_ns,
        .cancellation = config.cancellation,
        .remote_bytes_remaining = try remoteByteBudget(config.remote_content),
        .max_media_parts = config.max_media_parts,
        .retry_hint = config.retry_hint,
        .fetch_guard = config.fetch_guard,
    };
    try ensureRenderActive(&render_ctx);

    var helper_arena_state = std.heap.ArenaAllocator.init(alloc);
    defer helper_arena_state.deinit();
    const helper_arena = helper_arena_state.allocator();

    var extra_helpers: hbs.HelperMap = .{};
    try extra_helpers.put(helper_arena, "remoteMedia", hbs.Helper.withData(&remoteMediaHelper, @ptrCast(&render_ctx)));
    try extra_helpers.put(helper_arena, "remotePDF", hbs.Helper.withData(&remotePdfHelper, @ptrCast(&render_ctx)));
    try extra_helpers.put(helper_arena, "remoteText", hbs.Helper.withData(&remoteTextHelper, @ptrCast(&render_ctx)));

    const rendered = try template_mod.renderDocumentWithHelpers(alloc, template_source, json_doc, &extra_helpers);
    return try completeRenderedText(alloc, rendered, &render_ctx);
}

fn completeRenderedText(alloc: Allocator, rendered: []const u8, render_ctx: *const RenderContext) ![]const u8 {
    ensureRenderActive(render_ctx) catch |err| {
        alloc.free(rendered);
        return err;
    };
    return rendered;
}

fn ensureRenderActive(render_ctx: *const RenderContext) !void {
    if (render_ctx.fatal_error) |err| return err;
    if (render_ctx.io) |io| try io.checkCancel();
    if (render_ctx.cancellation) |token| try token.check();
    if (render_ctx.deadline_ns) |deadline_ns| {
        if (platform_time.monotonicNs() >= deadline_ns) return error.Timeout;
    }
}

fn latchFatalRenderError(render_ctx: *RenderContext, err: anyerror) bool {
    const fatal: FatalRenderError = switch (err) {
        error.Canceled => error.Canceled,
        error.Timeout => error.Timeout,
        error.OutOfMemory => error.OutOfMemory,
        else => return false,
    };
    if (render_ctx.fatal_error == null) render_ctx.fatal_error = fatal;
    return true;
}

fn beginRemoteHelper(ctx: hbs.HelperContext) !void {
    const render_ctx = renderContext(ctx) orelse return;
    ensureRenderActive(render_ctx) catch |err| {
        _ = latchFatalRenderError(render_ctx, err);
        return err;
    };
}

fn finishRemoteHelperError(ctx: hbs.HelperContext, err: anyerror) void {
    if (renderContext(ctx)) |render_ctx| _ = latchFatalRenderError(render_ctx, err);
}

pub fn renderJsonToValidatedTextWithConfig(
    alloc: Allocator,
    template_source: []const u8,
    json_doc: []const u8,
    config: RenderConfig,
) ![]const u8 {
    const rendered = try renderJsonToTextWithConfig(alloc, template_source, json_doc, config);
    errdefer alloc.free(rendered);
    try validateRenderedTemplate(alloc, rendered);
    return rendered;
}

pub fn renderJsonToParts(
    alloc: Allocator,
    template_source: []const u8,
    json_doc: []const u8,
) ![]template_mod.ContentPart {
    return try renderJsonToPartsWithConfig(alloc, template_source, json_doc, .{});
}

pub fn renderJsonToPartsWithConfig(
    alloc: Allocator,
    template_source: []const u8,
    json_doc: []const u8,
    config: RenderConfig,
) ![]template_mod.ContentPart {
    const rendered = try renderJsonToTextWithConfig(alloc, template_source, json_doc, config);
    defer alloc.free(rendered);
    try validateRenderedTemplate(alloc, rendered);
    return try template_mod.textToParts(alloc, rendered);
}

pub const validateRenderedTemplate = @import("template_inspection.zig").validateRenderedTemplate;

fn remoteMediaHelper(ctx: hbs.HelperContext) anyerror!hbs.Value {
    try beginRemoteHelper(ctx);
    return remoteMediaHelperImpl(ctx) catch |err| {
        finishRemoteHelperError(ctx, err);
        return err;
    };
}

fn remoteMediaHelperImpl(ctx: hbs.HelperContext) anyerror!hbs.Value {
    const url = ctx.hash.get("url") orelse return .{ .safe_string = "" };
    const url_str = switch (url) {
        .string => |s| s,
        else => return .{ .safe_string = "" },
    };
    if (url_str.len == 0) return .{ .safe_string = "" };

    const mode = if (ctx.hash.get("mode")) |value| switch (value) {
        .string => |s| s,
        else => "raw",
    } else "raw";

    const render_ctx = renderContext(ctx) orelse {
        const result = try template_mod.formatErrorDirective(ctx.arena, 0, "remoteMedia missing HTTP context");
        return .{ .safe_string = result };
    };
    if (scraping.data_uri.hasScheme(url_str)) {
        if (mediaPartLimitReached(render_ctx)) return .{ .safe_string = "" };
        const decoded_size = scraping.dataUriDecodedSize(url_str) catch |err| {
            if (latchFatalRenderError(render_ctx, err)) return err;
            const result = try formatRemoteFetchErrorDirective(ctx.arena, err);
            return .{ .safe_string = result };
        };
        chargeRemoteBytes(render_ctx, @intCast(decoded_size)) catch |err| {
            if (latchFatalRenderError(render_ctx, err)) return err;
            const result = try formatRemoteFetchErrorDirective(ctx.arena, err);
            return .{ .safe_string = result };
        };
        const result = try std.fmt.allocPrint(ctx.arena, "<<<dotprompt:media:url {s}>>>", .{url_str});
        noteEmittedMediaPart(render_ctx);
        return .{ .safe_string = result };
    }

    // `mode=extract` produces text for PDFs and therefore does not consume a
    // media part. Other modes can be rejected before I/O once the cap is hit.
    const extract_mode = std.mem.eql(u8, mode, "extract");
    if (!extract_mode and mediaPartLimitReached(render_ctx)) return .{ .safe_string = "" };

    const credential_name = credentialName(ctx) catch |err| {
        const result = try formatRemoteFetchErrorDirective(ctx.arena, err);
        return .{ .safe_string = result };
    };
    const fetched = downloadRemoteContentOutcomeAlloc(render_ctx, url_str, credential_name) catch |err| {
        std.log.warn("remoteMedia fetch failed error={s}", .{@errorName(err)});
        if (latchFatalRenderError(render_ctx, err)) return err;
        const result = try formatRemoteFetchErrorDirective(ctx.arena, err);
        return .{ .safe_string = result };
    };
    if (fetched == .http_error) {
        const result = try template_mod.formatErrorDirective(ctx.arena, fetched.http_error.status, fetched.http_error.message);
        return .{ .safe_string = result };
    }
    defer if (fetched == .ok) {
        var response = fetched.ok;
        response.deinit(render_ctx.alloc);
    };

    const response = fetched.ok;
    const is_pdf = std.mem.eql(u8, response.content_type, "application/pdf");
    if (is_pdf and extract_mode) {
        const extracted = switch (try pdfBytesForHelper(ctx.arena, render_ctx, response.data, .extract_text)) {
            .bytes => |value| value,
            .directive => |value| return .{ .safe_string = value },
        };
        defer render_ctx.alloc.free(extracted);
        return .{ .string = try ctx.arena.dupe(u8, extracted) };
    }
    if (mediaPartLimitReached(render_ctx)) return .{ .safe_string = "" };
    if (is_pdf and std.mem.eql(u8, mode, "render")) {
        const png_bytes = switch (try pdfBytesForHelper(ctx.arena, render_ctx, response.data, .render_first_page_png)) {
            .bytes => |value| value,
            .directive => |value| return .{ .safe_string = value },
        };
        defer render_ctx.alloc.free(png_bytes);

        const encoded_len = std.base64.standard.Encoder.calcSize(png_bytes.len);
        const encoded = try ctx.arena.alloc(u8, encoded_len);
        _ = std.base64.standard.Encoder.encode(encoded, png_bytes);
        const result = try std.fmt.allocPrint(ctx.arena, "<<<dotprompt:media:url data:image/png;base64,{s}>>>", .{encoded});
        noteEmittedMediaPart(render_ctx);
        return .{ .safe_string = result };
    }

    const encoded_len = std.base64.standard.Encoder.calcSize(response.data.len);
    const encoded = try ctx.arena.alloc(u8, encoded_len);
    _ = std.base64.standard.Encoder.encode(encoded, response.data);

    const result = try std.fmt.allocPrint(ctx.arena, "<<<dotprompt:media:url data:{s};base64,{s}>>>", .{
        response.content_type,
        encoded,
    });
    noteEmittedMediaPart(render_ctx);
    return .{ .safe_string = result };
}

fn chargeRemoteBytes(render_ctx: *RenderContext, bytes: u64) !void {
    if (bytes > render_ctx.remote_bytes_remaining) return error.StreamTooLong;
    render_ctx.remote_bytes_remaining -= bytes;
}

fn mediaPartLimitReached(render_ctx: *const RenderContext) bool {
    const limit = render_ctx.max_media_parts orelse return false;
    return render_ctx.emitted_media_parts >= limit;
}

fn noteEmittedMediaPart(render_ctx: *RenderContext) void {
    if (render_ctx.max_media_parts != null) render_ctx.emitted_media_parts += 1;
}

fn renderContext(ctx: hbs.HelperContext) ?*RenderContext {
    const userdata = ctx.userdata orelse return null;
    return @ptrCast(@alignCast(userdata));
}

fn remoteTextHelper(ctx: hbs.HelperContext) anyerror!hbs.Value {
    try beginRemoteHelper(ctx);
    return remoteTextHelperImpl(ctx) catch |err| {
        finishRemoteHelperError(ctx, err);
        return err;
    };
}

fn remoteTextHelperImpl(ctx: hbs.HelperContext) anyerror!hbs.Value {
    const url = ctx.hash.get("url") orelse return .{ .string = "" };
    const url_str = switch (url) {
        .string => |s| s,
        else => return .{ .string = "" },
    };
    if (url_str.len == 0) return .{ .string = "" };

    const render_ctx = renderContext(ctx) orelse {
        const result = try template_mod.formatErrorDirective(ctx.arena, 0, "remoteText missing HTTP context");
        return .{ .safe_string = result };
    };

    const credential_name = credentialName(ctx) catch |err| {
        const result = try formatRemoteFetchErrorDirective(ctx.arena, err);
        return .{ .safe_string = result };
    };
    const fetched = downloadRemoteContentOutcomeAlloc(render_ctx, url_str, credential_name) catch |err| {
        if (latchFatalRenderError(render_ctx, err)) return err;
        const result = try formatRemoteFetchErrorDirective(ctx.arena, err);
        return .{ .safe_string = result };
    };
    if (fetched == .http_error) {
        const result = try template_mod.formatErrorDirective(ctx.arena, fetched.http_error.status, fetched.http_error.message);
        return .{ .safe_string = result };
    }
    defer if (fetched == .ok) {
        var response = fetched.ok;
        response.deinit(render_ctx.alloc);
    };

    const response = fetched.ok;
    if (!std.mem.startsWith(u8, response.content_type, "text/")) {
        const result = try template_mod.formatErrorDirective(ctx.arena, 0, "remoteText requires a text/* response");
        return .{ .safe_string = result };
    }

    const text_copy = try ctx.arena.dupe(u8, response.data);
    return .{ .string = text_copy };
}

/// Deprecated compatibility helper. Prefer document_extraction for durable PDF
/// ingestion or remoteMedia for template-time multimodal inference input.
fn remotePdfHelper(ctx: hbs.HelperContext) anyerror!hbs.Value {
    try beginRemoteHelper(ctx);
    return remotePdfHelperImpl(ctx) catch |err| {
        finishRemoteHelperError(ctx, err);
        return err;
    };
}

fn remotePdfHelperImpl(ctx: hbs.HelperContext) anyerror!hbs.Value {
    const url = ctx.hash.get("url") orelse return .{ .safe_string = "" };
    const url_str = switch (url) {
        .string => |s| s,
        else => return .{ .safe_string = "" },
    };
    if (url_str.len == 0) return .{ .safe_string = "" };

    const render_ctx = renderContext(ctx) orelse {
        const result = try template_mod.formatErrorDirective(ctx.arena, 0, "remotePDF missing HTTP context");
        return .{ .safe_string = result };
    };

    const credential_name = credentialName(ctx) catch |err| {
        const result = try formatRemoteFetchErrorDirective(ctx.arena, err);
        return .{ .safe_string = result };
    };
    const fetched = downloadRemoteContentOutcomeAlloc(render_ctx, url_str, credential_name) catch |err| {
        if (latchFatalRenderError(render_ctx, err)) return err;
        const result = try formatRemoteFetchErrorDirective(ctx.arena, err);
        return .{ .safe_string = result };
    };
    if (fetched == .http_error) {
        const result = try template_mod.formatErrorDirective(ctx.arena, fetched.http_error.status, fetched.http_error.message);
        return .{ .safe_string = result };
    }
    defer if (fetched == .ok) {
        var response = fetched.ok;
        response.deinit(render_ctx.alloc);
    };

    const response = fetched.ok;
    if (std.mem.startsWith(u8, response.content_type, "text/")) {
        const text_copy = try ctx.arena.dupe(u8, response.data);
        return .{ .string = text_copy };
    }

    if (std.mem.eql(u8, response.content_type, "application/pdf")) {
        const extracted = switch (try pdfBytesForHelper(ctx.arena, render_ctx, response.data, .extract_text)) {
            .bytes => |value| value,
            .directive => |value| return .{ .safe_string = value },
        };
        defer render_ctx.alloc.free(extracted);
        return .{ .string = try ctx.arena.dupe(u8, extracted) };
    }

    const result = try template_mod.formatErrorDirective(ctx.arena, 0, "remotePDF requires an application/pdf response");
    return .{ .safe_string = result };
}

fn credentialName(ctx: hbs.HelperContext) !?[]const u8 {
    const value = ctx.hash.get(template_mod.remote_credentials_argument) orelse return null;
    return switch (value) {
        .string => |text| if (text.len > 0) text else error.InvalidCredentialName,
        else => error.InvalidCredentialName,
    };
}

fn formatRemoteFetchErrorDirective(alloc: Allocator, err: anyerror) ![]const u8 {
    // Preserve the transport's retry disposition when Handlebars requires an
    // error directive. Report transient transport failures explicitly as
    // unavailable while preserving the original cause in the directive.
    if (httpx.isRetryableTransportError(err))
        return template_mod.formatErrorDirective(alloc, 503, @errorName(err));
    return switch (err) {
        error.StreamTooLong => try template_mod.formatErrorDirective(alloc, 413, @errorName(err)),
        error.InvalidGcsUrl, error.InvalidAzureUrl => try template_mod.formatErrorDirective(alloc, 400, @errorName(err)),
        error.PathNotAllowed => try template_mod.formatErrorDirective(alloc, 403, @errorName(err)),
        error.HttpCredentialNotFoundOrOutOfScope,
        error.UnsupportedRemoteContentCredential,
        error.CredentialDestinationNotAllowed,
        error.GcsConnectionNotFoundOrOutOfScope,
        error.AmbiguousGcsConnection,
        error.AzureConnectionNotFoundOrOutOfScope,
        error.AmbiguousAzureConnection,
        error.S3CredentialNotFoundOrOutOfScope,
        error.InvalidCredentialName,
        => try template_mod.formatErrorDirective(alloc, 403, @errorName(err)),
        else => try template_mod.formatErrorDirective(alloc, 0, @errorName(err)),
    };
}

fn downloadRemoteContentOutcomeAlloc(
    render_ctx: *RenderContext,
    url: []const u8,
    credential_name: ?[]const u8,
) !scraping.DownloadOutcome {
    if (render_ctx.remote_bytes_remaining == 0) return error.StreamTooLong;
    var snapshot = if (render_ctx.remote_content) |remote_content| try remote_content.acquire() else null;
    defer if (snapshot) |*held| held.deinit();
    const remote_content = if (snapshot) |*held| held.config else null;
    var resolved = try resolveRemoteContentFetchOptions(render_ctx.alloc, remote_content, render_ctx.secret_store, url, credential_name);
    defer resolved.deinit(render_ctx.alloc);
    const fetch_budget = @min(
        resolved.security.max_download_size_bytes orelse default_remote_fetch_max_download_size_bytes,
        render_ctx.remote_bytes_remaining,
    );
    resolved.security.max_download_size_bytes = fetch_budget;
    const download_context = try remoteFetchDownloadContext(render_ctx, &resolved.security);
    // Check after credential resolution and before releasing any document URL.
    // Keep the original denial even if a helper turns a fetch error into text.
    if (render_ctx.fetch_guard) |guard| {
        guard.check(guard.ptr) catch |err| {
            render_ctx.fatal_error = err;
            return err;
        };
    }
    const outcome = (if (resolved.gcs_connection) |*connection|
        gcsDownloadOutcome(render_ctx.alloc, download_context, url, &resolved.security, connection)
    else if (resolved.azure_connection) |*connection|
        azureDownloadOutcome(render_ctx.alloc, download_context, url, &resolved.security, connection)
    else if (download_context) |context|
        scraping.downloadContentOutcomeAllocWithHeadersAndContext(
            render_ctx.alloc,
            context,
            url,
            &resolved.security,
            if (resolved.s3_credentials) |*creds| creds else null,
            resolved.http_headers,
        )
    else
        scraping.downloadContentOutcomeAllocWithHeaders(
            render_ctx.alloc,
            url,
            &resolved.security,
            if (resolved.s3_credentials) |*creds| creds else null,
            resolved.http_headers,
        )) catch |err| {
        switch (err) {
            error.StreamTooLong, error.ResponseTooLarge => render_ctx.remote_bytes_remaining = 0,
            else => {},
        }
        return err;
    };
    errdefer if (outcome == .ok) {
        var response = outcome.ok;
        response.deinit(render_ctx.alloc);
    };
    try chargeDownloadOutcome(render_ctx, outcome, fetch_budget);
    return outcome;
}

fn chargeDownloadOutcome(
    render_ctx: *RenderContext,
    outcome: scraping.DownloadOutcome,
    fetch_budget: u64,
) !void {
    const downloaded_bytes: u64 = switch (outcome) {
        .ok => |downloaded| @intCast(downloaded.data.len),
        .http_error => |http_error| http_error.downloaded_bytes,
    };
    if (downloaded_bytes > fetch_budget) {
        render_ctx.remote_bytes_remaining = 0;
        return error.StreamTooLong;
    }
    render_ctx.remote_bytes_remaining -= downloaded_bytes;
    if (outcome == .http_error) {
        const failure = outcome.http_error;
        if (failure.status == 408 or failure.status == 425 or failure.status == 429 or (failure.status >= 500 and failure.status <= 599)) {
            if (render_ctx.retry_hint) |observer| if (failure.retry_after_ms) |milliseconds| observer.note(milliseconds);
        }
    }
}

fn remoteFetchDownloadContext(
    render_ctx: *const RenderContext,
    security: *const scraping.ContentSecurityConfig,
) !?scraping.DownloadContext {
    if (render_ctx.io == null and render_ctx.deadline_ns == null and render_ctx.cancellation == null) return null;
    const io = render_ctx.io orelse return error.MissingRemoteFetchIo;
    return .{
        .io = io,
        .connections = render_ctx.connections,
        // Leave this null when there is no request deadline. HTTP/S3 still
        // apply their configured ceiling; file:// can safely use caller-owned
        // cancellation without pretending std.Io files support a deadline.
        .timeout_ms = if (render_ctx.deadline_ns != null)
            try requestBoundedRemoteFetchTimeoutMs(
                security.download_timeout_seconds,
                render_ctx.deadline_ns,
                platform_time.monotonicNs(),
            )
        else
            null,
        .cancellation = render_ctx.cancellation,
    };
}

test "template remote requires explicit IO for cancellable downloads" {
    var canceled = std.atomic.Value(bool).init(false);
    const token = scraping.CancellationToken.fromAtomic(&canceled);
    const security: scraping.ContentSecurityConfig = .{};
    var render_ctx: RenderContext = .{
        .alloc = std.testing.allocator,
        .pdf_backend = pdf_mod.Backend.system(),
        .cancellation = token,
        .remote_bytes_remaining = default_remote_fetch_max_download_size_bytes,
    };

    try std.testing.expectError(error.MissingRemoteFetchIo, remoteFetchDownloadContext(&render_ctx, &security));

    render_ctx.io = std.Io.Threaded.global_single_threaded.io();
    const context = (try remoteFetchDownloadContext(&render_ctx, &security)) orelse
        return error.TestUnexpectedResult;
    try context.cancellation.?.check();
    canceled.store(true, .release);
    try std.testing.expectError(error.Canceled, context.cancellation.?.check());
}

fn requestBoundedRemoteFetchTimeoutMs(
    configured_seconds: ?u32,
    deadline_ns: ?u64,
    now_ns: u64,
) !u64 {
    const configured_ms: u64 = if (configured_seconds) |seconds|
        if (seconds == 0) 0 else @as(u64, seconds) * 1000
    else
        30_000;
    const deadline = deadline_ns orelse return configured_ms;
    if (now_ns >= deadline) return error.Timeout;
    const remaining_ns = deadline - now_ns;
    const remaining_ms = @max(
        @as(u64, 1),
        (remaining_ns +| std.time.ns_per_ms - 1) / std.time.ns_per_ms,
    );
    if (configured_ms == 0) return remaining_ms;
    return @min(configured_ms, remaining_ms);
}

test "template remote request deadline bounds configured download timeout" {
    const now_ns: u64 = 10 * std.time.ns_per_s;

    try std.testing.expectEqual(
        @as(u64, 30_000),
        try requestBoundedRemoteFetchTimeoutMs(null, null, now_ns),
    );
    try std.testing.expectEqual(
        @as(u64, 7_000),
        try requestBoundedRemoteFetchTimeoutMs(7, null, now_ns),
    );
    try std.testing.expectEqual(
        @as(u64, 1_500),
        try requestBoundedRemoteFetchTimeoutMs(7, now_ns + 1_500 * std.time.ns_per_ms, now_ns),
    );
    try std.testing.expectEqual(
        @as(u64, 30_000),
        try requestBoundedRemoteFetchTimeoutMs(null, now_ns + 40 * std.time.ns_per_s, now_ns),
    );
    try std.testing.expectEqual(
        @as(u64, 1_500),
        try requestBoundedRemoteFetchTimeoutMs(0, now_ns + 1_500 * std.time.ns_per_ms, now_ns),
    );
    try std.testing.expectEqual(
        @as(u64, 1),
        try requestBoundedRemoteFetchTimeoutMs(7, now_ns + 1, now_ns),
    );
    try std.testing.expectError(
        error.Timeout,
        requestBoundedRemoteFetchTimeoutMs(7, now_ns, now_ns),
    );
}

test "fatal helper errors survive Handlebars error swallowing" {
    const alloc = std.testing.allocator;
    var render_ctx = RenderContext{
        .alloc = alloc,
        .pdf_backend = pdf_mod.Backend.system(),
        .remote_bytes_remaining = default_remote_fetch_max_download_size_bytes,
    };

    const FatalHelper = struct {
        fn call(ctx: hbs.HelperContext) anyerror!hbs.Value {
            const active = renderContext(ctx).?;
            _ = latchFatalRenderError(active, error.Timeout);
            return error.Timeout;
        }
    };

    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    var helpers: hbs.HelperMap = .{};
    try helpers.put(arena_state.allocator(), "fatal", hbs.Helper.withData(&FatalHelper.call, @ptrCast(&render_ctx)));

    const rendered = try template_mod.renderDocumentWithHelpers(alloc, "{{fatal}}", "{}", &helpers);
    try std.testing.expectEqualStrings("", rendered);
    try std.testing.expectError(error.Timeout, completeRenderedText(alloc, rendered, &render_ctx));
}

test "render completion rechecks the absolute deadline" {
    const alloc = std.testing.allocator;
    const render_ctx = RenderContext{
        .alloc = alloc,
        .pdf_backend = pdf_mod.Backend.system(),
        .deadline_ns = platform_time.monotonicNs(),
        .remote_bytes_remaining = default_remote_fetch_max_download_size_bytes,
    };
    const rendered = try alloc.dupe(u8, "rendered");
    try std.testing.expectError(error.Timeout, completeRenderedText(alloc, rendered, &render_ctx));
}

pub fn downloadRemoteContentOutcomeAllocWithConfig(
    alloc: Allocator,
    remote_content: ?*const scraping.RemoteContentConfig,
    secret_store: ?*common_secrets.FileStore,
    url: []const u8,
    credential_name: ?[]const u8,
) !scraping.DownloadOutcome {
    return try downloadRemoteContentOutcomeAllocWithRenderConfig(alloc, .{
        .remote_content = remote_content,
        .secret_store = secret_store,
    }, url, credential_name);
}

/// Fetch one document-extraction source under the same execution, security,
/// credential, cancellation, deadline, and byte-budget contract as template
/// remote helpers.
pub fn downloadRemoteContentOutcomeAllocWithRenderConfig(
    alloc: Allocator,
    config: RenderConfig,
    url: []const u8,
    credential_name: ?[]const u8,
) !scraping.DownloadOutcome {
    var render_ctx = RenderContext{
        .alloc = alloc,
        .pdf_backend = config.pdf_backend,
        .remote_content = config.remote_content,
        .secret_store = config.secret_store,
        .io = config.io,
        .connections = config.connections,
        .deadline_ns = config.deadline_ns,
        .cancellation = config.cancellation,
        .remote_bytes_remaining = try remoteByteBudget(config.remote_content),
        .max_media_parts = config.max_media_parts,
        .retry_hint = config.retry_hint,
        .fetch_guard = config.fetch_guard,
    };
    try ensureRenderActive(&render_ctx);
    return try downloadRemoteContentOutcomeAlloc(&render_ctx, url, credential_name);
}

const RemoteContentDownloadExecutor = *const fn (
    Allocator,
    []const u8,
    ?*const scraping.ContentSecurityConfig,
    ?*const scraping.S3CredentialsConfig,
    ?[]const scraping.HTTPHeader,
) anyerror!scraping.DownloadOutcome;

fn downloadRemoteContentOutcomeAllocWithExecutor(
    alloc: Allocator,
    remote_content: ?*const scraping.RemoteContentConfig,
    secret_store: ?*common_secrets.FileStore,
    url: []const u8,
    credential_name: ?[]const u8,
    executor: RemoteContentDownloadExecutor,
) !scraping.DownloadOutcome {
    var snapshot = if (remote_content) |configured| try configured.acquire() else null;
    defer if (snapshot) |*held| held.deinit();
    const effective_remote_content = if (snapshot) |*held| held.config else null;
    var resolved = try resolveRemoteContentFetchOptions(alloc, effective_remote_content, secret_store, url, credential_name);
    defer resolved.deinit(alloc);
    return try executor(
        alloc,
        url,
        &resolved.security,
        if (resolved.s3_credentials) |*creds| creds else null,
        resolved.http_headers,
    );
}

const ResolvedRemoteContentFetchOptions = struct {
    security: scraping.ContentSecurityConfig = remote_fetch_security,
    s3_credentials: ?scraping.S3CredentialsConfig = null,
    http_headers: ?[]scraping.HTTPHeader = null,
    gcs_connection: ?scraping.GcsContentConnection = null,
    azure_connection: ?scraping.AzureContentConnection = null,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        if (self.s3_credentials) |*creds| creds.deinit(alloc);
        if (self.gcs_connection) |*connection| {
            connection.credentials.deinit(alloc);
            if (connection.endpoint) |value| alloc.free(value);
            if (connection.project_id) |value| alloc.free(value);
        }
        if (self.azure_connection) |*connection| connection.credentials.deinit(alloc);
        if (self.http_headers) |headers| {
            for (headers) |header| {
                alloc.free(@constCast(header.name));
                alloc.free(@constCast(header.value));
            }
            alloc.free(headers);
        }
        self.* = undefined;
    }
};

fn resolveRemoteContentFetchOptions(
    alloc: Allocator,
    remote_content: ?*const scraping.RemoteContentConfig,
    secret_store: ?*common_secrets.FileStore,
    url: []const u8,
    credential_name: ?[]const u8,
) !ResolvedRemoteContentFetchOptions {
    const parsed = std.Uri.parse(url) catch {
        const cfg = remote_content orelse return .{};
        return .{ .security = effectiveRemoteContentSecurity(cfg, null) };
    };
    const cfg = remote_content orelse {
        if (isUriScheme(parsed, "gs")) return error.GcsConnectionNotFoundOrOutOfScope;
        if (isAzureScheme(parsed)) return error.AzureConnectionNotFoundOrOutOfScope;
        if (credential_name != null and isUriScheme(parsed, "s3")) return error.S3CredentialNotFoundOrOutOfScope;
        if (credential_name != null and (isUriScheme(parsed, "http") or isUriScheme(parsed, "https"))) {
            return error.HttpCredentialNotFoundOrOutOfScope;
        }
        return .{};
    };
    if (isUriScheme(parsed, "gs")) {
        var location = try scraping.parseGcsLocationAlloc(alloc, url);
        defer location.deinit(alloc);
        const selected = try selectGcsConnection(cfg, &location, credential_name);
        return .{
            .security = effectiveRemoteContentSecurity(cfg, null),
            .gcs_connection = try resolveGcsConnection(alloc, secret_store, selected),
        };
    }
    if (isAzureScheme(parsed)) {
        var location = try scraping.parseAzureLocationAlloc(alloc, url);
        defer location.deinit(alloc);
        const selected = try selectAzureConnection(cfg, &location, credential_name);
        return .{
            .security = effectiveRemoteContentSecurity(cfg, null),
            .azure_connection = try resolveAzureConnection(alloc, secret_store, selected),
        };
    }
    if (isUriScheme(parsed, "s3")) {
        const selected = try selectS3Credential(alloc, cfg, secret_store, parsed, credential_name);
        if (credential_name != null and selected == null) return error.S3CredentialNotFoundOrOutOfScope;
        if (selected) |value| {
            return .{
                .security = effectiveRemoteContentSecurity(cfg, value.credential.security),
                .s3_credentials = try resolveSelectedS3Credential(alloc, secret_store, value),
            };
        }
        return .{
            .security = effectiveRemoteContentSecurity(cfg, null),
        };
    }
    if (isUriScheme(parsed, "http") or isUriScheme(parsed, "https")) {
        const credential = try selectHttpCredential(cfg, parsed, credential_name);
        return .{
            .security = effectiveRemoteContentSecurity(cfg, if (credential) |creds| creds.security else null),
            .http_headers = if (credential) |creds| try resolveHttpHeaders(alloc, secret_store, creds) else null,
        };
    }
    return .{ .security = effectiveRemoteContentSecurity(cfg, null) };
}

fn gcsDownloadOutcome(alloc: Allocator, context: ?scraping.DownloadContext, url: []const u8, security: *const scraping.ContentSecurityConfig, connection: *const scraping.GcsContentConnection) !scraping.DownloadOutcome {
    return .{ .ok = try scraping.downloadGcsContentAlloc(alloc, context, url, security, connection) };
}

fn azureDownloadOutcome(alloc: Allocator, context: ?scraping.DownloadContext, url: []const u8, security: *const scraping.ContentSecurityConfig, connection: *const scraping.AzureContentConnection) !scraping.DownloadOutcome {
    return .{ .ok = try scraping.downloadAzureContentAlloc(alloc, context, url, security, connection) };
}

fn selectGcsConnection(cfg: *const scraping.RemoteContentConfig, location: *const scraping.GcsLocation, name: ?[]const u8) !*const scraping.GcsContentConnection {
    return selectScopedConnection(scraping.GcsContentConnection, &cfg.gcs_connections, location, name) catch |err| switch (err) {
        error.Ambiguous => error.AmbiguousGcsConnection,
        error.OutOfScope => error.GcsConnectionNotFoundOrOutOfScope,
    };
}

fn selectAzureConnection(cfg: *const scraping.RemoteContentConfig, location: *const scraping.AzureLocation, name: ?[]const u8) !*const scraping.AzureContentConnection {
    return selectScopedConnection(scraping.AzureContentConnection, &cfg.azure_connections, location, name) catch |err| switch (err) {
        error.Ambiguous => error.AmbiguousAzureConnection,
        error.OutOfScope => error.AzureConnectionNotFoundOrOutOfScope,
    };
}

/// An explicit name must be in scope. Otherwise the longest matching prefix wins.
fn selectScopedConnection(comptime T: type, connections: *const std.StringArrayHashMapUnmanaged(T), location: anytype, name: ?[]const u8) error{ Ambiguous, OutOfScope }!*const T {
    if (name) |explicit| {
        const connection = connections.getPtr(explicit) orelse return error.OutOfScope;
        return if (connection.allows(location)) connection else error.OutOfScope;
    }
    var selected: ?*const T = null;
    var longest: usize = 0;
    var ambiguous = false;
    var it = connections.iterator();
    while (it.next()) |entry| {
        const connection = entry.value_ptr;
        if (!connection.allows(location)) continue;
        const length = if (connection.prefix) |prefix| std.mem.trimEnd(u8, prefix, "/").len else 0;
        if (selected == null or length > longest) {
            selected = connection;
            longest = length;
            ambiguous = false;
        } else if (length == longest) ambiguous = true;
    }
    if (ambiguous) return error.Ambiguous;
    return selected orelse error.OutOfScope;
}

fn resolveAzureConnection(alloc: Allocator, store: ?*common_secrets.FileStore, source: *const scraping.AzureContentConnection) !scraping.AzureContentConnection {
    // Scope fields stay borrowed from the configuration snapshot.
    var resolved = source.*;
    resolved.credentials = .{ .source = source.credentials.source };
    errdefer resolved.credentials.deinit(alloc);
    inline for (@typeInfo(scraping.AzureCredentialConfig).@"struct".field_names) |field| if (comptime !std.mem.eql(u8, field, "source")) {
        if (@field(source.credentials, field)) |value|
            @field(resolved.credentials, field) = try common_secrets.resolveReferenceOwned(alloc, store, value);
    };
    return resolved;
}

fn resolveGcsConnection(alloc: Allocator, store: ?*common_secrets.FileStore, source: *const scraping.GcsContentConnection) !scraping.GcsContentConnection {
    var resolved = source.*;
    resolved.credentials = .{ .source = source.credentials.source };
    resolved.endpoint = null;
    resolved.project_id = null;
    errdefer {
        resolved.credentials.deinit(alloc);
        if (resolved.endpoint) |value| alloc.free(value);
        if (resolved.project_id) |value| alloc.free(value);
    }
    inline for (.{ "bearer_token", "service_account_json", "credentials_path", "scope" }) |field| {
        if (@field(source.credentials, field)) |value|
            @field(resolved.credentials, field) = try common_secrets.resolveReferenceOwned(alloc, store, value);
    }
    if (source.endpoint) |value| resolved.endpoint = try common_secrets.resolveReferenceOwned(alloc, store, value);
    if (source.project_id) |value| resolved.project_id = try common_secrets.resolveReferenceOwned(alloc, store, value);
    return resolved;
}

fn effectiveRemoteContentSecurity(
    cfg: *const scraping.RemoteContentConfig,
    credential_security: ?scraping.ContentSecurityConfig,
) scraping.ContentSecurityConfig {
    var effective = remote_fetch_security;
    if (cfg.security) |security| applyContentSecurityOverride(&effective, security);
    if (credential_security) |security| applyContentSecurityOverride(&effective, security);
    return effective;
}

fn applyContentSecurityOverride(
    effective: *scraping.ContentSecurityConfig,
    override: scraping.ContentSecurityConfig,
) void {
    if (override.allowed_hosts) |value| effective.allowed_hosts = value;
    if (override.block_private_ips) |value| effective.block_private_ips = value;
    if (override.nat64_prefixes) |value| effective.nat64_prefixes = value;
    if (override.max_download_size_bytes) |value| effective.max_download_size_bytes = value;
    if (override.download_timeout_seconds) |value| effective.download_timeout_seconds = value;
    if (override.max_image_dimension) |value| effective.max_image_dimension = value;
    if (override.allowed_paths) |value| effective.allowed_paths = value;
    if (override.user_agent) |value| effective.user_agent = value;
}

fn isAzureScheme(parsed: std.Uri) bool {
    return isUriScheme(parsed, "az") or isUriScheme(parsed, "abfss");
}

fn isUriScheme(parsed: std.Uri, scheme: []const u8) bool {
    return std.ascii.eqlIgnoreCase(parsed.scheme, scheme);
}

const SelectedS3Credential = struct {
    credential: *const scraping.S3CredentialConfig,
    /// Resolved exactly once so secret rotation cannot change endpoint-style
    /// bucket interpretation between scope validation and the actual fetch.
    endpoint: ?[]u8,
};

fn selectS3Credential(
    alloc: Allocator,
    cfg: *const scraping.RemoteContentConfig,
    secret_store: ?*common_secrets.FileStore,
    parsed: std.Uri,
    credential_name: ?[]const u8,
) !?SelectedS3Credential {
    if (credential_name) |name| {
        const credential = cfg.getS3(name) orelse return null;
        return try selectScopedS3Credential(alloc, secret_store, credential, parsed);
    }
    var it = cfg.s3.iterator();
    while (it.next()) |entry| {
        const credential = entry.value_ptr;
        if (credential.buckets == null) continue;
        const maybe_selected = selectScopedS3Credential(alloc, secret_store, credential, parsed) catch |err| switch (err) {
            error.OutOfMemory, error.Canceled => return err,
            else => continue,
        };
        if (maybe_selected) |selected| return selected;
    }
    if (cfg.default_s3) |name| {
        const credential = cfg.getS3(name) orelse return null;
        return try selectScopedS3Credential(alloc, secret_store, credential, parsed);
    }
    return null;
}

fn selectScopedS3Credential(
    alloc: Allocator,
    secret_store: ?*common_secrets.FileStore,
    credential: *const scraping.S3CredentialConfig,
    parsed: std.Uri,
) !?SelectedS3Credential {
    const endpoint = if (credential.endpoint) |endpoint_ref|
        try common_secrets.resolveReferenceOwned(alloc, secret_store, endpoint_ref)
    else
        null;
    errdefer if (endpoint) |value| alloc.free(value);
    const bucket = if (endpoint) |value| blk: {
        break :blk try scraping.s3BucketAlloc(alloc, parsed, value, credential.use_ssl);
    } else try alloc.dupe(u8, (parsed.host orelse return error.InvalidS3Url).percent_encoded);
    defer alloc.free(bucket);
    if (!s3CredentialScopeMatches(credential, bucket)) {
        if (endpoint) |value| alloc.free(value);
        return null;
    }
    return .{ .credential = credential, .endpoint = endpoint };
}

fn s3CredentialScopeMatches(credential: *const scraping.S3CredentialConfig, bucket: []const u8) bool {
    const patterns = credential.buckets orelse return true;
    for (patterns) |pattern| {
        if (bucketPatternMatches(pattern, bucket)) return true;
    }
    return false;
}

fn selectHttpCredential(
    cfg: *const scraping.RemoteContentConfig,
    parsed: std.Uri,
    credential_name: ?[]const u8,
) !?*const scraping.HTTPCredentialConfig {
    if (credential_name) |name| {
        const credential = cfg.getHttp(name) orelse return error.UnsupportedRemoteContentCredential;
        if (!httpCredentialAllowsDestination(cfg, credential, parsed))
            return error.CredentialDestinationNotAllowed;
        return credential;
    }
    var selected: ?*const scraping.HTTPCredentialConfig = null;
    var selected_name: ?[]const u8 = null;
    var selected_scope_len: usize = 0;
    var it = cfg.http.iterator();
    while (it.next()) |entry| {
        const credential = entry.value_ptr;
        const base_url = credential.base_url orelse continue;
        if (!scraping.httpUrlMatchesBase(parsed, base_url)) continue;
        const scope_len = httpCredentialScopeLength(base_url) orelse continue;
        const prefer = selected == null or
            scope_len > selected_scope_len or
            (scope_len == selected_scope_len and std.mem.order(u8, entry.key_ptr.*, selected_name.?) == .lt);
        if (prefer) {
            selected = credential;
            selected_name = entry.key_ptr.*;
            selected_scope_len = scope_len;
        }
    }
    return selected;
}

fn httpCredentialScopeLength(base_url: []const u8) ?usize {
    const base = std.Uri.parse(base_url) catch return null;
    if (!isUriScheme(base, "http") and !isUriScheme(base, "https")) return null;
    if (base.user != null or base.password != null or base.query != null or base.fragment != null) return null;
    return if (base.path.percent_encoded.len == 0) 1 else base.path.percent_encoded.len;
}

fn httpCredentialScopeMatches(base_url: []const u8, url: []const u8) bool {
    const parsed = std.Uri.parse(url) catch return false;
    return scraping.httpUrlMatchesBase(parsed, base_url);
}

fn selectHttpCredentialForUrl(
    cfg: *const scraping.RemoteContentConfig,
    url: []const u8,
    credential_name: ?[]const u8,
) !?*const scraping.HTTPCredentialConfig {
    return selectHttpCredential(cfg, try std.Uri.parse(url), credential_name);
}

/// Credentials are capabilities and must be bound to a destination before
/// their headers are resolved. An explicit name may use either its canonical
/// base URL or an explicit effective host allowlist; the default SSRF policy
/// alone is intentionally insufficient because it permits arbitrary public
/// hosts.
fn httpCredentialAllowsDestination(
    cfg: *const scraping.RemoteContentConfig,
    credential: *const scraping.HTTPCredentialConfig,
    parsed: std.Uri,
) bool {
    if (credential.base_url) |base_url| return scraping.httpUrlMatchesBase(parsed, base_url);
    const effective = effectiveRemoteContentSecurity(cfg, credential.security);
    const allowed_hosts = effective.allowed_hosts orelse return false;
    const host = (parsed.host orelse return false).percent_encoded;
    for (allowed_hosts) |allowed| {
        if (std.ascii.eqlIgnoreCase(host, allowed)) return true;
    }
    return false;
}

fn resolveSelectedS3Credential(
    alloc: Allocator,
    secret_store: ?*common_secrets.FileStore,
    selected: SelectedS3Credential,
) !scraping.S3CredentialsConfig {
    const credential = selected.credential;
    var resolved = scraping.S3CredentialsConfig{
        .endpoint = selected.endpoint,
        .use_ssl = credential.use_ssl,
    };
    errdefer resolved.deinit(alloc);
    resolved.access_key_id = if (credential.access_key_id) |value|
        try common_secrets.resolveReferenceOwned(alloc, secret_store, value)
    else
        common_secrets.envValueOwned(alloc, "AWS_ACCESS_KEY_ID");
    resolved.secret_access_key = if (credential.secret_access_key) |value|
        try common_secrets.resolveReferenceOwned(alloc, secret_store, value)
    else
        common_secrets.envValueOwned(alloc, "AWS_SECRET_ACCESS_KEY");
    resolved.session_token = if (credential.session_token) |value|
        try common_secrets.resolveReferenceOwned(alloc, secret_store, value)
    else
        common_secrets.envValueOwned(alloc, "AWS_SESSION_TOKEN");
    return resolved;
}

fn resolveHttpHeaders(
    alloc: Allocator,
    secret_store: ?*common_secrets.FileStore,
    credential: *const scraping.HTTPCredentialConfig,
) ![]scraping.HTTPHeader {
    var headers = try alloc.alloc(scraping.HTTPHeader, credential.headers.count());
    errdefer alloc.free(headers);
    var written: usize = 0;
    errdefer {
        for (headers[0..written]) |header| {
            alloc.free(@constCast(header.name));
            alloc.free(@constCast(header.value));
        }
    }
    var it = credential.headers.iterator();
    while (it.next()) |entry| {
        const name = try alloc.dupe(u8, entry.key_ptr.*);
        errdefer alloc.free(name);
        const value = try common_secrets.resolveReferenceOwned(alloc, secret_store, entry.value_ptr.*);
        errdefer alloc.free(value);
        headers[written] = .{
            .name = name,
            .value = value,
            .credential_base_url = credential.base_url,
        };
        written += 1;
    }
    return headers;
}

fn bucketPatternMatches(pattern: []const u8, bucket: []const u8) bool {
    if (std.mem.eql(u8, pattern, "*")) return true;
    const star = std.mem.indexOfScalar(u8, pattern, '*') orelse return std.mem.eql(u8, pattern, bucket);
    const prefix = pattern[0..star];
    const suffix = pattern[star + 1 ..];
    return std.mem.startsWith(u8, bucket, prefix) and std.mem.endsWith(u8, bucket, suffix);
}

test "template remote does not apply s3 credentials to http urls" {
    const alloc = std.testing.allocator;

    var cfg = scraping.RemoteContentConfig{};
    defer cfg.deinit(alloc);
    cfg.default_s3 = try alloc.dupe(u8, "primary");

    {
        const key = try alloc.dupe(u8, "primary");
        errdefer alloc.free(key);
        const endpoint = try alloc.dupe(u8, "s3.amazonaws.com");
        errdefer alloc.free(endpoint);
        const access_key_id = try alloc.dupe(u8, "primary-key");
        errdefer alloc.free(access_key_id);
        const secret_access_key = try alloc.dupe(u8, "primary-secret");
        errdefer alloc.free(secret_access_key);

        try cfg.s3.put(alloc, key, .{
            .endpoint = endpoint,
            .access_key_id = access_key_id,
            .secret_access_key = secret_access_key,
        });
    }

    var resolved = try resolveRemoteContentFetchOptions(
        alloc,
        &cfg,
        null,
        "https://raw.githubusercontent.com/antflydb/antfly/HEAD/README.md",
        null,
    );
    defer resolved.deinit(alloc);

    try std.testing.expect(resolved.s3_credentials == null);
    try std.testing.expectEqual(@as(?bool, true), resolved.security.block_private_ips);
}

test "HTTP credential scope requires the same origin and a path boundary" {
    try std.testing.expect(httpCredentialScopeMatches(
        "https://docs.internal.com/api",
        "https://docs.internal.com/api/v1/document?id=1",
    ));
    try std.testing.expect(httpCredentialScopeMatches(
        "https://docs.internal.com",
        "https://DOCS.INTERNAL.COM:443/anything",
    ));
    try std.testing.expect(!httpCredentialScopeMatches(
        "https://docs.internal.com",
        "https://docs.internal.com.evil.test/steal",
    ));
    try std.testing.expect(!httpCredentialScopeMatches(
        "https://docs.internal.com",
        "https://docs.internal.com@evil.test/steal",
    ));
    try std.testing.expect(!httpCredentialScopeMatches(
        "https://docs.internal.com",
        "https://docs.internal.com:444/anything",
    ));
    try std.testing.expect(!httpCredentialScopeMatches(
        "https://docs.internal.com/api",
        "https://docs.internal.com/api-v2/document",
    ));
    try std.testing.expect(!httpCredentialScopeMatches(
        "https://docs.internal.com/api?scope=unexpected",
        "https://docs.internal.com/api",
    ));
    try std.testing.expect(!httpCredentialScopeMatches(
        "https://docs.internal.com/api",
        "https://docs.internal.com/api/../secret",
    ));
    try std.testing.expect(!httpCredentialScopeMatches(
        "https://docs.internal.com/api",
        "https://docs.internal.com/api/%2e%2e/secret",
    ));
    try std.testing.expect(!httpCredentialScopeMatches(
        "https://docs.internal.com/api",
        "https://docs.internal.com/api/%2E./secret",
    ));
    try std.testing.expect(!httpCredentialScopeMatches(
        "https://docs.internal.com/api",
        "https://docs.internal.com/api/%2f../secret",
    ));
    try std.testing.expect(!httpCredentialScopeMatches(
        "https://docs.internal.com/api",
        "https://docs.internal.com/api\\..\\secret",
    ));
}

test "explicit HTTP credentials remain inside their configured scope" {
    const alloc = std.testing.allocator;
    var cfg = scraping.RemoteContentConfig{};
    defer cfg.deinit(alloc);

    {
        const name = try alloc.dupe(u8, "internal");
        errdefer alloc.free(name);
        const base_url = try alloc.dupe(u8, "https://docs.internal.com/api");
        errdefer alloc.free(base_url);
        try cfg.http.put(alloc, name, .{ .base_url = base_url });
    }

    try std.testing.expect(try selectHttpCredentialForUrl(
        &cfg,
        "https://docs.internal.com/api/document",
        "internal",
    ) != null);
    try std.testing.expectError(error.CredentialDestinationNotAllowed, selectHttpCredentialForUrl(
        &cfg,
        "https://docs.internal.com.evil.test/api/document",
        "internal",
    ));
}

test "explicit HTTP credentials without a base URL fail closed" {
    const alloc = std.testing.allocator;
    var cfg = scraping.RemoteContentConfig{};
    defer cfg.deinit(alloc);

    const name = try alloc.dupe(u8, "unscoped");
    errdefer alloc.free(name);
    try cfg.http.put(alloc, name, .{});

    try std.testing.expectError(error.CredentialDestinationNotAllowed, selectHttpCredentialForUrl(
        &cfg,
        "https://attacker.example/collect",
        "unscoped",
    ));
    try std.testing.expectError(
        error.CredentialDestinationNotAllowed,
        resolveRemoteContentFetchOptions(
            alloc,
            &cfg,
            null,
            "https://attacker.example/collect",
            "unscoped",
        ),
    );
}

test "explicit remote credentials fail closed when missing or outside scope" {
    const alloc = std.testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var cfg = scraping.RemoteContentConfig{};
    try cfg.http.put(
        arena,
        try arena.dupe(u8, "internal"),
        .{ .base_url = try arena.dupe(u8, "https://docs.internal.test/api") },
    );
    const bucket_patterns = [_][]u8{try arena.dupe(u8, "allowed-*")};
    try cfg.s3.put(
        arena,
        try arena.dupe(u8, "archive"),
        .{ .buckets = &bucket_patterns },
    );

    try std.testing.expectError(
        error.UnsupportedRemoteContentCredential,
        resolveRemoteContentFetchOptions(alloc, &cfg, null, "https://docs.internal.test/api/doc", "missing"),
    );
    try std.testing.expectError(
        error.CredentialDestinationNotAllowed,
        resolveRemoteContentFetchOptions(alloc, &cfg, null, "https://other.internal.test/api/doc", "internal"),
    );
    try std.testing.expectError(
        error.S3CredentialNotFoundOrOutOfScope,
        resolveRemoteContentFetchOptions(alloc, &cfg, null, "s3://allowed-bucket/doc", "missing"),
    );
    try std.testing.expectError(
        error.S3CredentialNotFoundOrOutOfScope,
        resolveRemoteContentFetchOptions(alloc, &cfg, null, "s3://denied-bucket/doc", "archive"),
    );
    try std.testing.expectError(
        error.HttpCredentialNotFoundOrOutOfScope,
        resolveRemoteContentFetchOptions(alloc, null, null, "https://docs.internal.test/api/doc", "internal"),
    );
    try std.testing.expectError(
        error.S3CredentialNotFoundOrOutOfScope,
        resolveRemoteContentFetchOptions(alloc, null, null, "s3://allowed-bucket/doc", "archive"),
    );
}

test "automatic HTTP credential selection is longest-scope and deterministic" {
    const alloc = std.testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var cfg = scraping.RemoteContentConfig{};
    try cfg.http.put(
        arena,
        try arena.dupe(u8, "broad"),
        .{ .base_url = try arena.dupe(u8, "https://docs.internal.test/") },
    );
    try cfg.http.put(
        arena,
        try arena.dupe(u8, "z-narrow"),
        .{ .base_url = try arena.dupe(u8, "https://docs.internal.test/api") },
    );
    try cfg.http.put(
        arena,
        try arena.dupe(u8, "a-narrow"),
        .{ .base_url = try arena.dupe(u8, "https://docs.internal.test/api") },
    );

    const selected = (try selectHttpCredentialForUrl(&cfg, "https://docs.internal.test/api/v1/doc", null)).?;
    try std.testing.expect(selected == cfg.getHttp("a-narrow").?);
}

test "S3 credential scopes use the canonical bucket for endpoint-style URLs" {
    const alloc = std.testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var cfg = scraping.RemoteContentConfig{};
    const allowed_buckets = [_][]u8{try arena.dupe(u8, "allowed-*")};
    try cfg.s3.put(
        arena,
        try arena.dupe(u8, "archive"),
        .{
            .endpoint = try arena.dupe(u8, "http://LOCALHOST:9000"),
            .buckets = &allowed_buckets,
        },
    );
    const endpoint_named_bucket = [_][]u8{try arena.dupe(u8, "localhost")};
    try cfg.s3.put(
        arena,
        try arena.dupe(u8, "host-is-not-bucket"),
        .{
            .endpoint = try arena.dupe(u8, "http://LOCALHOST:9000"),
            .buckets = &endpoint_named_bucket,
        },
    );

    var resolved = try resolveRemoteContentFetchOptions(
        alloc,
        &cfg,
        null,
        "s3://localhost:9000/allowed-bucket/doc.txt",
        "archive",
    );
    defer resolved.deinit(alloc);
    try std.testing.expectEqualStrings("http://LOCALHOST:9000", resolved.s3_credentials.?.endpoint.?);

    try std.testing.expectError(
        error.S3CredentialNotFoundOrOutOfScope,
        resolveRemoteContentFetchOptions(
            alloc,
            &cfg,
            null,
            "s3://localhost:9000/denied-bucket/doc.txt",
            "archive",
        ),
    );
    try std.testing.expectError(
        error.S3CredentialNotFoundOrOutOfScope,
        resolveRemoteContentFetchOptions(
            alloc,
            &cfg,
            null,
            "s3://localhost:9000/denied-bucket/doc.txt",
            "host-is-not-bucket",
        ),
    );
}

test "automatic S3 selection skips broken nonmatches and resolves only selected auth" {
    const alloc = std.testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var cfg = scraping.RemoteContentConfig{};
    const allowed_buckets = [_][]u8{try arena.dupe(u8, "allowed-*")};
    try cfg.s3.put(
        arena,
        try arena.dupe(u8, "broken-endpoint"),
        .{
            .endpoint = try arena.dupe(u8, "${secret:CODEX_TEST_MISSING_S3_ENDPOINT_7C91}"),
            .buckets = &allowed_buckets,
        },
    );
    const other_buckets = [_][]u8{try arena.dupe(u8, "other-*")};
    try cfg.s3.put(
        arena,
        try arena.dupe(u8, "broken-unselected-auth"),
        .{
            .endpoint = try arena.dupe(u8, "http://localhost:9000"),
            .secret_access_key = try arena.dupe(u8, "${secret:CODEX_TEST_MISSING_S3_AUTH_7C91}"),
            .buckets = &other_buckets,
        },
    );
    try cfg.s3.put(
        arena,
        try arena.dupe(u8, "selected"),
        .{
            .endpoint = try arena.dupe(u8, "http://localhost:9000"),
            .access_key_id = try arena.dupe(u8, "access"),
            .secret_access_key = try arena.dupe(u8, "secret"),
            .buckets = &allowed_buckets,
        },
    );

    var resolved = try resolveRemoteContentFetchOptions(
        alloc,
        &cfg,
        null,
        "s3://localhost:9000/allowed-bucket/doc.txt",
        null,
    );
    defer resolved.deinit(alloc);
    try std.testing.expectEqualStrings("access", resolved.s3_credentials.?.access_key_id.?);
    try std.testing.expectEqualStrings("secret", resolved.s3_credentials.?.secret_access_key.?);
}

test "explicit credential and invalid credential inputs render permanent 403 failures" {
    const alloc = std.testing.allocator;
    var cfg = scraping.RemoteContentConfig{};
    defer cfg.deinit(alloc);
    const json_doc =
        \\{"http":"https://docs.internal.test/doc","s3":"s3://bucket/doc","empty":"","number":7}
    ;

    const rendered = try renderJsonToTextWithConfig(
        alloc,
        "{{remoteText url=http credentials=\"missing\"}}",
        json_doc,
        .{ .remote_content = &cfg },
    );
    defer alloc.free(rendered);
    const directives = try template_mod.parseErrorDirectives(alloc, rendered);
    defer template_mod.freeErrorDirectives(alloc, directives);
    try std.testing.expectEqual(@as(usize, 1), directives.len);
    try std.testing.expectEqual(@as(u16, 403), directives[0].status);
    try std.testing.expect(directives[0].isPermanent());

    try std.testing.expectError(
        RenderError.PermanentPromptFailure,
        renderJsonToValidatedTextWithConfig(
            alloc,
            "{{remoteText url=s3 credentials=\"missing\"}}",
            json_doc,
            .{ .remote_content = &cfg },
        ),
    );
    try std.testing.expectError(
        RenderError.PermanentPromptFailure,
        renderJsonToValidatedTextWithConfig(
            alloc,
            "{{remoteText url=http credentials=empty}}",
            json_doc,
            .{ .remote_content = &cfg },
        ),
    );
    try std.testing.expectError(
        RenderError.PermanentPromptFailure,
        renderJsonToValidatedTextWithConfig(
            alloc,
            "{{remoteText url=http credentials=number}}",
            json_doc,
            .{ .remote_content = &cfg },
        ),
    );
}

test "HTTP error bodies consume the aggregate render byte budget" {
    const Hint = struct {
        value: u64 = 0,
        fn note(ptr: *anyopaque, _: u64, milliseconds: u64, _: ?[32]u8) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.value = @max(self.value, milliseconds);
        }
    };
    var hint = Hint{};
    var render_ctx = RenderContext{
        .alloc = std.testing.allocator,
        .pdf_backend = pdf_mod.Backend.system(),
        .remote_bytes_remaining = 4,
        .retry_hint = .{ .ptr = &hint, .note_fn = Hint.note },
    };
    const error_outcome = scraping.DownloadOutcome{ .http_error = .{
        .status = 500,
        .message = "remote fetch failed",
        .downloaded_bytes = 2,
        .retry_after_ms = 1250,
    } };
    try chargeDownloadOutcome(&render_ctx, error_outcome, 4);
    try chargeDownloadOutcome(&render_ctx, error_outcome, 2);
    try std.testing.expectEqual(@as(u64, 0), render_ctx.remote_bytes_remaining);
    try std.testing.expectEqual(@as(u64, 1250), hint.value);

    render_ctx.remote_bytes_remaining = 4;
    const oversized_error = scraping.DownloadOutcome{ .http_error = .{
        .status = 500,
        .message = "remote fetch failed",
        .downloaded_bytes = 5,
    } };
    try std.testing.expectError(error.StreamTooLong, chargeDownloadOutcome(&render_ctx, oversized_error, 4));
    try std.testing.expectEqual(@as(u64, 0), render_ctx.remote_bytes_remaining);
}

test "template remote S3 credentials observe same-length secret rotation" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const store_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/secrets.json", .{tmp.sub_path});
    defer alloc.free(store_path);

    var store = try common_secrets.FileStore.init(alloc, store_path);
    defer store.deinit();
    var first_access = try store.put(alloc, "s3.access", "ACCESS-ONE");
    defer first_access.deinit(alloc);
    var first_secret = try store.put(alloc, "s3.secret", "SECRET-ONE");
    defer first_secret.deinit(alloc);

    var cfg = scraping.RemoteContentConfig{};
    defer cfg.deinit(alloc);
    cfg.default_s3 = try alloc.dupe(u8, "primary");
    try cfg.s3.put(alloc, try alloc.dupe(u8, "primary"), .{
        .access_key_id = try alloc.dupe(u8, "${secret:s3.access}"),
        .secret_access_key = try alloc.dupe(u8, "${secret:s3.secret}"),
    });

    var first = try resolveRemoteContentFetchOptions(alloc, &cfg, &store, "s3://bucket/document.pdf", null);
    defer first.deinit(alloc);
    try std.testing.expectEqualStrings("ACCESS-ONE", first.s3_credentials.?.access_key_id.?);
    try std.testing.expectEqualStrings("SECRET-ONE", first.s3_credentials.?.secret_access_key.?);

    var rotated_access = try store.put(alloc, "s3.access", "ACCESS-TWO");
    defer rotated_access.deinit(alloc);
    var rotated_secret = try store.put(alloc, "s3.secret", "SECRET-TWO");
    defer rotated_secret.deinit(alloc);

    var rotated = try resolveRemoteContentFetchOptions(alloc, &cfg, &store, "s3://bucket/document.pdf", null);
    defer rotated.deinit(alloc);
    try std.testing.expectEqualStrings("ACCESS-TWO", rotated.s3_credentials.?.access_key_id.?);
    try std.testing.expectEqualStrings("SECRET-TWO", rotated.s3_credentials.?.secret_access_key.?);
}

test "template remote S3 credential resolution survives every allocation failure" {
    const Runner = struct {
        fn run(alloc: Allocator) !void {
            var credential = scraping.S3CredentialConfig{};
            defer credential.deinit(alloc);
            credential.access_key_id = try alloc.dupe(u8, "access-key");
            credential.secret_access_key = try alloc.dupe(u8, "secret-key");
            credential.session_token = try alloc.dupe(u8, "session-token");
            const endpoint = try alloc.dupe(u8, "s3.example.test");
            var resolved = try resolveSelectedS3Credential(alloc, null, .{
                .credential = &credential,
                .endpoint = endpoint,
            });
            defer resolved.deinit(alloc);
            try std.testing.expectEqualStrings("s3.example.test", resolved.endpoint.?);
            try std.testing.expectEqualStrings("access-key", resolved.access_key_id.?);
            try std.testing.expectEqualStrings("secret-key", resolved.secret_access_key.?);
            try std.testing.expectEqualStrings("session-token", resolved.session_token.?);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

test "template remote S3 credentials fall back to standard AWS environment" {
    if (!@import("builtin").link_libc) return error.SkipZigTest;
    const c = struct {
        extern fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
        extern fn unsetenv(name: [*:0]const u8) c_int;
    };
    const alloc = std.testing.allocator;
    const old_access = common_secrets.envValueOwned(alloc, "AWS_ACCESS_KEY_ID");
    defer if (old_access) |value| alloc.free(value);
    const old_secret = common_secrets.envValueOwned(alloc, "AWS_SECRET_ACCESS_KEY");
    defer if (old_secret) |value| alloc.free(value);
    const old_access_z = if (old_access) |value| try alloc.dupeSentinel(u8, value, 0) else null;
    defer if (old_access_z) |value| alloc.free(value);
    const old_secret_z = if (old_secret) |value| try alloc.dupeSentinel(u8, value, 0) else null;
    defer if (old_secret_z) |value| alloc.free(value);
    defer {
        if (old_access_z) |value| {
            _ = c.setenv("AWS_ACCESS_KEY_ID", value.ptr, 1);
        } else {
            _ = c.unsetenv("AWS_ACCESS_KEY_ID");
        }
        if (old_secret_z) |value| {
            _ = c.setenv("AWS_SECRET_ACCESS_KEY", value.ptr, 1);
        } else {
            _ = c.unsetenv("AWS_SECRET_ACCESS_KEY");
        }
    }
    try std.testing.expectEqual(@as(c_int, 0), c.setenv("AWS_ACCESS_KEY_ID", "ENV-ACCESS", 1));
    try std.testing.expectEqual(@as(c_int, 0), c.setenv("AWS_SECRET_ACCESS_KEY", "ENV-SECRET", 1));

    var cfg = scraping.RemoteContentConfig{};
    defer cfg.deinit(alloc);
    cfg.default_s3 = try alloc.dupe(u8, "primary");
    try cfg.s3.put(alloc, try alloc.dupe(u8, "primary"), .{});

    var resolved = try resolveRemoteContentFetchOptions(alloc, &cfg, null, "s3://bucket/document.pdf", null);
    defer resolved.deinit(alloc);
    try std.testing.expectEqualStrings("ENV-ACCESS", resolved.s3_credentials.?.access_key_id.?);
    try std.testing.expectEqualStrings("ENV-SECRET", resolved.s3_credentials.?.secret_access_key.?);
}

test "template remote S3 fetch passes rotated credentials to downloader" {
    const alloc = std.testing.allocator;
    const FakeDownloader = struct {
        var request_count: usize = 0;

        fn execute(
            a: Allocator,
            _: []const u8,
            _: ?*const scraping.ContentSecurityConfig,
            credentials: ?*const scraping.S3CredentialsConfig,
            _: ?[]const scraping.HTTPHeader,
        ) !scraping.DownloadOutcome {
            const expected_access, const expected_secret = switch (request_count) {
                0 => .{ "ACCESS-ONE", "SECRET-ONE" },
                1 => .{ "ACCESS-TWO", "SECRET-TWO" },
                else => return error.TestUnexpectedResult,
            };
            request_count += 1;
            const resolved = credentials orelse return error.TestUnexpectedResult;
            try std.testing.expectEqualStrings(expected_access, resolved.access_key_id.?);
            try std.testing.expectEqualStrings(expected_secret, resolved.secret_access_key.?);
            return .{ .ok = .{
                .content_type = try a.dupe(u8, "text/plain"),
                .data = try a.dupe(u8, "rotated-object"),
            } };
        }
    };
    FakeDownloader.request_count = 0;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const store_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/secrets.json", .{tmp.sub_path});
    defer alloc.free(store_path);
    var store = try common_secrets.FileStore.init(alloc, store_path);
    defer store.deinit();
    var first_access = try store.put(alloc, "s3.access", "ACCESS-ONE");
    defer first_access.deinit(alloc);
    var first_secret = try store.put(alloc, "s3.secret", "SECRET-ONE");
    defer first_secret.deinit(alloc);

    var cfg = scraping.RemoteContentConfig{};
    defer cfg.deinit(alloc);
    cfg.default_s3 = try alloc.dupe(u8, "primary");
    try cfg.s3.put(alloc, try alloc.dupe(u8, "primary"), .{
        .endpoint = try alloc.dupe(u8, "s3.example.invalid"),
        .use_ssl = false,
        .access_key_id = try alloc.dupe(u8, "${secret:s3.access}"),
        .secret_access_key = try alloc.dupe(u8, "${secret:s3.secret}"),
    });

    var first = try downloadRemoteContentOutcomeAllocWithExecutor(alloc, &cfg, &store, "s3://bucket/document.txt", null, FakeDownloader.execute);
    defer if (first == .ok) first.ok.deinit(alloc);
    try std.testing.expect(first == .ok);
    try std.testing.expectEqualStrings("rotated-object", first.ok.data);

    var rotated_access = try store.put(alloc, "s3.access", "ACCESS-TWO");
    defer rotated_access.deinit(alloc);
    var rotated_secret = try store.put(alloc, "s3.secret", "SECRET-TWO");
    defer rotated_secret.deinit(alloc);

    var second = try downloadRemoteContentOutcomeAllocWithExecutor(alloc, &cfg, &store, "s3://bucket/document.txt", null, FakeDownloader.execute);
    defer if (second == .ok) second.ok.deinit(alloc);
    try std.testing.expect(second == .ok);
    try std.testing.expectEqualStrings("rotated-object", second.ok.data);
    try std.testing.expectEqual(@as(usize, 2), FakeDownloader.request_count);
}

test "template remote applies remote content security to http urls" {
    const alloc = std.testing.allocator;

    var cfg = scraping.RemoteContentConfig{
        .security = .{ .block_private_ips = false },
    };
    defer cfg.deinit(alloc);

    var resolved = try resolveRemoteContentFetchOptions(
        alloc,
        &cfg,
        null,
        "http://127.0.0.1:8080/doc.txt",
        null,
    );
    defer resolved.deinit(alloc);

    try std.testing.expectEqual(@as(?bool, false), resolved.security.block_private_ips);
    try std.testing.expectEqual(@as(?u64, default_remote_fetch_max_download_size_bytes), resolved.security.max_download_size_bytes);
}

test "template remote binds named HTTP credentials to their configured destination" {
    const alloc = std.testing.allocator;

    var cfg = scraping.RemoteContentConfig{};
    defer cfg.deinit(alloc);
    var credential = scraping.HTTPCredentialConfig{
        .base_url = try alloc.dupe(u8, "https://api.example.com/v1"),
    };
    errdefer credential.deinit(alloc);
    try credential.headers.put(
        alloc,
        try alloc.dupe(u8, "Authorization"),
        try alloc.dupe(u8, "Bearer secret"),
    );
    try cfg.http.put(alloc, try alloc.dupe(u8, "documents"), credential);

    try std.testing.expectError(
        error.CredentialDestinationNotAllowed,
        resolveRemoteContentFetchOptions(alloc, &cfg, null, "https://attacker.example/v1/document", "documents"),
    );
    try std.testing.expectError(
        error.CredentialDestinationNotAllowed,
        resolveRemoteContentFetchOptions(alloc, &cfg, null, "https://api.example.com.evil.test/v1/document", "documents"),
    );

    var resolved = try resolveRemoteContentFetchOptions(
        alloc,
        &cfg,
        null,
        "https://api.example.com/v1/document",
        "documents",
    );
    defer resolved.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), resolved.http_headers.?.len);
    try std.testing.expectEqualStrings("Bearer secret", resolved.http_headers.?[0].value);
    try std.testing.expectEqualStrings("https://api.example.com/v1", resolved.http_headers.?[0].credential_base_url.?);
}

test "template remote requires an allowlist for unbased named HTTP credentials" {
    const alloc = std.testing.allocator;

    var cfg = scraping.RemoteContentConfig{};
    defer cfg.deinit(alloc);
    var credential = scraping.HTTPCredentialConfig{};
    errdefer credential.deinit(alloc);
    try credential.headers.put(
        alloc,
        try alloc.dupe(u8, "Authorization"),
        try alloc.dupe(u8, "Bearer secret"),
    );
    try cfg.http.put(alloc, try alloc.dupe(u8, "documents"), credential);

    try std.testing.expectError(
        error.CredentialDestinationNotAllowed,
        resolveRemoteContentFetchOptions(alloc, &cfg, null, "https://api.example.com/document", "documents"),
    );

    const allowed_hosts = try alloc.alloc([]u8, 1);
    allowed_hosts[0] = try alloc.dupe(u8, "api.example.com");
    cfg.http.getPtr("documents").?.security = .{ .allowed_hosts = allowed_hosts };
    var resolved = try resolveRemoteContentFetchOptions(
        alloc,
        &cfg,
        null,
        "https://api.example.com/document",
        "documents",
    );
    defer resolved.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), resolved.http_headers.?.len);
}

test "template remote preserves PDF content type across a multi-megabyte download" {
    const alloc = std.testing.allocator;

    const FakePdfBackend = struct {
        pub fn extract(_: *const anyopaque, a: Allocator, _: []const u8) ![]u8 {
            return try a.dupe(u8, "pdf extracted text");
        }

        fn render(_: *const anyopaque, a: Allocator, _: []const u8) ![]u8 {
            return try a.dupe(u8, "png-bytes");
        }
    };

    const FakeApp = struct {
        fn executor() httpx.RequestExecutor {
            unreachable;
        }
    };
    _ = FakeApp;

    const ListenerApp = struct {
        fn executor() @import("antfly_server_test_sources").local_test_sources.raft_transport_http_common.RequestExecutor {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        fn execute(_: *anyopaque, req_alloc: Allocator, req: @import("antfly_server_test_sources").local_test_sources.raft_transport_http_common.HttpRequest) !@import("antfly_server_test_sources").local_test_sources.raft_transport_http_common.HttpResponse {
            try std.testing.expectEqual(@import("antfly_server_test_sources").local_test_sources.raft_transport_http_common.Method.GET, req.method);
            if (std.mem.endsWith(u8, req.uri, "/doc.pdf")) {
                const body = try req_alloc.alloc(u8, 3_062_180);
                @memset(body, 'x');
                return .{
                    .status = 200,
                    .content_type = try req_alloc.dupe(u8, "application/pdf"),
                    .body = body,
                };
            }
            return .{
                .status = 404,
                .content_type = try req_alloc.dupe(u8, "application/pdf"),
                .body = try req_alloc.dupe(u8, "missing"),
            };
        }
    };

    var listener = @import("antfly_server_test_sources").local_test_sources.raft_transport_std_http_listener.StdHttpListener.init(alloc, .{}, ListenerApp.executor());
    defer listener.deinit();
    try listener.start();

    const base_uri = try listener.baseUri(alloc);
    defer alloc.free(base_uri);
    const pdf_url = try std.fmt.allocPrint(alloc, "{s}/doc.pdf", .{base_uri});
    defer alloc.free(pdf_url);

    const json_doc = try std.fmt.allocPrint(alloc, "{{\"pdf_url\":{f}}}", .{std.json.fmt(pdf_url, .{})});
    defer alloc.free(json_doc);

    const backend = pdf_mod.Backend{
        .ptr = undefined,
        .extract_text_fn = FakePdfBackend.extract,
        .render_first_page_png_fn = FakePdfBackend.render,
    };
    var remote_content = scraping.RemoteContentConfig{
        .security = .{ .block_private_ips = false },
    };
    defer remote_content.deinit(alloc);

    const rendered = try renderJsonToTextWithConfig(alloc, "{{remotePDF url=pdf_url}}", json_doc, .{
        .pdf_backend = backend,
        .remote_content = &remote_content,
    });
    defer alloc.free(rendered);
    try std.testing.expectEqualStrings("pdf extracted text", rendered);
}

test "template remote renders remoteMedia pdf mode=render with injected pdf backend" {
    const alloc = std.testing.allocator;

    const FakePdfBackend = struct {
        pub fn extract(_: *const anyopaque, a: Allocator, _: []const u8) ![]u8 {
            return try a.dupe(u8, "pdf extracted text");
        }

        fn render(_: *const anyopaque, a: Allocator, _: []const u8) ![]u8 {
            return try a.dupe(u8, &.{ 1, 2, 3, 4 });
        }
    };

    const ListenerApp = struct {
        fn executor() @import("antfly_server_test_sources").local_test_sources.raft_transport_http_common.RequestExecutor {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        fn execute(_: *anyopaque, req_alloc: Allocator, req: @import("antfly_server_test_sources").local_test_sources.raft_transport_http_common.HttpRequest) !@import("antfly_server_test_sources").local_test_sources.raft_transport_http_common.HttpResponse {
            try std.testing.expectEqual(@import("antfly_server_test_sources").local_test_sources.raft_transport_http_common.Method.GET, req.method);
            return .{
                .status = 200,
                .content_type = try req_alloc.dupe(u8, "application/pdf"),
                .body = try req_alloc.dupe(u8, "%PDF-fake"),
            };
        }
    };

    var listener = @import("antfly_server_test_sources").local_test_sources.raft_transport_std_http_listener.StdHttpListener.init(alloc, .{}, ListenerApp.executor());
    defer listener.deinit();
    try listener.start();

    const base_uri = try listener.baseUri(alloc);
    defer alloc.free(base_uri);
    const pdf_url = try std.fmt.allocPrint(alloc, "{s}/doc.pdf", .{base_uri});
    defer alloc.free(pdf_url);

    const json_doc = try std.fmt.allocPrint(alloc, "{{\"pdf_url\":{f}}}", .{std.json.fmt(pdf_url, .{})});
    defer alloc.free(json_doc);

    const backend = pdf_mod.Backend{
        .ptr = undefined,
        .extract_text_fn = FakePdfBackend.extract,
        .render_first_page_png_fn = FakePdfBackend.render,
    };
    var remote_content = scraping.RemoteContentConfig{
        .security = .{ .block_private_ips = false },
    };
    defer remote_content.deinit(alloc);

    const parts = try renderJsonToPartsWithConfig(alloc, "{{remoteMedia url=pdf_url mode=\"render\"}}", json_doc, .{
        .pdf_backend = backend,
        .remote_content = &remote_content,
    });
    defer template_mod.freeContentParts(alloc, parts);

    try std.testing.expectEqual(@as(usize, 1), parts.len);
    switch (parts[0]) {
        .binary => |binary| {
            try std.testing.expectEqualStrings("image/png", binary.mime_type);
            try std.testing.expectEqualSlices(u8, &.{ 1, 2, 3, 4 }, binary.data);
        },
        else => return error.TestUnexpectedResult,
    }
}

test "template remote preserves http status from shared scraping fetches" {
    const alloc = std.testing.allocator;

    const ListenerApp = struct {
        fn executor() @import("antfly_server_test_sources").local_test_sources.raft_transport_http_common.RequestExecutor {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        fn execute(_: *anyopaque, req_alloc: Allocator, req: @import("antfly_server_test_sources").local_test_sources.raft_transport_http_common.HttpRequest) !@import("antfly_server_test_sources").local_test_sources.raft_transport_http_common.HttpResponse {
            try std.testing.expectEqual(@import("antfly_server_test_sources").local_test_sources.raft_transport_http_common.Method.GET, req.method);
            return .{
                .status = 404,
                .content_type = try req_alloc.dupe(u8, "text/plain"),
                .body = try req_alloc.dupe(u8, "missing"),
            };
        }
    };

    var listener = @import("antfly_server_test_sources").local_test_sources.raft_transport_std_http_listener.StdHttpListener.init(alloc, .{}, ListenerApp.executor());
    defer listener.deinit();
    try listener.start();

    const base_uri = try listener.baseUri(alloc);
    defer alloc.free(base_uri);
    const missing_url = try std.fmt.allocPrint(alloc, "{s}/missing.txt", .{base_uri});
    defer alloc.free(missing_url);

    const json_doc = try std.fmt.allocPrint(alloc, "{{\"missing_url\":{f}}}", .{std.json.fmt(missing_url, .{})});
    defer alloc.free(json_doc);
    var remote_content = scraping.RemoteContentConfig{
        .security = .{
            .block_private_ips = false,
            .max_download_size_bytes = "missing".len,
        },
    };
    defer remote_content.deinit(alloc);

    const rendered = try renderJsonToTextWithConfig(alloc, "{{remoteText url=missing_url}}", json_doc, .{
        .remote_content = &remote_content,
    });
    defer alloc.free(rendered);

    const directives = try template_mod.parseErrorDirectives(alloc, rendered);
    defer template_mod.freeErrorDirectives(alloc, directives);

    try std.testing.expectEqual(@as(usize, 1), directives.len);
    try std.testing.expectEqual(@as(u16, 404), directives[0].status);
    try std.testing.expectEqualStrings("remote fetch failed", directives[0].message);

    const twice = try renderJsonToTextWithConfig(
        alloc,
        "{{remoteText url=missing_url}}{{remoteText url=missing_url}}",
        json_doc,
        .{ .remote_content = &remote_content },
    );
    defer alloc.free(twice);
    const twice_directives = try template_mod.parseErrorDirectives(alloc, twice);
    defer template_mod.freeErrorDirectives(alloc, twice_directives);
    try std.testing.expectEqual(@as(usize, 2), twice_directives.len);
    try std.testing.expectEqual(@as(u16, 404), twice_directives[0].status);
    try std.testing.expectEqual(@as(u16, 413), twice_directives[1].status);
}

test "template remote validated text rejects oversized remote media directive" {
    const alloc = std.testing.allocator;

    const ListenerApp = struct {
        fn executor() @import("antfly_server_test_sources").local_test_sources.raft_transport_http_common.RequestExecutor {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        fn execute(_: *anyopaque, req_alloc: Allocator, req: @import("antfly_server_test_sources").local_test_sources.raft_transport_http_common.HttpRequest) !@import("antfly_server_test_sources").local_test_sources.raft_transport_http_common.HttpResponse {
            try std.testing.expectEqual(@import("antfly_server_test_sources").local_test_sources.raft_transport_http_common.Method.GET, req.method);
            return .{
                .status = 200,
                .content_type = try req_alloc.dupe(u8, "image/png"),
                .body = try req_alloc.dupe(u8, "0123456789abcdef"),
            };
        }
    };

    var listener = @import("antfly_server_test_sources").local_test_sources.raft_transport_std_http_listener.StdHttpListener.init(alloc, .{}, ListenerApp.executor());
    defer listener.deinit();
    try listener.start();

    const base_uri = try listener.baseUri(alloc);
    defer alloc.free(base_uri);
    const photo_url = try std.fmt.allocPrint(alloc, "{s}/photo.png", .{base_uri});
    defer alloc.free(photo_url);

    const json_doc = try std.fmt.allocPrint(alloc, "{{\"photo\":{f}}}", .{std.json.fmt(photo_url, .{})});
    defer alloc.free(json_doc);
    var remote_content = scraping.RemoteContentConfig{
        .security = .{ .block_private_ips = false, .max_download_size_bytes = 4 },
    };
    defer remote_content.deinit(alloc);

    try std.testing.expectError(
        RenderError.PermanentPromptFailure,
        renderJsonToValidatedTextWithConfig(alloc, "{{remoteMedia url=photo}} fallback text", json_doc, .{
            .remote_content = &remote_content,
        }),
    );
}

test "template remote enforces one aggregate byte budget across helpers" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "first.txt", .data = "ab" });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "exact.txt", .data = "cd" });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "over.txt", .data = "cde" });

    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const first_path = try tmp.dir.realPathFileAlloc(std.testing.io, "first.txt", alloc);
    defer alloc.free(first_path);
    const exact_path = try tmp.dir.realPathFileAlloc(std.testing.io, "exact.txt", alloc);
    defer alloc.free(exact_path);
    const over_path = try tmp.dir.realPathFileAlloc(std.testing.io, "over.txt", alloc);
    defer alloc.free(over_path);

    const json_doc = try std.fmt.allocPrint(alloc,
        \\{{"first":"file://{s}","exact":"file://{s}","over":"file://{s}"}}
    , .{ first_path, exact_path, over_path });
    defer alloc.free(json_doc);

    const allowed_paths = [_][]u8{root};
    const remote_content = scraping.RemoteContentConfig{
        .security = .{
            .allowed_paths = &allowed_paths,
            .max_download_size_bytes = 4,
        },
    };
    try std.testing.expectEqual(@as(u64, 4), try remoteByteBudget(&remote_content));

    const exact = try renderJsonToTextWithConfig(
        alloc,
        "{{remoteText url=first}}{{remoteText url=exact}}",
        json_doc,
        .{ .remote_content = &remote_content },
    );
    defer alloc.free(exact);
    try std.testing.expectEqualStrings("abcd", exact);

    try std.testing.expectError(
        RenderError.PermanentPromptFailure,
        renderJsonToValidatedTextWithConfig(
            alloc,
            "{{remoteText url=first}}{{remoteText url=over}}",
            json_doc,
            .{ .remote_content = &remote_content },
        ),
    );
}

test "template remote helpers deny local files without an explicit allowlist" {
    const alloc = std.testing.allocator;
    const doc = "{\"url\":\"file:///not-opened-without-an-allowlist.txt\"}";
    var cfg = scraping.RemoteContentConfig{ .security = .{ .block_private_ips = true } };
    defer cfg.deinit(alloc);
    for ([_][]const u8{ "{{remoteText url=url}}", "{{remotePDF url=url}}", "{{remoteMedia url=url}}" }) |source| {
        try std.testing.expectError(RenderError.PermanentPromptFailure, renderJsonToValidatedTextWithConfig(alloc, source, doc, .{}));
        try std.testing.expectError(RenderError.PermanentPromptFailure, renderJsonToValidatedTextWithConfig(alloc, source, doc, .{ .remote_content = &cfg, .io = std.testing.io }));
        try std.testing.expectError(RenderError.PermanentPromptFailure, renderJsonToValidatedTextWithConfig(alloc, source, doc, .{
            .remote_content = &cfg,
            .io = std.testing.io,
            .deadline_ns = platform_time.monotonicNs() + 10 * std.time.ns_per_s,
        }));
    }
}

test "template remote media limit skips later fetches without changing the default" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "first.png", .data = "first" });
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "second.png", .data = "second" });

    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const first_path = try tmp.dir.realPathFileAlloc(std.testing.io, "first.png", alloc);
    defer alloc.free(first_path);
    const second_path = try tmp.dir.realPathFileAlloc(std.testing.io, "second.png", alloc);
    defer alloc.free(second_path);
    const missing_path = try std.fs.path.join(alloc, &.{ root, "missing.png" });
    defer alloc.free(missing_path);

    const json_doc = try std.fmt.allocPrint(alloc,
        \\{{"first":"file://{s}","second":"file://{s}","missing":"file://{s}"}}
    , .{ first_path, second_path, missing_path });
    defer alloc.free(json_doc);

    const allowed_paths = [_][]u8{root};
    const remote_content = scraping.RemoteContentConfig{
        .security = .{
            .allowed_paths = &allowed_paths,
            .max_download_size_bytes = 1024,
        },
    };

    const default_parts = try renderJsonToPartsWithConfig(
        alloc,
        "{{remoteMedia url=first}}{{remoteMedia url=second}}",
        json_doc,
        .{ .remote_content = &remote_content },
    );
    defer template_mod.freeContentParts(alloc, default_parts);
    try std.testing.expectEqual(@as(usize, 2), default_parts.len);

    const bounded_parts = try renderJsonToPartsWithConfig(
        alloc,
        "{{remoteMedia url=first}}{{remoteMedia url=missing}}",
        json_doc,
        .{
            .remote_content = &remote_content,
            .max_media_parts = 1,
        },
    );
    defer template_mod.freeContentParts(alloc, bounded_parts);
    try std.testing.expectEqual(@as(usize, 1), bounded_parts.len);
}

test "data URI media consumes the aggregate decoded-byte budget" {
    const alloc = std.testing.allocator;
    const remote_content = scraping.RemoteContentConfig{
        .security = .{ .max_download_size_bytes = 3 },
    };
    const json_doc =
        \\{"image":"data:image/png;base64,YWI="}
    ;

    const one = try renderJsonToPartsWithConfig(
        alloc,
        "{{remoteMedia url=image}}",
        json_doc,
        .{ .remote_content = &remote_content },
    );
    defer template_mod.freeContentParts(alloc, one);
    try std.testing.expectEqual(@as(usize, 1), one.len);

    try std.testing.expectError(
        RenderError.PermanentPromptFailure,
        renderJsonToValidatedTextWithConfig(
            alloc,
            "{{remoteMedia url=image}}{{remoteMedia url=image}}",
            json_doc,
            .{ .remote_content = &remote_content },
        ),
    );
}

test "PDF extract mode emits text even when the media-part limit is exhausted" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "doc.pdf", .data = "%PDF-fake" });

    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const pdf_path = try tmp.dir.realPathFileAlloc(std.testing.io, "doc.pdf", alloc);
    defer alloc.free(pdf_path);
    const json_doc = try std.fmt.allocPrint(alloc, "{{\"pdf\":\"file://{s}\"}}", .{pdf_path});
    defer alloc.free(json_doc);

    const FakePdfBackend = struct {
        pub fn extract(_: *const anyopaque, a: Allocator, _: []const u8) ![]u8 {
            return try a.dupe(u8, "extracted text");
        }

        fn render(_: *const anyopaque, a: Allocator, _: []const u8) ![]u8 {
            return try a.dupe(u8, "png");
        }
    };
    const backend = pdf_mod.Backend{
        .ptr = undefined,
        .extract_text_fn = FakePdfBackend.extract,
        .render_first_page_png_fn = FakePdfBackend.render,
    };
    const allowed_paths = [_][]u8{root};
    const remote_content = scraping.RemoteContentConfig{
        .security = .{
            .allowed_paths = &allowed_paths,
            .max_download_size_bytes = 1024,
        },
    };

    const rendered = try renderJsonToTextWithConfig(
        alloc,
        "{{remoteMedia url=pdf mode=\"extract\"}}",
        json_doc,
        .{
            .pdf_backend = backend,
            .remote_content = &remote_content,
            .max_media_parts = 0,
        },
    );
    defer alloc.free(rendered);
    try std.testing.expectEqualStrings("extracted text", rendered);
}

test "GCS fetch connection scopes fail before resolving secrets and never use ambient fallback" {
    const a = std.testing.allocator;
    const buckets = [_][]u8{@constCast("originals")};
    var cfg = scraping.RemoteContentConfig{};
    defer cfg.gcs_connections.deinit(a);
    try cfg.gcs_connections.put(a, "archive", .{
        .buckets = &buckets,
        .prefix = @constCast("objects/sha256"),
        .credentials = .{ .source = .bearer_token, .bearer_token = @constCast("${secret:missing}") },
    });
    for ([_][]const u8{ "gs://another/objects/sha256/doc.pdf", "gs://originals/objects/sha256-other/doc.pdf", "gs://originals/elsewhere/doc.pdf" }) |uri|
        try std.testing.expectError(error.GcsConnectionNotFoundOrOutOfScope, resolveRemoteContentFetchOptions(a, &cfg, null, uri, "archive"));
    try std.testing.expectError(error.GcsConnectionNotFoundOrOutOfScope, resolveRemoteContentFetchOptions(a, null, null, "gs://originals/objects/sha256/doc.pdf", null));
    try std.testing.expectError(error.GcsConnectionNotFoundOrOutOfScope, resolveRemoteContentFetchOptions(a, &cfg, null, "gs://originals/objects/sha256/doc.pdf", "missing"));
}

test "Azure fetch selects scoped connections and never uses ambient fallback" {
    const a = std.testing.allocator;
    const buckets = [_][]u8{@constCast("originals")};
    var cfg = scraping.RemoteContentConfig{};
    defer cfg.azure_connections.deinit(a);
    const uri = "az://originals/objects/sha256/doc.pdf";
    try std.testing.expectError(error.AzureConnectionNotFoundOrOutOfScope, resolveRemoteContentFetchOptions(a, null, null, uri, null));
    try std.testing.expectError(error.AzureConnectionNotFoundOrOutOfScope, resolveRemoteContentFetchOptions(a, &cfg, null, uri, null));
    try cfg.azure_connections.put(a, "archive", .{
        .account = @constCast("acct"),
        .buckets = &buckets,
        .prefix = @constCast("objects"),
        .credentials = .{ .source = .shared_key, .account_key = @constCast("a2V5") },
    });
    var resolved = try resolveRemoteContentFetchOptions(a, &cfg, null, uri, null);
    defer resolved.deinit(a);
    try std.testing.expectEqualStrings("a2V5", resolved.azure_connection.?.credentials.account_key.?);
    try std.testing.expectError(error.AzureConnectionNotFoundOrOutOfScope, resolveRemoteContentFetchOptions(a, &cfg, null, "abfss://originals@other.dfs.core.windows.net/objects/doc.pdf", "archive"));
    var peer = cfg.azure_connections.get("archive").?;
    peer.account = @constCast("other");
    try cfg.azure_connections.put(a, "peer", peer);
    try std.testing.expectError(error.AmbiguousAzureConnection, resolveRemoteContentFetchOptions(a, &cfg, null, uri, null));
    var named = try resolveRemoteContentFetchOptions(a, &cfg, null, "abfss://originals@other.dfs.core.windows.net/objects/doc.pdf", null);
    defer named.deinit(a);
    try std.testing.expectEqualStrings("other", named.azure_connection.?.account.?);
}

test "GCS fetch auto-selection is scoped and ambiguous peers require an explicit name" {
    const a = std.testing.allocator;
    const buckets = [_][]u8{@constCast("originals")};
    var cfg = scraping.RemoteContentConfig{};
    defer cfg.gcs_connections.deinit(a);
    try cfg.gcs_connections.put(a, "broad", .{ .buckets = &buckets, .prefix = @constCast("objects") });
    try cfg.gcs_connections.put(a, "narrow", .{ .buckets = &buckets, .prefix = @constCast("objects/sha256") });
    var location = try scraping.parseGcsLocationAlloc(a, "gs://originals/objects/sha256/doc.pdf?generation=123");
    defer location.deinit(a);
    try std.testing.expect((try selectGcsConnection(&cfg, &location, null)) == cfg.gcs_connections.getPtr("narrow").?);
    try cfg.gcs_connections.put(a, "peer", .{ .buckets = &buckets, .prefix = @constCast("objects/sha256") });
    try std.testing.expectError(error.AmbiguousGcsConnection, selectGcsConnection(&cfg, &location, null));
    try std.testing.expect((try selectGcsConnection(&cfg, &location, "peer")) == cfg.gcs_connections.getPtr("peer").?);
}

const compiled_pdf_tests = if (@hasDecl(@import("build_options"), "shared_pdf_templates") and @import("build_options").shared_pdf_templates) struct {
    test "compiled template PDF uses shared defaults without changing text or diagnostic directives" {
        const allocator = std.testing.allocator;
        const bytes = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, "lib/pdf/testdata/simple_text_fixture.pdf", allocator, .limited(1024 * 1024));
        defer allocator.free(bytes);
        var context = RenderContext{ .alloc = allocator, .remote_bytes_remaining = 1024 * 1024 };
        const text = switch (context.pdfBytes(bytes, .extract_text)) {
            .bytes => |value| value,
            .failure => return error.UnexpectedPdfFailure,
        };
        defer allocator.free(text);
        try std.testing.expectEqualStrings("Hello Fixture\n", text);
        switch (try pdfBytesForHelper(allocator, &context, "not a PDF", .extract_text)) {
            .bytes => |value| {
                allocator.free(value);
                return error.ExpectedPdfFailure;
            },
            .directive => |directive| {
                defer allocator.free(directive);
                const original = try template_mod.formatErrorDirective(allocator, 0, "InvalidPdfHeader");
                defer allocator.free(original);
                try std.testing.expectEqualStrings(original, directive);
                try std.testing.expect(context.fatal_error == null);
            },
        }
    }

    test "compiled template PDF retains explicit backend overrides and fatal allocation outcomes" {
        const Override = struct {
            fn extract(_: *const anyopaque, _: Allocator, _: []const u8) anyerror![]u8 {
                return error.TemplatePdfOverrideSentinel;
            }
            fn render(_: *const anyopaque, _: Allocator, _: []const u8) anyerror![]u8 {
                return error.TemplatePdfOverrideSentinel;
            }
        };
        const marker: u8 = 0;
        var context = RenderContext{ .alloc = std.testing.allocator, .remote_bytes_remaining = 1024, .pdf_backend = .{ .ptr = &marker, .extract_text_fn = Override.extract, .render_first_page_png_fn = Override.render } };
        switch (context.pdfBytes("", .extract_text)) {
            .bytes => return error.ExpectedOverride,
            .failure => |failure| try std.testing.expectEqualStrings("TemplatePdfOverrideSentinel", failure.name()),
        }
        const bytes = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, "lib/pdf/testdata/simple_text_fixture.pdf", std.testing.allocator, .limited(1024 * 1024));
        defer std.testing.allocator.free(bytes);
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
        context.pdf_backend = null;
        context.alloc = failing.allocator();
        try std.testing.expectError(error.OutOfMemory, pdfBytesForHelper(std.testing.allocator, &context, bytes, .extract_text));
        try std.testing.expectEqual(error.OutOfMemory, context.fatal_error.?);
        try std.testing.expectEqual(failing.allocated_bytes, failing.freed_bytes);
    }
} else struct {};

test {
    _ = compiled_pdf_tests;
}

test "remote fetch transport failures retain retryability through template directives" {
    const a = std.testing.allocator;
    for ([_]anyerror{ error.UnexpectedEof, error.ConnectionResetByPeer, error.ConnectionClosed, error.NameServerFailure }) |failure| {
        const directive = try formatRemoteFetchErrorDirective(a, failure);
        defer a.free(directive);
        try std.testing.expect(std.mem.indexOf(u8, directive, @errorName(failure)) != null);
        try std.testing.expectError(error.TransientPromptFailure, validateRenderedTemplate(a, directive));
    }
    for ([_]anyerror{ error.PathNotAllowed, error.HttpCredentialNotFoundOrOutOfScope, error.InvalidGcsUrl, error.InvalidAzureUrl, error.AzureConnectionNotFoundOrOutOfScope, error.AmbiguousAzureConnection, error.StreamTooLong }) |failure| {
        const directive = try formatRemoteFetchErrorDirective(a, failure);
        defer a.free(directive);
        try std.testing.expectError(error.PermanentPromptFailure, validateRenderedTemplate(a, directive));
    }
}

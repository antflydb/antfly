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
pub const cloudflare = @import("antfly_cloudflare_config");
const audio = @import("antfly_audio_openapi");
const audio_codec = @import("inference_audio");
const httpx = @import("httpx");
const inference_api = @import("inference_api");
const google_auth = @import("antfly_google").auth;
pub const CredentialManager = google_auth.CredentialManager;
const scraping = @import("antfly_scraping");
pub const apple_native = @import("antfly_apple_native");

const Allocator = std.mem.Allocator;
const vertex_auth_scope = "https://www.googleapis.com/auth/cloud-platform";

pub const Request = audio.STTRequest;
pub const Response = audio.STTResponse;
pub const Segment = audio.TranscriptSegment;
pub const WordTimestamp = audio.WordTimestamp;
pub const Speaker = audio.Speaker;

pub const Provider = @import("types.zig").Provider;

pub const Config = struct {
    account_id: ?[]const u8 = null,
    gateway_id: ?[]const u8 = null,
    provider: Provider,
    model: ?[]const u8 = null,
    api_key: ?[]const u8 = null,
    bearer_token: ?[]const u8 = null,
    capability_token: ?[]const u8 = null,
    capability_revision: ?[]const u8 = null,
    /// Runtime-resolved Antfly capability; ignored by third-party providers.
    framed_attachments: bool = false,
    /// Provider-declared hard total-token ceiling for one recognition call.
    /// Document reading charges this entire allowance when usage is unavailable.
    /// Set from the selected deployment/model's limits, never from file size.
    max_total_tokens: ?u64 = null,
    base_url: ?[]const u8 = null,
    url: ?[]const u8 = null,
    api_url: ?[]const u8 = null,
    project_id: ?[]const u8 = null,
    location: ?[]const u8 = null,
    credentials_path: ?[]const u8 = null,
    language_code: ?[]const u8 = null,
    enable_automatic_punctuation: ?bool = null,
    use_enhanced: ?bool = null,
    /// Route-owned hard response ceiling for bounded orchestration.
    max_response_bytes: ?usize = null,
    /// Largest source recording fetched from a URL, in bytes. Defaults to
    /// `default_max_download_bytes`; the inference service applies its own
    /// media admission on top.
    max_download_bytes: ?usize = null,
    /// Ask the provider for timestamped segments (on by default where the
    /// provider supports them).
    timestamps: ?bool = null,
    /// Label transcript phrases with their speakers; present (even empty)
    /// enables it, locally or by the provider where it supports speakers.
    diarization: ?Diarization = null,
    /// Explicitly permit Speech asset preparation. Disabled by default.
    download_assets: bool = false,

    pub fn validate(self: Config) !void {
        return self.validateConfig(false);
    }

    pub fn validateForRegistry(self: Config) !void {
        return self.validateConfig(true);
    }

    fn validateConfig(self: Config, allow_connection_reference: bool) !void {
        const qualified = allow_connection_reference and std.mem.startsWith(u8, (self.model orelse ""), "connections/");
        if (qualified and self.provider == .cloudflare) {
            if (self.account_id != null or self.gateway_id != null) return error.InvalidCloudflareConfig;
        } else if (self.provider == .cloudflare) {
            try cloudflare.identifier(self.account_id orelse return error.InvalidCloudflareConfig);
            try cloudflare.modelId(self.model orelse return error.UnsupportedCloudflareModel);
            if (self.gateway_id) |id| try cloudflare.identifier(id);
        } else if (self.account_id != null or self.gateway_id != null) return error.InvalidCloudflareConfig;
        if (self.diarization) |d| {
            try validateSpeakerLimit(d.max_speakers);
            if (self.provider == .vertex and (d.model != null or d.model_identity != null)) return error.UnsupportedTranscriptionOptions;
        }
        if (self.provider != .apple) return;
        if (self.model != null) return error.InvalidAppleTranscribingConfig;
        if (self.api_key != null or self.bearer_token != null or self.capability_token != null or self.capability_revision != null or
            self.base_url != null or self.url != null or self.api_url != null or self.project_id != null or self.location != null or self.credentials_path != null or
            self.framed_attachments or self.use_enhanced != null or self.enable_automatic_punctuation != null or self.diarization != null)
            return error.UnsupportedAppleTranscriptionOptions;
        if (self.max_download_bytes) |limit| if (limit > default_max_download_bytes) return error.AppleNativeInputTooLarge;
    }

    /// Model sent to the provider. Identity and adapter dispatch must use the
    /// same defaults so explicit and implicit aliases cannot verify each other.
    pub fn effectiveModel(self: Config) ?[]const u8 {
        return self.model orelse switch (self.provider) {
            .openai => "whisper-1",
            .vertex => "latest_long",
            else => null,
        };
    }

    pub fn effectiveLocation(self: Config) ?[]const u8 {
        return if (self.provider == .vertex) self.location orelse "global" else null;
    }

    pub fn effectiveProjectId(self: Config, alloc: Allocator) !?[]const u8 {
        if (self.provider != .vertex) return null;
        return if (self.project_id) |value| try alloc.dupe(u8, value) else try vertexProjectIdFromConfigAlloc(alloc, self.credentials_path);
    }

    /// Owned endpoint with provider-specific defaults resolved by transport.
    pub fn effectiveEndpointAlloc(self: Config, alloc: Allocator) !?[]u8 {
        const native = if (self.provider == .cloudflare) try @import("antfly_cloudflare").nativeEndpointAlloc(alloc, .{
            .account_id = self.account_id orelse return error.InvalidCloudflareConfig,
            .model = self.effectiveModel() orelse return error.UnsupportedCloudflareModel,
            .api_key = "",
            .url = self.effectiveEndpoint(),
        }) else null;
        defer if (native) |value| alloc.free(value);
        const endpoint = native orelse self.effectiveEndpoint() orelse return null;
        return try canonicalEndpointAlloc(alloc, endpoint, self.provider != .cloudflare);
    }

    /// Only routing fields consumed by the adapter may distinguish physical
    /// recognizers. Credentials and ignored provider options never do.
    pub fn modelIdentity(self: Config, alloc: Allocator) ![32]u8 {
        const project = try self.effectiveProjectId(alloc);
        defer if (project) |value| alloc.free(value);
        const endpoint = try self.effectiveEndpointAlloc(alloc);
        defer if (endpoint) |value| alloc.free(value);
        const bytes = try std.json.Stringify.valueAlloc(alloc, .{
            .provider = self.provider,
            .model = self.effectiveModel(),
            .endpoint = endpoint,
            .project = project,
            .location = self.effectiveLocation(),
        }, .{});
        defer alloc.free(bytes);
        var identity: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(bytes, &identity, .{});
        return identity;
    }

    /// Endpoint actually used by each adapter, including provider defaults.
    pub fn effectiveEndpoint(self: Config) ?[]const u8 {
        return switch (self.provider) {
            .openai => self.base_url orelse "https://api.openai.com/v1",
            .vertex => self.base_url orelse "https://speech.googleapis.com/v2",
            .cloudflare => self.base_url orelse self.url,
            .antfly => self.resolvedUrl() orelse "http://127.0.0.1:8080",
            .apple => null,
        };
    }

    pub fn resolvedUrl(self: Config) ?[]const u8 {
        return self.url orelse self.api_url;
    }
};

/// Canonicalize the URL consumed by transport, rather than maintaining a
/// separate identity-only interpretation. Preserve routing paths and queries;
/// scheme/host case, default ports and fragments cannot distinguish models.
fn canonicalEndpointAlloc(a: Allocator, endpoint: []const u8, base: bool) ![]u8 {
    var uri = std.Uri.parse(endpoint) catch return error.InvalidTranscribingConfig;
    const secure = std.ascii.eqlIgnoreCase(uri.scheme, "https");
    if (!secure and !std.ascii.eqlIgnoreCase(uri.scheme, "http")) return error.InvalidTranscribingConfig;
    if (uri.user != null or uri.password != null) return error.InvalidTranscribingConfig;
    const host = uri.host orelse return error.InvalidTranscribingConfig;
    if (host.isEmpty()) return error.InvalidTranscribingConfig;
    const lower_host = try std.ascii.allocLowerString(a, host.percent_encoded);
    defer a.free(lower_host);
    uri.scheme = if (secure) "https" else "http";
    uri.host = .{ .percent_encoded = lower_host };
    if (uri.port == @as(u16, if (secure) 443 else 80)) uri.port = null;
    var output = std.Io.Writer.Allocating.init(a);
    defer output.deinit();
    uri.writeToStream(&output.writer, .{ .scheme = true, .authentication = true, .authority = true }) catch return error.OutOfMemory;
    // Base endpoints are prefixes for /read, /audio/transcriptions or the
    // Vertex resource path. Trim separators here before adapters append them.
    const path = uri.path.percent_encoded;
    output.writer.writeAll(if (base) std.mem.trimEnd(u8, path, "/") else if (path.len == 0) "/" else path) catch return error.OutOfMemory;
    if (uri.query) |query| {
        output.writer.writeByte('?') catch return error.OutOfMemory;
        query.formatQuery(&output.writer) catch return error.OutOfMemory;
    }
    return output.toOwnedSlice();
}

/// A one hour recording is about 30 MB as 64 kbps AAC (a phone voice memo)
/// and about 58 MB as 128 kbps MP3 (a podcast), so the default fetch ceiling
/// covers those with room to spare; `Config.max_download_bytes` raises it.
pub const default_max_download_bytes: usize = 128 << 20;

/// The fetch ceiling for a provider, falling back to the default.
///
/// Zero is treated as unset. The schema's minimum is one byte and a ceiling
/// of zero rejects every recording, so it is always a client that filled in
/// a field it meant to leave out rather than an operator asking for it.
pub fn effectiveMaxDownloadBytes(max_download_bytes: ?usize) usize {
    const configured = if (max_download_bytes) |value| (if (value == 0) null else value) else null;
    return configured orelse default_max_download_bytes;
}

/// Download collection can temporarily retain capacity beyond the final
/// recording length, including encoded bytes while inflating compressed HTTP.
/// Keep this contract at the adapter boundary so callers do not duplicate the
/// downloader's allocation policy. Borrowed recordings need none of this space.
pub fn audioDownloadMemoryPeakBytes(max_download_bytes: ?usize) error{Overflow}!usize {
    return scraping.downloadMemoryPeakBytes(effectiveMaxDownloadBytes(max_download_bytes), scraping.default_download_transport_memory_bytes);
}

fn remoteFetchSecurity(max_download_bytes: ?usize) scraping.ContentSecurityConfig {
    return .{ .max_download_size_bytes = effectiveMaxDownloadBytes(max_download_bytes) };
}

threadlocal var active_runtime: ?*const Runtime = null;

pub const Transcriber = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        transcribe: *const fn (ptr: *anyopaque, alloc: Allocator, req: Request) anyerror!Response,
        deinit: *const fn (ptr: *anyopaque) void,
    };

    pub fn transcribe(self: Transcriber, alloc: Allocator, req: Request) !Response {
        if (req.diarization) |d| try validateSpeakerLimit(d.max_speakers);
        return try self.vtable.transcribe(self.ptr, alloc, req);
    }

    pub fn deinit(self: Transcriber) void {
        self.vtable.deinit(self.ptr);
    }
};

pub const Runtime = struct {
    allocator: Allocator,
    transcribers: std.StringArrayHashMapUnmanaged(Transcriber) = .{},
    default_provider: ?[]const u8 = null,

    pub fn init(alloc: Allocator) Runtime {
        return .{ .allocator = alloc };
    }

    pub fn deinit(self: *Runtime) void {
        var it = self.transcribers.iterator();
        while (it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            entry.value_ptr.*.deinit();
        }
        self.transcribers.deinit(self.allocator);
        self.* = undefined;
    }

    pub fn registerOwnedTranscriber(self: *Runtime, name: []const u8, transcriber: Transcriber) !void {
        const key = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(key);
        const gop = try self.transcribers.getOrPut(self.allocator, key);
        if (gop.found_existing) {
            transcriber.deinit();
            return error.DuplicateTranscribingProviderName;
        }
        gop.key_ptr.* = key;
        gop.value_ptr.* = transcriber;
        if (self.default_provider == null) self.default_provider = gop.key_ptr.*;
    }

    pub fn loadFromRegistry(self: *Runtime, http: *httpx.Client, registry: *const Registry) !void {
        var it = registry.configs.iterator();
        while (it.next()) |entry| {
            const transcriber = try initTranscriber(self.allocator, http, entry.value_ptr.*);
            errdefer transcriber.deinit();
            try self.registerOwnedTranscriber(entry.key_ptr.*, transcriber);
        }
        if (registry.default_provider) |name| {
            const idx = self.transcribers.getIndex(name) orelse return error.UnknownTranscribingProvider;
            self.default_provider = self.transcribers.keys()[idx];
        }
    }

    pub fn get(self: *const Runtime, name: ?[]const u8) !Transcriber {
        const resolved = name orelse self.default_provider orelse return error.NoDefaultTranscribingProvider;
        return self.transcribers.get(canonicalName(resolved)) orelse return error.UnknownTranscribingProvider;
    }
};

pub fn setActiveRuntime(runtime: ?*const Runtime) void {
    active_runtime = runtime;
}

pub fn getActiveRuntime() ?*const Runtime {
    return active_runtime;
}

/// Deployment-owned audio leaves available to document orchestration.
/// Names stay in the transcribers namespace; credentials never enter requests
/// or document definitions.
pub const NamedConfig = struct { name: []const u8, config: Config };

pub const Registry = struct {
    allocator: Allocator,
    configs: std.StringArrayHashMapUnmanaged(Config) = .{},
    default_provider: ?[]const u8 = null,

    pub fn init(alloc: Allocator) Registry {
        return .{ .allocator = alloc };
    }

    /// Borrow configuration strings for the lifetime of this registry.
    pub fn hostedReaders(self: *const Registry, a: Allocator) ![]NamedConfig {
        var out = std.ArrayList(NamedConfig).empty;
        errdefer out.deinit(a);
        for (self.configs.keys(), self.configs.values()) |name, cfg| {
            if (cfg.provider != .antfly) try out.append(a, .{ .name = name, .config = cfg });
        }
        return out.toOwnedSlice(a);
    }

    pub fn deinit(self: *Registry) void {
        var it = self.configs.iterator();
        while (it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            deinitConfig(self.allocator, entry.value_ptr);
        }
        self.configs.deinit(self.allocator);
        self.* = undefined;
    }

    pub fn parseFromValue(alloc: Allocator, value: std.json.Value) !Registry {
        if (value != .object) return error.InvalidTranscribingConfig;

        var registry = Registry.init(alloc);
        errdefer registry.deinit();

        var it = value.object.iterator();
        while (it.next()) |entry| {
            var parsed = try std.json.parseFromValue(Config, alloc, entry.value_ptr.*, .{
                .allocate = .alloc_always,
                .ignore_unknown_fields = true,
            });
            defer parsed.deinit();
            try registry.registerConfig(entry.key_ptr.*, parsed.value);
        }
        return registry;
    }

    pub fn registerConfig(self: *Registry, name: []const u8, cfg: Config) !void {
        try cfg.validateForRegistry();
        const key = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(key);
        const owned = try cloneConfig(self.allocator, cfg);
        errdefer deinitConfigValue(self.allocator, owned);

        const gop = try self.configs.getOrPut(self.allocator, key);
        if (gop.found_existing) {
            return error.DuplicateTranscribingProviderName;
        }
        gop.key_ptr.* = key;
        gop.value_ptr.* = owned;
        if (self.default_provider == null) self.default_provider = gop.key_ptr.*;
    }

    pub fn defaultProviderName(self: *const Registry) ?[]const u8 {
        return self.default_provider;
    }

    pub fn getConfig(self: *const Registry, name: ?[]const u8) !Config {
        const resolved = name orelse self.default_provider orelse return error.NoDefaultTranscribingProvider;
        return self.configs.get(canonicalName(resolved)) orelse return error.UnknownTranscribingProvider;
    }
};

/// Every `?[]const u8` field of `Config` is owned text that a stored copy
/// must duplicate; every other field is a plain value. Walking the fields
/// keeps the two in step, so adding an option cannot silently drop it from
/// a registered provider (which is how `max_download_bytes` was lost).
fn configOwnsText(comptime T: type) bool {
    return T == ?[]const u8;
}

pub fn cloneConfig(alloc: Allocator, cfg: Config) !Config {
    var owned = cfg;
    inline for (@typeInfo(Config).@"struct".field_names, @typeInfo(Config).@"struct".field_types) |reflected_name, field_type| {
        if (comptime configOwnsText(field_type)) @field(owned, reflected_name) = null;
    }
    owned.diarization = null;
    errdefer deinitConfig(alloc, &owned);
    inline for (@typeInfo(Config).@"struct".field_names, @typeInfo(Config).@"struct".field_types) |reflected_name, field_type| {
        if (comptime configOwnsText(field_type)) {
            @field(owned, reflected_name) = try dupOpt(alloc, @field(cfg, reflected_name));
        }
    }
    if (cfg.diarization) |d| owned.diarization = try dupeDiarization(alloc, d);
    return owned;
}

pub fn deinitConfig(alloc: Allocator, cfg: *Config) void {
    inline for (@typeInfo(Config).@"struct".field_names, @typeInfo(Config).@"struct".field_types) |reflected_name, field_type| {
        if (comptime configOwnsText(field_type)) freeOpt(alloc, @field(cfg, reflected_name));
    }
    freeDiarization(alloc, cfg.diarization);
    cfg.* = undefined;
}

/// The transcript as one line per phrase prefixed with its speaker label
/// (`SPEAKER_00: ...`) when diarization labelled any segment; otherwise the
/// plain text. Caller frees the result.
pub fn speakerAttributedTextAlloc(alloc: Allocator, response: *const Response) ![]u8 {
    try requireComplete(response.*);
    const segments = response.segments orelse return try alloc.dupe(u8, response.text orelse "");
    var any_speaker = false;
    for (segments) |segment| {
        if (segment.speaker != null) any_speaker = true;
    }
    if (!any_speaker) return try alloc.dupe(u8, response.text orelse "");

    var out = std.ArrayList(u8).empty;
    errdefer out.deinit(alloc);
    var previous_speaker: ?[]const u8 = null;
    var line_open = false;
    for (segments) |segment| {
        const text = std.mem.trim(u8, segment.text orelse "", " \t\r\n");
        if (text.len == 0) continue;
        const same_speaker = if (segment.speaker) |speaker|
            (if (previous_speaker) |previous| std.mem.eql(u8, speaker, previous) else false)
        else
            previous_speaker == null and line_open;
        if (same_speaker) {
            try out.append(alloc, ' ');
        } else {
            if (line_open) try out.append(alloc, '\n');
            if (segment.speaker) |speaker| {
                try out.appendSlice(alloc, speaker);
                try out.appendSlice(alloc, ": ");
            }
            previous_speaker = segment.speaker;
            line_open = true;
        }
        try out.appendSlice(alloc, text);
    }
    return try out.toOwnedSlice(alloc);
}

/// Text-only consumers cannot retain a completion status. Refuse explicitly
/// incomplete recognition before it becomes ordinary evidence or template text.
pub fn requireComplete(response: Response) !void {
    if (response.status) |status| {
        if (std.mem.eql(u8, status, "complete")) return;
        if (std.mem.eql(u8, status, "truncated")) return error.ReadOutputTruncated;
        if (std.mem.eql(u8, status, "unresolved")) return error.DocumentUnresolved;
        return error.InvalidInferenceResponse;
    }
}

test "audio read plain text consumers refuse incomplete recognition" {
    const a = std.testing.allocator;
    try std.testing.expectError(error.ReadOutputTruncated, speakerAttributedTextAlloc(a, &.{ .text = "partial", .status = "truncated" }));
    try std.testing.expectError(error.DocumentUnresolved, speakerAttributedTextAlloc(a, &.{ .text = "", .status = "unresolved" }));
    const silence = try speakerAttributedTextAlloc(a, &.{ .text = "", .status = "complete" });
    defer a.free(silence);
    try std.testing.expectEqualStrings("", silence);
}

test "speaker attributed text joins consecutive phrases of one speaker" {
    const segments = [_]Segment{
        .{ .text = "Hello there.", .speaker = "SPEAKER_00" },
        .{ .text = "How are you?", .speaker = "SPEAKER_00" },
        .{ .text = "Fine, thanks.", .speaker = "SPEAKER_01" },
        .{ .text = "(unlabelled)", .speaker = null },
        .{ .text = "Good.", .speaker = "SPEAKER_00" },
    };
    const response = Response{ .text = "ignored", .segments = &segments };
    const text = try speakerAttributedTextAlloc(std.testing.allocator, &response);
    defer std.testing.allocator.free(text);
    try std.testing.expectEqualStrings(
        "SPEAKER_00: Hello there. How are you?\nSPEAKER_01: Fine, thanks.\n(unlabelled)\nSPEAKER_00: Good.",
        text,
    );

    const plain = Response{ .text = "plain", .segments = &[_]Segment{.{ .text = "plain" }} };
    const plain_text = try speakerAttributedTextAlloc(std.testing.allocator, &plain);
    defer std.testing.allocator.free(plain_text);
    try std.testing.expectEqualStrings("plain", plain_text);
}

pub fn deinitResponse(alloc: Allocator, response: *Response) void {
    freeOpt(alloc, response.status);
    freeOpt(alloc, response.text);
    freeOpt(alloc, response.language);
    if (response.segments) |segments| {
        for (segments) |segment| {
            var owned = segment;
            deinitSegment(alloc, &owned);
        }
        alloc.free(@constCast(segments));
    }
    if (response.speakers) |speakers| {
        for (speakers) |speaker| {
            var owned = speaker;
            deinitSpeaker(alloc, &owned);
        }
        alloc.free(@constCast(speakers));
    }
    response.* = undefined;
}

fn cloneResponse(alloc: Allocator, value: Response) !Response {
    var result = value;
    result.status = null;
    result.text = null;
    result.language = null;
    result.segments = null;
    result.speakers = null;
    errdefer deinitResponse(alloc, &result);
    result.status = try dupOpt(alloc, value.status);
    result.text = try dupOpt(alloc, value.text);
    result.language = try dupOpt(alloc, value.language);
    if (value.segments) |segments| {
        const owned = try alloc.alloc(Segment, segments.len);
        for (owned) |*segment| segment.* = .{};
        result.segments = owned;
        for (segments, owned) |source, *target| {
            target.start_ms = source.start_ms;
            target.end_ms = source.end_ms;
            target.text = try dupOpt(alloc, source.text);
            target.speaker = try dupOpt(alloc, source.speaker);
            if (source.speakers) |labels| target.speakers = try dupLabels(alloc, labels);
            if (source.words) |words| {
                const copied = try alloc.alloc(WordTimestamp, words.len);
                for (copied) |*word| word.* = .{};
                target.words = copied;
                for (words, copied) |word, *copy| {
                    copy.start_ms = word.start_ms;
                    copy.end_ms = word.end_ms;
                    copy.word = try dupOpt(alloc, word.word);
                }
            }
        }
    }
    if (value.speakers) |speakers| {
        const owned = try alloc.alloc(Speaker, speakers.len);
        for (owned) |*speaker| speaker.* = .{};
        result.speakers = owned;
        for (speakers, owned) |source, *target| {
            target.id = try dupOpt(alloc, source.id);
            target.label = try dupOpt(alloc, source.label);
        }
    }
    return result;
}

fn deinitConfigValue(alloc: Allocator, cfg: Config) void {
    var owned = cfg;
    deinitConfig(alloc, &owned);
}

/// Frees one segment's owned text, speaker label and word list. Exposed so
/// callers that build segments themselves can unwind a partial batch with
/// the same rules the response teardown uses.
pub fn deinitSegment(alloc: Allocator, segment: *Segment) void {
    freeOpt(alloc, segment.text);
    freeOpt(alloc, segment.speaker);
    if (segment.speakers) |labels| {
        for (labels) |label| alloc.free(label);
        alloc.free(@constCast(labels));
    }
    if (segment.words) |words| {
        for (words) |word| {
            var owned = word;
            deinitWordTimestamp(alloc, &owned);
        }
        alloc.free(@constCast(words));
    }
    segment.* = undefined;
}

fn deinitWordTimestamp(alloc: Allocator, word: *WordTimestamp) void {
    freeOpt(alloc, word.word);
    word.* = undefined;
}

fn deinitSpeaker(alloc: Allocator, speaker: *Speaker) void {
    freeOpt(alloc, speaker.id);
    freeOpt(alloc, speaker.label);
    speaker.* = undefined;
}

pub const RemoteOptions = struct {
    /// Runtime-owned credential cache. Only credential identity and scope are
    /// retained there; request buffers, deadlines and cancellation stay local.
    credential_manager: ?*CredentialManager = null,
    /// Trusted caller-owned recording already resolved under the document source
    /// policy. Borrowed only for this invocation; never parsed from provider JSON.
    resolved_audio: ?[]const u8 = null,
    /// Encoded attachment bound for routes that resolve audio for upload.
    max_encoded_bytes_per_attachment: ?usize = null,
    /// MIME evidence for a borrowed recording, used by framed transports.
    resolved_audio_content_type: ?[]const u8 = null,
    source_table: []const u8 = "",
    timeout_ms: ?u64 = null,
    cancellation: ?httpx.CancellationToken = null,

    fn checkEncodedAttachment(self: @This(), size: usize) !void {
        if (self.max_encoded_bytes_per_attachment) |cap| if (size > cap) return error.EncodedAttachmentTooLarge;
    }
};

fn initTranscriber(alloc: Allocator, http: *httpx.Client, cfg: Config) !Transcriber {
    return initTranscriberWithOptions(alloc, http, cfg, .{});
}

fn initTranscriberWithOptions(alloc: Allocator, http: *httpx.Client, cfg: Config, options: RemoteOptions) !Transcriber {
    try cfg.validate();
    return switch (cfg.provider) {
        .antfly => try AntflyTranscriberState.init(alloc, http, cfg, options),
        .cloudflare => try CloudflareTranscriberState.init(alloc, http, cfg, options),
        .openai => try OpenAiTranscriberState.init(alloc, http, cfg, options),
        .vertex => try VertexTranscriberState.init(alloc, http, cfg, options),
        .apple => try AppleTranscriberState.init(alloc, http, cfg, options),
    };
}

const AppleTranscriberState = struct {
    alloc: Allocator,
    http: *httpx.Client,
    cfg: Config,
    options: RemoteOptions,

    fn init(alloc: Allocator, http: *httpx.Client, cfg: Config, options: RemoteOptions) !Transcriber {
        const state = try alloc.create(@This());
        errdefer alloc.destroy(state);
        state.* = .{ .alloc = alloc, .http = http, .cfg = try cloneConfig(alloc, cfg), .options = options };
        return .{ .ptr = state, .vtable = &.{ .transcribe = transcribe, .deinit = deinit } };
    }
    fn deinit(ptr: *anyopaque) void {
        const state: *@This() = @ptrCast(@alignCast(ptr));
        deinitConfig(state.alloc, &state.cfg);
        state.alloc.destroy(state);
    }
    fn transcribe(ptr: *anyopaque, alloc: Allocator, request: Request) !Response {
        const state: *@This() = @ptrCast(@alignCast(ptr));
        try apple_native.checkAvailable();
        if (state.options.cancellation) |token| if (token.isCancelled()) return error.Cancelled;
        const started = apple_native.time.monotonicNs();
        if (request.diarization != null) return error.UnsupportedAppleTranscriptionOptions;
        const json_request = try std.json.Stringify.valueAlloc(alloc, .{
            .language = request.language orelse state.cfg.language_code orelse "en-US",
            .timestamps = request.timestamps orelse state.cfg.timestamps orelse true,
            .download_assets = state.cfg.download_assets,
        }, .{});
        defer alloc.free(json_request);
        var downloaded: ?scraping.DownloadedContent = null;
        defer if (downloaded) |*content| content.deinit(alloc);
        const audio_bytes = if (state.options.resolved_audio) |bytes| blk: {
            if (bytes.len > effectiveMaxDownloadBytes(state.cfg.max_download_bytes)) return error.AppleNativeInputTooLarge;
            break :blk bytes;
        } else blk: {
            const security = remoteFetchSecurity(state.cfg.max_download_bytes);
            const credentials: ?scraping.S3CredentialsConfig = if (request.s3_credentials) |value| .{
                .endpoint = if (value.endpoint) |field| @constCast(field) else null,
                .use_ssl = value.use_ssl,
                .access_key_id = if (value.access_key_id) |field| @constCast(field) else null,
                .secret_access_key = if (value.secret_access_key) |field| @constCast(field) else null,
                .session_token = if (value.session_token) |field| @constCast(field) else null,
            } else null;
            downloaded = scraping.downloadContentAllocWithContext(alloc, .{
                .io = state.http.io,
                .timeout_ms = state.options.timeout_ms,
                .cancellation = if (state.options.cancellation) |token| scraping.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn) else null,
            }, request.url, &security, if (credentials) |*value| value else null) catch |err| {
                if (err == error.Canceled) return error.Cancelled;
                return err;
            };
            break :blk downloaded.?.data;
        };
        try state.options.checkEncodedAttachment(audio_bytes.len);
        const timeout_ms = state.options.timeout_ms orelse 0;
        const deadline = if (timeout_ms == 0) null else started +| (timeout_ms *| std.time.ns_per_ms);
        const control = AppleAudioControl{ .deadline = deadline, .cancellation = state.options.cancellation };
        try AppleAudioControl.check(&control);
        const wav = if (audio_codec.detectFormat(audio_bytes) == .webm)
            try appleWebmToWav(alloc, audio_bytes, .{ .context = &control, .check_fn = AppleAudioControl.check })
        else
            null;
        defer if (wav) |bytes| alloc.free(bytes);
        try AppleAudioControl.check(&control);
        const remaining_ms = if (deadline) |end| @max(1, (end -| apple_native.time.monotonicNs()) / std.time.ns_per_ms) else null;
        const response_json = try apple_native.invoke(alloc, .transcribe, json_request, wav orelse audio_bytes, state.cfg.max_response_bytes orelse (8 * 1024 * 1024), .{
            .timeout_ms = remaining_ms,
            .cancellation = state.options.cancellation,
        });
        defer alloc.free(response_json);
        var parsed = try std.json.parseFromSlice(Response, alloc, response_json, .{ .allocate = .alloc_always });
        defer parsed.deinit();
        return cloneResponse(alloc, parsed.value);
    }
};

const AppleAudioControl = struct {
    deadline: ?u64,
    cancellation: ?httpx.CancellationToken,

    fn check(raw: ?*const anyopaque) !void {
        const self: *const AppleAudioControl = @ptrCast(@alignCast(raw.?));
        if (self.cancellation) |token| if (token.isCancelled()) return error.Cancelled;
        if (self.deadline) |end| if (apple_native.time.monotonicNs() >= end) return error.Timeout;
    }
};

fn appleWebmToWav(alloc: Allocator, bytes: []const u8, control: audio_codec.work_control.Control) ![]u8 {
    var decoded = audio_codec.decodeBounded(alloc, bytes, .{ .format_hint = .webm, .control = control }, apple_native.workspace_bytes) catch |err| switch (err) {
        error.AudioTooLarge => return error.AppleNativeInputTooLarge,
        error.OutOfMemory, error.Timeout, error.Cancelled => return err,
        else => return error.UnsupportedAudioFormat,
    };
    defer decoded.deinit();
    if (decoded.samples.len > @as(usize, decoded.sample_rate) * 3600) return error.AppleSpeechDurationExceeded;

    const sample_rate = 16_000;
    try control.check();
    const samples = try audio_codec.copyOrResample(alloc, decoded.samples, decoded.sample_rate, sample_rate);
    defer alloc.free(samples);
    try control.check();
    return audio_codec.wav.encodeMono(alloc, samples, .{ .audio_format = 1, .sample_rate = sample_rate, .bits_per_sample = 16 });
}

test "Apple transcription converts WebM Opus to mono PCM WAV" {
    const alloc = std.testing.allocator;
    const fixture = @embedFile("testdata/apple-speech.webm");
    const wav = try appleWebmToWav(alloc, fixture, .{});
    defer alloc.free(wav);
    const pcm = try audio_codec.wav.parseData(wav);
    try std.testing.expectEqual(@as(u16, 1), pcm.channels);
    try std.testing.expectEqual(@as(u16, 1), pcm.format.audio_format);
    try std.testing.expectEqual(@as(u16, 16), pcm.format.bits_per_sample);
    try std.testing.expectEqual(@as(u32, 16_000), pcm.format.sample_rate);
    const original = try audio_codec.wav.parseData(@embedFile("testdata/apple-speech.wav"));
    try std.testing.expectEqual(original.data.len, pcm.data.len);
    try std.testing.expectError(error.UnsupportedAudioFormat, appleWebmToWav(alloc, fixture[0..4], .{}));

    const cancelled = std.atomic.Value(bool).init(true);
    const control = AppleAudioControl{ .deadline = null, .cancellation = httpx.CancellationToken.fromAtomic(&cancelled) };
    try std.testing.expectError(error.Cancelled, appleWebmToWav(alloc, fixture, .{ .context = &control, .check_fn = AppleAudioControl.check }));
}

test "Apple transcription validates native options and owns cloned timestamps" {
    try (Config{ .provider = .apple }).validate();
    try std.testing.expectError(error.UnsupportedAppleTranscriptionOptions, (Config{ .provider = .apple, .diarization = .{} }).validate());
    try std.testing.expectError(error.InvalidAppleTranscribingConfig, (Config{ .provider = .apple, .model = "whisper-1" }).validate());
    try std.testing.expectError(error.InvalidAppleTranscribingConfig, (Config{ .provider = .apple, .model = "speech-transcriber" }).validate());
    try std.testing.expectError(error.InvalidAppleTranscribingConfig, (Config{ .provider = .apple, .model = "" }).validate());
    const Check = struct {
        fn run(alloc: Allocator) !void {
            var response = try cloneResponse(alloc, .{
                .text = "hello",
                .language = "en-US",
                .duration_ms = 100,
                .segments = &.{.{ .text = "hello", .start_ms = 0, .end_ms = 100, .words = &.{.{ .word = "hello", .start_ms = 0, .end_ms = 100 }} }},
            });
            defer deinitResponse(alloc, &response);
            try std.testing.expectEqualStrings("hello", response.segments.?[0].words.?[0].word.?);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "Apple transcription recognizes a recording with phrase and word timestamps" {
    if (!apple_native.enabled) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    const fixture = @embedFile("testdata/apple-speech.wav");
    const encoded = try alloc.alloc(u8, std.base64.standard.Encoder.calcSize(fixture.len));
    defer alloc.free(encoded);
    _ = std.base64.standard.Encoder.encode(encoded, fixture);
    const uri = try std.fmt.allocPrint(alloc, "data:audio/wav;base64,{s}", .{encoded});
    defer alloc.free(uri);
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    var client = httpx.Client.initWithConfig(alloc, io_impl.io(), .{});
    defer client.deinit();
    var response = try transcribeWithConfig(alloc, &client, .{ .provider = .apple, .language_code = "en-US" }, .{
        .url = uri,
        .timestamps = true,
    }, .{ .timeout_ms = 60_000 });
    defer deinitResponse(alloc, &response);
    try std.testing.expectEqualStrings("The quick brown fox jumps over the lazy dog.", response.text.?);
    try std.testing.expect(response.duration_ms.? > 2000 and response.duration_ms.? < 3000);
    try std.testing.expect(response.segments.?.len > 0);
    for (response.segments.?) |segment| {
        try std.testing.expect(segment.start_ms.? >= 0 and segment.end_ms.? <= response.duration_ms.?);
        const words = segment.words.?;
        try std.testing.expect(words.len > 0);
        for (words) |word| try std.testing.expect(word.start_ms.? >= segment.start_ms.? and word.end_ms.? <= segment.end_ms.?);
    }
    // Framed dictation and document extraction pass borrowed audio bytes.
    const webm = @embedFile("testdata/apple-speech.webm");
    var borrowed = try transcribeWithConfig(alloc, &client, .{ .provider = .apple, .language_code = "en-US" }, .{
        .url = "http://127.0.0.1:1/must-not-fetch.webm",
    }, .{ .resolved_audio = webm, .timeout_ms = 60_000 });
    defer deinitResponse(alloc, &borrowed);
    try std.testing.expectEqualStrings("The quick brown fox jumps over the lazy dog.", borrowed.text.?);
    try std.testing.expectError(error.AppleNativeInputTooLarge, transcribeWithConfig(alloc, &client, .{ .provider = .apple, .max_download_bytes = 1 }, .{ .url = "http://127.0.0.1:1/must-not-fetch.wav" }, .{ .resolved_audio = fixture }));
    try std.testing.expectError(error.UnsupportedAppleSpeechLocale, transcribeWithConfig(alloc, &client, .{ .provider = .apple, .language_code = "xx-XX" }, .{ .url = uri }, .{}));
    try std.testing.expectError(error.ResponseTooLarge, transcribeWithConfig(alloc, &client, .{ .provider = .apple, .max_response_bytes = 16 }, .{ .url = uri }, .{}));
    // Keep the recording compact while representing more than an hour of
    // audio: the PCM fixture has 39,946 frames, or 3,994.6 seconds at 10 Hz.
    const long_fixture = try alloc.dupe(u8, fixture);
    defer alloc.free(long_fixture);
    std.mem.writeInt(u32, long_fixture[24..28], 10, .little);
    std.mem.writeInt(u32, long_fixture[28..32], 20, .little);
    _ = std.base64.standard.Encoder.encode(encoded, long_fixture);
    const long_uri = try std.fmt.allocPrint(alloc, "data:audio/wav;base64,{s}", .{encoded});
    defer alloc.free(long_uri);
    try std.testing.expectError(error.AppleSpeechDurationExceeded, transcribeWithConfig(alloc, &client, .{ .provider = .apple }, .{ .url = long_uri }, .{ .timeout_ms = 60_000 }));
    const cancelled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.Cancelled, transcribeWithConfig(alloc, &client, .{ .provider = .apple }, .{ .url = uri }, .{
        .cancellation = httpx.CancellationToken.fromAtomic(&cancelled),
    }));
}

/// Provider configuration projected into the public request's option names.
/// These borrowed values are shared by typed and native wire adapters.
pub const RequestDefaults = struct {
    language: ?[]const u8,
    timestamps: ?bool,
    diarization: ?Diarization,
};

fn validateSpeakerLimit(limit: ?i64) !void {
    if (limit) |n| if (n < 1 or n > 8) return error.UnsupportedTranscriptionOptions;
}

/// Request-level diarization settings; present means diarize.
pub const Diarization = audio.STTDiarization;

/// The diarization a provider configuration asks for by default.
pub fn configDiarization(cfg: Config) ?Diarization {
    return cfg.diarization;
}

fn dupeDiarization(alloc: Allocator, d: Diarization) !Diarization {
    const model = try dupOpt(alloc, d.model);
    errdefer freeOpt(alloc, model);
    return .{ .model = model, .model_identity = try dupOpt(alloc, d.model_identity), .max_speakers = d.max_speakers, .min_silence_ms = d.min_silence_ms };
}

fn freeDiarization(alloc: Allocator, value: ?Diarization) void {
    const d = value orelse return;
    freeOpt(alloc, d.model);
    freeOpt(alloc, d.model_identity);
}

/// Read-option form of request diarization settings.
pub const ReadDiarization = @typeInfo(@FieldType(inference_api.AudioReadOptions, "diarization")).optional.child;

pub fn readDiarization(value: ?Diarization) ?ReadDiarization {
    const d = value orelse return null;
    return .{ .model = d.model, .model_identity = d.model_identity, .max_speakers = d.max_speakers, .min_silence_ms = d.min_silence_ms };
}

pub fn requestDefaults(cfg: Config) RequestDefaults {
    return .{ .language = cfg.language_code, .timestamps = cfg.timestamps, .diarization = configDiarization(cfg) };
}

/// Request overrides win, including explicit false values. Borrowed defaults
/// are applied before choosing an in-process or remote adapter.
pub fn withRequestDefaults(cfg: Config, request: Request) Request {
    const defaults = requestDefaults(cfg);
    var effective = request;
    effective.language = request.language orelse defaults.language;
    effective.timestamps = request.timestamps orelse defaults.timestamps;
    effective.diarization = request.diarization orelse defaults.diarization;
    return effective;
}

pub fn transcribeWithConfig(
    alloc: Allocator,
    http: *httpx.Client,
    cfg: Config,
    request: Request,
    options: RemoteOptions,
) !Response {
    const transcriber = try initTranscriberWithOptions(alloc, http, cfg, options);
    defer transcriber.deinit();
    return try transcriber.transcribe(alloc, withRequestDefaults(cfg, request));
}

const AntflyTranscriberState = struct {
    alloc: Allocator,
    options: RemoteOptions,
    http: *httpx.Client,
    api_url: []const u8,
    auth_header: ?[2][]const u8 = null,
    capability_token: ?[]const u8 = null,
    capability_revision: ?[]const u8 = null,
    source_table: ?[]u8 = null,
    model: []const u8,
    language_code: ?[]const u8 = null,
    max_response_bytes: ?usize = null,
    max_download_bytes: ?usize = null,
    cancellation: ?httpx.CancellationToken = null,
    framed_attachments: bool = false,
    /// Provider-level default for speaker labels; a request may override it.
    /// Owned strings.
    diarization: ?Diarization = null,
    timestamps: ?bool = null,

    fn init(alloc: Allocator, http: *httpx.Client, cfg: Config, options: RemoteOptions) !Transcriber {
        const configured_model = cfg.model orelse return error.InvalidTranscribingConfig;
        const model_name = std.mem.trim(u8, configured_model, " \t\r\n");
        if (model_name.len == 0) return error.InvalidTranscribingConfig;
        const state = try alloc.create(AntflyTranscriberState);
        errdefer alloc.destroy(state);

        const api_url = (try cfg.effectiveEndpointAlloc(alloc)).?;
        errdefer alloc.free(api_url);
        const model = try alloc.dupe(u8, model_name);
        errdefer alloc.free(model);
        const capability_token = try dupOpt(alloc, cfg.capability_token);
        errdefer freeOpt(alloc, capability_token);
        const capability_revision = try dupOpt(alloc, cfg.capability_revision);
        errdefer freeOpt(alloc, capability_revision);
        const source_table = if (options.source_table.len > 0)
            try alloc.dupe(u8, options.source_table)
        else
            null;
        errdefer freeOpt(alloc, source_table);
        const language_code = try dupOpt(alloc, cfg.language_code);
        errdefer freeOpt(alloc, language_code);

        state.* = .{
            .alloc = alloc,
            .options = options,
            .http = http,
            .api_url = api_url,
            .model = model,
            .capability_token = capability_token,
            .capability_revision = capability_revision,
            .source_table = source_table,
            .language_code = language_code,
            .max_response_bytes = cfg.max_response_bytes,
            .max_download_bytes = cfg.max_download_bytes,
            .cancellation = options.cancellation,
            .framed_attachments = cfg.framed_attachments,
            .timestamps = cfg.timestamps,
        };
        errdefer freeDiarization(alloc, state.diarization);
        if (cfg.diarization) |d| state.diarization = try dupeDiarization(alloc, d);
        if (cfg.bearer_token orelse cfg.api_key) |token| {
            try state.setBearer(token);
        }

        return .{
            .ptr = state,
            .vtable = &.{
                .transcribe = transcribe,
                .deinit = deinit,
            },
        };
    }

    pub fn deinit(ptr: *anyopaque) void {
        const self: *AntflyTranscriberState = @ptrCast(@alignCast(ptr));
        self.alloc.free(self.api_url);
        self.alloc.free(self.model);
        freeOpt(self.alloc, self.language_code);
        freeOpt(self.alloc, self.capability_token);
        freeOpt(self.alloc, self.capability_revision);
        freeOpt(self.alloc, self.source_table);
        freeDiarization(self.alloc, self.diarization);
        if (self.auth_header) |header| self.alloc.free(header[1]);
        self.alloc.destroy(self);
    }

    fn setBearer(self: *AntflyTranscriberState, token: []const u8) !void {
        if (self.auth_header) |header| self.alloc.free(header[1]);
        self.auth_header = .{
            "Authorization",
            try std.fmt.allocPrint(self.alloc, "Bearer {s}", .{token}),
        };
    }

    fn transcribe(ptr: *anyopaque, alloc: Allocator, req: Request) anyerror!Response {
        const self: *AntflyTranscriberState = @ptrCast(@alignCast(ptr));
        const control = google_auth.RequestControl.fromTimeout(self.options.timeout_ms, self.options.cancellation);
        var audio_content = try resolveAudioContentWithContext(alloc, self.http.io, req.url, self.max_download_bytes, self.options, control);
        defer audio_content.deinit(alloc);
        const audio_bytes = audio_content.bytes();
        const url = try std.fmt.allocPrint(alloc, "{s}/read", .{self.api_url});
        defer alloc.free(url);
        const body = try antflyAudioReadBodyAlloc(alloc, self.model, .{
            .language = req.language orelse self.language_code,
            .timestamps = req.timestamps orelse self.timestamps,
            .diarization = readDiarization(req.diarization orelse self.diarization),
        }, audio_bytes, self.framed_attachments);
        defer alloc.free(body);

        var header_buf: [5][2][]const u8 = undefined;
        var header_count: usize = 0;
        if (self.auth_header) |header| {
            header_buf[header_count] = header;
            header_count += 1;
        }
        if (self.source_table) |source_table| {
            header_buf[header_count] = .{ "X-Antfly-Source-Table", source_table };
            header_count += 1;
        }
        if (self.capability_token) |token| {
            header_buf[header_count] = .{ "X-Antfly-Capability-Token", token };
            header_count += 1;
        }
        if (self.capability_revision) |revision| {
            header_buf[header_count] = .{ "X-Antfly-Capability-Revision", revision };
            header_count += 1;
        }
        var framed_body: ?httpx.attachment_envelope.EncodedSegments = null;
        defer if (framed_body) |*value| value.deinit();
        if (self.framed_attachments) {
            framed_body = try httpx.attachment_envelope.encodeSegmentsAlloc(alloc, body, &.{.{
                .mime_type = try audioContentType(audio_bytes, audio_content.contentType(self.options)),
                .data = audio_bytes,
            }});
            header_buf[header_count] = .{ "Content-Type", httpx.attachment_envelope.content_type };
            header_count += 1;
        }
        const headers = header_buf[0..header_count];
        var resp = try self.http.post(url, .{
            .json = if (self.framed_attachments) null else body,
            .borrowed_body_segments = if (framed_body) |value| value.segments else null,
            .headers = headers,
            .timeout_ms = try control.remainingTimeoutMs(),
            .max_response_size = self.max_response_bytes,
            .cancellation = self.cancellation,
        });
        defer resp.deinit();
        if (!resp.ok()) {
            const stale = resp.headers.get("X-Antfly-Capability-Stale");
            if (resp.status.code == 409 and stale != null and
                std.ascii.eqlIgnoreCase(std.mem.trim(u8, stale.?, " \t"), "true"))
                return error.InferenceCapabilitiesStale;
            return audioReadResponseError(alloc, resp.body orelse "");
        }

        const payload = resp.body orelse return error.EmptyResponse;
        var parsed = try std.json.parseFromSlice(inference_api.types.ReadResponse, alloc, payload, .{
            .ignore_unknown_fields = true,
        });
        defer parsed.deinit();

        const first = if (parsed.value.data.len > 0) parsed.value.data[0] else return error.EmptyResponse;
        return fromReadObjectAlloc(alloc, first);
    }
};

/// Keep one exact-sized JSON request body. Encoding into a separate base64
/// string would retain two recording-sized buffers and violate the public
/// boundary's base64-payload memory contract.
const Base64Audio = struct {
    bytes: []const u8,
    pub fn jsonStringify(value: @This(), jw: *std.json.Stringify) !void {
        try jw.beginWriteRaw();
        try jw.writer.writeByte('"');
        try std.base64.standard.Encoder.encodeWriter(jw.writer, value.bytes);
        try jw.writer.writeByte('"');
        jw.endWriteRaw();
    }
};

fn audioJsonBodyAlloc(a: Allocator, metadata: anytype, body_value: anytype, bytes: []const u8) ![]u8 {
    const options: std.json.Stringify.Options = .{ .emit_null_optional_fields = false };
    const empty = try std.json.Stringify.valueAlloc(a, metadata, options);
    defer a.free(empty);
    const size = try std.math.add(usize, empty.len, std.base64.standard.Encoder.calcSize(bytes.len));
    const body = try a.alloc(u8, size);
    errdefer a.free(body);
    var output = std.Io.Writer.fixed(body);
    try std.json.Stringify.value(body_value, options, &output);
    std.debug.assert(output.end == body.len);
    return body;
}

fn antflyAudioReadBodyAlloc(a: Allocator, model: []const u8, options: inference_api.AudioReadOptions, bytes: []const u8, framed: bool) ![]u8 {
    if (framed) return std.json.Stringify.valueAlloc(a, .{ .model = model, .audio_options = options, .audio = "attachment:0" }, .{ .emit_null_optional_fields = false });
    return audioJsonBodyAlloc(a, .{ .model = model, .audio_options = options, .audio = "" }, .{ .model = model, .audio_options = options, .audio = Base64Audio{ .bytes = bytes } }, bytes);
}

/// Resolve MIME from shared native format detection when a caller has no MIME
/// evidence. Preserve explicit audio/container declarations for the receiver's
/// codec-aware validation; never invent a generic binary audio attachment.
pub fn audioContentType(bytes: []const u8, hint: ?[]const u8) ![]const u8 {
    if (hint) |mime| {
        const essence = try scraping.data_uri.mediaTypeEssence(mime);
        if (audio_codec.detectFormatFromMime(essence) != null) return mime;
        if (!std.ascii.eqlIgnoreCase(essence, "application/octet-stream")) return error.UnsupportedAudioFormat;
    }
    return audio_codec.mimeForBytes(bytes);
}

/// Label raw base64 from dictation using a bounded header sample. The provider
/// still validates and decodes the complete source under its download limit.
pub fn base64AudioSourceAlloc(a: Allocator, encoded: []const u8) ![]u8 {
    const decoder = std.base64.standard.Decoder;
    var header: [96]u8 = undefined;
    const prefix = encoded[0..@min(encoded.len, header.len / 3 * 4)];
    const mime = detected: {
        const len = decoder.calcSizeForSlice(prefix) catch break :detected "application/octet-stream";
        decoder.decode(header[0..len], prefix) catch break :detected "application/octet-stream";
        break :detected audio_codec.mimeForBytes(header[0..len]) catch "application/octet-stream";
    };
    return scraping.data_uri.withEncodedPayload(a, mime, .base64, encoded);
}

/// URL-only local callbacks share this compatibility boundary. The source is
/// borrowed until return; only its inline transport representation is owned.
pub fn inlineAudioSourceAlloc(a: Allocator, bytes: []const u8, mime_hint: ?[]const u8, max_bytes: ?usize) ![]u8 {
    if (bytes.len > effectiveMaxDownloadBytes(max_bytes)) return error.ResponseTooLarge;
    const mime = try audioContentType(bytes, mime_hint);
    if (!scraping.data_uri.canEmbedMediaType(mime)) return error.InvalidDataUri;
    const prefix_len = "data:;base64,".len + mime.len;
    const result = try a.alloc(u8, try std.math.add(usize, prefix_len, std.base64.standard.Encoder.calcSize(bytes.len)));
    errdefer a.free(result);
    _ = try std.fmt.bufPrint(result[0..prefix_len], "data:{s};base64,", .{mime});
    _ = std.base64.standard.Encoder.encode(result[prefix_len..], bytes);
    return result;
}

fn audioReadResponseError(alloc: Allocator, body: []const u8) anyerror {
    if (body.len > 4096) return error.TranscribeRequestFailed;
    var parsed = std.json.parseFromSlice(std.json.Value, alloc, body, .{}) catch return error.TranscribeRequestFailed;
    defer parsed.deinit();
    if (parsed.value != .object) return error.TranscribeRequestFailed;
    const failure = parsed.value.object.get("error") orelse return error.TranscribeRequestFailed;
    const code = if (failure == .string) failure.string else if (failure == .object) blk: {
        const value = failure.object.get("code") orelse return error.TranscribeRequestFailed;
        break :blk if (value == .string) value.string else return error.TranscribeRequestFailed;
    } else return error.TranscribeRequestFailed;
    if (std.mem.eql(u8, code, "AUDIO_TOO_LONG")) return error.AudioTooLong;
    if (std.mem.eql(u8, code, "AUDIO_TOO_LARGE")) return error.AudioTooLarge;
    inline for (.{ error.UnsupportedAudioReadCapability, error.AudioTooLong, error.InvalidTranscriptionLanguage, error.SpeakerModelUnavailable, error.DocumentUnresolved }) |err| {
        if (std.mem.eql(u8, code, @errorName(err))) return err;
    }
    return error.TranscribeRequestFailed;
}

test "audio read adapter preserves native capability failures" {
    const a = std.testing.allocator;
    try std.testing.expectEqual(error.UnsupportedAudioReadCapability, audioReadResponseError(a, "{\"error\":\"UnsupportedAudioReadCapability\"}"));
    try std.testing.expectEqual(error.AudioTooLong, audioReadResponseError(a, "{\"error\":{\"code\":\"AudioTooLong\"}}"));
    try std.testing.expectEqual(error.AudioTooLong, audioReadResponseError(a, "{\"error\":\"AUDIO_TOO_LONG\"}"));
    try std.testing.expectEqual(error.TranscribeRequestFailed, audioReadResponseError(a, "not JSON"));
}

/// Validate the features implemented by the selected provider adapter before
/// downloading media or submitting recognition. Antfly validates its own
/// selected backend, including every configured fallback.
pub fn validateReadOptions(cfg: Config, options: inference_api.AudioReadOptions) !void {
    if (options.language) |language| if (std.mem.trim(u8, language, " \t\r\n").len == 0) return error.InvalidTranscriptionLanguage;
    if (options.diarization) |d| {
        validateSpeakerLimit(d.max_speakers) catch return error.UnsupportedAudioReadCapability;
        if (cfg.provider == .vertex and (d.model != null or d.model_identity != null)) return error.UnsupportedAudioReadCapability;
    }
    if (cfg.provider == .antfly) return;
    if (options.diarization != null and cfg.provider != .vertex) return error.UnsupportedAudioReadCapability;
    if ((options.timestamps orelse false) and cfg.provider == .openai and
        !std.mem.eql(u8, std.mem.trim(u8, cfg.effectiveModel().?, " \t\r\n"), "whisper-1")) return error.UnsupportedAudioReadCapability;
}

fn appendDistinctSpeaker(a: Allocator, speakers: *std.ArrayList([]const u8), label: []const u8) !void {
    for (speakers.items) |existing| if (std.mem.eql(u8, existing, label)) return;
    try speakers.append(a, label);
}

/// A hosted recognizer participates in read through the same STT adapter used
/// by internal consumers. Keep measured timing and status; unavailable duration
/// and usage remain explicitly unknown instead of being synthesized.
pub fn readResponseJsonAlloc(a: Allocator, model: []const u8, cfg: Config, response: Response, options: inference_api.AudioReadOptions) ![]u8 {
    try validateReadOptions(cfg, options);
    if (response.duration_ms) |duration| if (duration < 0) return error.InvalidInferenceResponse;
    const text = response.text orelse "";
    var segments = std.ArrayList(inference_api.AudioReadSegment).empty;
    defer segments.deinit(a);
    var speakers = std.ArrayList([]const u8).empty;
    defer speakers.deinit(a);
    const alignment = (options.timestamps orelse false) or options.diarization != null;
    if (alignment) {
        const phrases = response.segments orelse if (text.len == 0) &.{} else return error.UnsupportedAudioReadCapability;
        var cursor: usize = 0;
        for (phrases) |phrase| {
            const content = std.mem.trim(u8, phrase.text orelse "", " \t\r\n");
            if (content.len == 0) continue;
            const start = phrase.start_ms orelse return error.InvalidInferenceResponse;
            const end = phrase.end_ms orelse return error.InvalidInferenceResponse;
            if (start < 0 or end < start) return error.InvalidInferenceResponse;
            if (response.duration_ms) |duration| if (end > duration) return error.InvalidInferenceResponse;
            const offset = std.mem.indexOfPos(u8, text, cursor, content) orelse return error.InvalidInferenceResponse;
            cursor = offset + content.len;
            const speaker = if (options.diarization != null) phrase.speaker orelse return error.UnsupportedAudioReadCapability else null;
            const overlap = if (options.diarization != null) phrase.speakers else null;
            if (speaker) |primary| {
                try appendDistinctSpeaker(a, &speakers, primary);
                for (overlap orelse &.{}) |label| try appendDistinctSpeaker(a, &speakers, label);
            }
            try segments.append(a, .{ .text = content, .granularity = .{ .value = "phrase" }, .text_start = @intCast(offset), .text_end = @intCast(cursor), .start_ms = start, .end_ms = end, .speaker = .fromNullable(speaker), .speakers = .fromNullable(overlap) });
        }
        if (text.len > 0 and segments.items.len == 0) return error.UnsupportedAudioReadCapability;
    }
    const items = [_]inference_api.ReadObject{.{
        .object = "read",
        .index = 0,
        .source_id = "audio-0",
        .number = 1,
        .kind = "audio",
        .coordinate_space = "none",
        .origin = "transcription",
        .text = text,
        .status = response.status orelse if (text.len == 0) "unresolved" else "complete",
        .audio = .{ .value = .{
            .duration_ms = response.duration_ms,
            .language = .fromNullable(options.language orelse response.language),
            .language_source = if (options.language != null) "forced" else if (response.language != null and (cfg.provider == .openai or cfg.provider == .cloudflare)) "detected" else "unknown",
            .segments = .fromNullable(if (alignment) segments.items else null),
            .speakers = .fromNullable(if (options.diarization != null) speakers.items else null),
            .speakers_saturated = .fromNullable(if (options.diarization != null) response.speakers_saturated else null),
            .speakers_dropped = .fromNullable(if (options.diarization != null) response.speakers_dropped else null),
        } },
    }};
    return std.json.Stringify.valueAlloc(a, inference_api.ReadResponse{ .object = "list", .model = model, .data = &items, .usage = null }, .{});
}

test "audio read hosted adapters preserve temporal evidence and reject unsupported features" {
    const a = std.testing.allocator;
    const cfg = Config{ .provider = .openai, .model = "whisper-1" };
    try validateReadOptions(cfg, .{ .language = "en", .timestamps = true });
    try std.testing.expectError(error.UnsupportedAudioReadCapability, validateReadOptions(cfg, .{ .diarization = .{} }));
    try std.testing.expectError(error.UnsupportedAudioReadCapability, validateReadOptions(.{ .provider = .openai, .model = "gpt-4o-mini-transcribe" }, .{ .timestamps = true }));
    const json = try readResponseJsonAlloc(a, "transcribers/meeting", cfg, .{
        .text = "hello",
        .status = "truncated",
        .duration_ms = 90000,
        .segments = &.{.{ .text = "hello", .start_ms = 65000, .end_ms = 66000 }},
    }, .{ .language = "en", .timestamps = true });
    defer a.free(json);
    var parsed = try std.json.parseFromSlice(inference_api.ReadResponse, a, json, .{});
    defer parsed.deinit();
    const item = parsed.value.data[0];
    try std.testing.expectEqualStrings("truncated", item.status.?);
    try std.testing.expectEqualStrings("forced", item.audio.valueOrNull().?.language_source.?);
    try std.testing.expectEqual(@as(i64, 65000), item.audio.valueOrNull().?.segments.valueOrNull().?[0].start_ms);
    try std.testing.expectEqual(@as(i64, 5), item.audio.valueOrNull().?.segments.valueOrNull().?[0].text_end);
    try std.testing.expect(parsed.value.usage == null);
    const unknown = try readResponseJsonAlloc(a, "speech", cfg, .{ .text = "" }, .{});
    defer a.free(unknown);
    var empty = try std.json.parseFromSlice(inference_api.ReadResponse, a, unknown, .{});
    defer empty.deinit();
    try std.testing.expectEqualStrings("unresolved", empty.value.data[0].status.?);
    try std.testing.expect(empty.value.data[0].audio.valueOrNull().?.duration_ms == null);
    try std.testing.expectError(error.InvalidInferenceResponse, readResponseJsonAlloc(a, "speech", cfg, .{ .text = "", .duration_ms = -1 }, .{}));
}

pub fn fromReadObjectAlloc(alloc: Allocator, first: inference_api.types.ReadObject) !Response {
    const metadata = first.audio.valueOrNull();
    var response = Response{
        .text = try alloc.dupe(u8, first.text),
        .duration_ms = if (metadata) |value| value.duration_ms else null,
        .speakers_saturated = if (metadata) |value| value.speakers_saturated.valueOrNull() else null,
        .speakers_dropped = if (metadata) |value| value.speakers_dropped.valueOrNull() else null,
    };
    errdefer deinitResponse(alloc, &response);
    response.status = try dupOpt(alloc, first.status);
    response.language = try dupOpt(alloc, if (metadata) |value| value.language.valueOrNull() else null);
    if (if (metadata) |value| value.segments.valueOrNull() else null) |api_segments| response.segments = try antflySegmentsAlloc(alloc, api_segments);
    if (if (metadata) |value| value.speakers.valueOrNull() else null) |api_speakers| response.speakers = try antflySpeakersAlloc(alloc, api_speakers);
    return response;
}

/// The inference service's timestamped phrases as shared transcript segments.
fn antflySegmentsAlloc(alloc: Allocator, api_segments: []const inference_api.types.AudioReadSegment) ![]Segment {
    const segments = try alloc.alloc(Segment, api_segments.len);
    var filled: usize = 0;
    errdefer {
        for (segments[0..filled]) |segment| {
            var owned = segment;
            deinitSegment(alloc, &owned);
        }
        alloc.free(segments);
    }
    for (api_segments, 0..) |api_segment, i| {
        const words = try alloc.alloc(WordTimestamp, 0);
        errdefer alloc.free(words);
        const text = try alloc.dupe(u8, api_segment.text);
        errdefer alloc.free(text);
        const speaker = try dupOpt(alloc, api_segment.speaker.valueOrNull());
        errdefer freeOpt(alloc, speaker);
        const speakers = if (api_segment.speakers.valueOrNull()) |labels| try dupLabels(alloc, labels) else null;
        segments[i] = .{
            .text = text,
            .start_ms = api_segment.start_ms,
            .end_ms = api_segment.end_ms,
            .words = words,
            .speaker = speaker,
            .speakers = speakers,
        };
        filled += 1;
    }
    return segments;
}

/// Owned copies of speaker labels. Caller frees each label and the slice.
pub fn dupLabels(alloc: Allocator, labels: []const []const u8) ![]const []const u8 {
    const out = try alloc.alloc([]const u8, labels.len);
    var filled: usize = 0;
    errdefer {
        for (out[0..filled]) |label| alloc.free(label);
        alloc.free(out);
    }
    for (labels, out) |label, *slot| {
        slot.* = try alloc.dupe(u8, label);
        filled += 1;
    }
    return out;
}

/// The speakers a diarized inference response reports, in its order.
fn antflySpeakersAlloc(alloc: Allocator, api_speakers: []const []const u8) ![]Speaker {
    const speakers = try alloc.alloc(Speaker, api_speakers.len);
    var filled: usize = 0;
    errdefer {
        for (speakers[0..filled]) |speaker| {
            var owned = speaker;
            deinitSpeaker(alloc, &owned);
        }
        alloc.free(speakers);
    }
    for (api_speakers, 0..) |label, i| {
        const id = try alloc.dupe(u8, label);
        errdefer alloc.free(id);
        speakers[i] = .{ .id = id, .label = try alloc.dupe(u8, label) };
        filled += 1;
    }
    return speakers;
}

const CloudflareTranscriberState = struct {
    alloc: Allocator,
    http: *httpx.Client,
    cfg: Config,
    options: RemoteOptions,

    fn init(a: Allocator, http: *httpx.Client, cfg: Config, options: RemoteOptions) !Transcriber {
        if (!std.mem.eql(u8, cfg.model.?, "@cf/openai/whisper-large-v3-turbo")) return error.UnsupportedCloudflareModel;
        if (cfg.diarization != null or cfg.use_enhanced != null or cfg.enable_automatic_punctuation != null) return error.UnsupportedTranscriptionOptions;
        const self = try a.create(@This());
        errdefer a.destroy(self);
        self.* = .{ .alloc = a, .http = http, .cfg = try cloneConfig(a, cfg), .options = options };
        return .{ .ptr = self, .vtable = &.{ .transcribe = transcribe, .deinit = deinit } };
    }
    fn deinit(raw: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        deinitConfig(self.alloc, &self.cfg);
        self.alloc.destroy(self);
    }
    fn transcribe(raw: *anyopaque, a: Allocator, req: Request) anyerror!Response {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (req.diarization != null) return error.UnsupportedTranscriptionOptions;
        const control = google_auth.RequestControl.fromTimeout(self.options.timeout_ms, self.options.cancellation);
        var content = try resolveAudioContentWithContext(a, self.http.io, req.url, self.cfg.max_download_bytes, self.options, control);
        defer content.deinit(a);
        const bytes = content.bytes();
        const language = req.language orelse self.cfg.language_code;
        const wire = try audioJsonBodyAlloc(a, .{ .audio = "", .language = language }, .{ .audio = Base64Audio{ .bytes = bytes }, .language = language }, bytes);
        defer a.free(wire);
        const cf = @import("antfly_cloudflare");
        const endpoint = try self.cfg.effectiveEndpointAlloc(a);
        defer if (endpoint) |value| a.free(value);
        var response = try cf.postNativeEncoded(self.http, a, .{
            .account_id = self.cfg.account_id.?,
            .model = self.cfg.model.?,
            .api_key = self.cfg.bearer_token orelse self.cfg.api_key orelse return error.MissingCloudflareCredentials,
            .gateway_id = self.cfg.gateway_id,
            .url = endpoint,
        }, wire, .{
            .max_response_bytes = self.cfg.max_response_bytes orelse httpx.types.default_max_body_size,
            .timeout_ms = try control.remainingTimeoutMs(),
            .cancellation = self.options.cancellation,
        });
        defer response.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const value = try cf.decodeNative(arena.allocator(), response.body orelse return error.InvalidCloudflareResponse);
        return cloudflareTranscript(a, value, req.timestamps orelse self.cfg.timestamps orelse true);
    }
};

fn cloudflareTimestamp(seconds: f64) !i64 {
    return secondsToMs(seconds) catch return error.InvalidCloudflareResponse;
}

fn cloudflareTranscript(a: Allocator, value: std.json.Value, timestamps: bool) !Response {
    var parsed = std.json.parseFromValue(cloudflare.wire.types.WhisperLargeV3TurboOutput, a, value, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidCloudflareResponse,
    };
    defer parsed.deinit();
    const wire = parsed.value;
    var response = Response{};
    errdefer deinitResponse(a, &response);
    response.text = try a.dupe(u8, wire.text);
    if (wire.transcription_info) |info| {
        response.language = try dupOpt(a, info.language);
        response.duration_ms = if (info.duration) |duration| try cloudflareTimestamp(duration) else null;
    }
    if (timestamps) if (wire.segments) |segments| {
        const output = try a.alloc(Segment, segments.len);
        @memset(output, .{});
        response.segments = output;
        for (segments, output) |segment, *out| {
            const start = try cloudflareTimestamp(segment.start orelse return error.InvalidCloudflareResponse);
            const end = try cloudflareTimestamp(segment.end orelse return error.InvalidCloudflareResponse);
            if (end < start) return error.InvalidCloudflareResponse;
            out.* = .{ .start_ms = start, .end_ms = end };
            out.text = try dupOpt(a, segment.text);
            if (segment.words) |words| {
                const items = try a.alloc(WordTimestamp, words.len);
                @memset(items, .{});
                out.words = items;
                for (words, items) |word, *item| {
                    const word_start = try cloudflareTimestamp(word.start orelse return error.InvalidCloudflareResponse);
                    const word_end = try cloudflareTimestamp(word.end orelse return error.InvalidCloudflareResponse);
                    if (word_end < word_start or word_start < start or word_end > end) return error.InvalidCloudflareResponse;
                    item.* = .{ .start_ms = word_start, .end_ms = word_end };
                    item.word = try dupOpt(a, word.word);
                }
            }
        }
    };
    return response;
}

pub fn testCloudflareTranscription() !void {
    const a = std.testing.allocator;
    var parsed = try std.json.parseFromSlice(std.json.Value, a,
        \\{"text":"hello","transcription_info":{"language":"en","duration":1},"segments":[{"start":0,"end":1,"text":"hello","words":[{"word":"hello","start":0.1,"end":0.9}]}]}
    , .{});
    defer parsed.deinit();
    var response = try cloudflareTranscript(a, parsed.value, true);
    defer deinitResponse(a, &response);
    try std.testing.expectEqualStrings("en", response.language.?);
    try std.testing.expectEqual(@as(i64, 1000), response.duration_ms.?);
    try std.testing.expectEqual(@as(i64, 100), response.segments.?[0].words.?[0].start_ms.?);
    try std.testing.expectError(error.InvalidCloudflareResponse, cloudflareTimestamp(std.math.inf(f64)));
    try std.testing.expectError(error.InvalidCloudflareResponse, cloudflareTimestamp(-1));
}

const OpenAiTranscriberState = struct {
    alloc: Allocator,
    options: RemoteOptions = .{},
    http: *httpx.Client,
    base_url: []const u8,
    auth_header: ?[2][]const u8 = null,
    model: []const u8,
    language_code: ?[]const u8 = null,
    max_response_bytes: ?usize = null,
    max_download_bytes: ?usize = null,

    fn init(alloc: Allocator, http: *httpx.Client, cfg: Config, options: RemoteOptions) !Transcriber {
        const state = try alloc.create(OpenAiTranscriberState);
        errdefer alloc.destroy(state);

        state.* = .{
            .alloc = alloc,
            .options = options,
            .http = http,
            .base_url = "",
            .model = "",
            .language_code = null,
            .max_response_bytes = cfg.max_response_bytes,
            .max_download_bytes = cfg.max_download_bytes,
        };
        errdefer state.deinitState();
        state.base_url = (try cfg.effectiveEndpointAlloc(alloc)).?;
        state.model = try alloc.dupe(u8, cfg.effectiveModel().?);
        state.language_code = try dupOpt(alloc, cfg.language_code);

        if (cfg.bearer_token orelse cfg.api_key) |token| try state.setBearer(token);

        return .{
            .ptr = state,
            .vtable = &.{
                .transcribe = transcribe,
                .deinit = deinit,
            },
        };
    }

    pub fn deinit(ptr: *anyopaque) void {
        const self: *OpenAiTranscriberState = @ptrCast(@alignCast(ptr));
        self.deinitState();
        self.alloc.destroy(self);
    }

    fn deinitState(self: *OpenAiTranscriberState) void {
        self.alloc.free(self.base_url);
        self.alloc.free(self.model);
        freeOpt(self.alloc, self.language_code);
        if (self.auth_header) |header| self.alloc.free(header[1]);
    }

    fn setBearer(self: *OpenAiTranscriberState, token: []const u8) !void {
        if (self.auth_header) |header| self.alloc.free(header[1]);
        self.auth_header = .{
            "Authorization",
            try std.fmt.allocPrint(self.alloc, "Bearer {s}", .{token}),
        };
    }

    fn transcribe(ptr: *anyopaque, alloc: Allocator, req: Request) anyerror!Response {
        const self: *OpenAiTranscriberState = @ptrCast(@alignCast(ptr));
        if (req.diarization != null) return error.UnsupportedTranscriptionOptions;
        const control = google_auth.RequestControl.fromTimeout(self.options.timeout_ms, self.options.cancellation);
        var content = try resolveAudioContentWithContext(alloc, self.http.io, req.url, self.max_download_bytes, self.options, control);
        defer content.deinit(alloc);
        const audio_bytes = content.bytes();

        const content_type = openAiAudioContentType(audio_bytes, content.contentType(self.options));
        const multipart = try buildOpenAiMultipartAlloc(alloc, self.http.io, self.model, req.language orelse self.language_code, audio_bytes, content_type);
        defer alloc.free(multipart.prefix);
        defer alloc.free(multipart.suffix);
        const segments = [_][]const u8{ multipart.prefix, audio_bytes, multipart.suffix };
        defer alloc.free(multipart.content_type);

        const url = try std.fmt.allocPrint(alloc, "{s}/audio/transcriptions", .{self.base_url});
        defer alloc.free(url);

        var headers = std.ArrayList([2][]const u8).empty;
        defer headers.deinit(alloc);
        try headers.append(alloc, .{ "Content-Type", multipart.content_type });
        if (self.auth_header) |header| try headers.append(alloc, header);

        var resp = try self.http.post(url, .{
            .borrowed_body_segments = &segments,
            .headers = headers.items,
            .max_response_size = self.max_response_bytes,
            .timeout_ms = try control.remainingTimeoutMs(),
            .cancellation = self.options.cancellation,
            .max_retries = 0,
            .follow_redirects = false,
            .cookies_enabled = false,
        });
        defer resp.deinit();
        if (!resp.ok()) return error.TranscribeRequestFailed;

        const payload = resp.body orelse return error.EmptyResponse;
        return try parseOpenAiVerboseResponseAlloc(alloc, payload);
    }
};

/// An OpenAI transcription response. `verbose_json` carries language,
/// duration and segments (seconds become milliseconds here); `json` carries
/// only `text`, and every other field stays absent.
fn parseOpenAiVerboseResponseAlloc(alloc: Allocator, payload: []const u8) !Response {
    const Body = struct {
        text: ?[]const u8 = null,
        language: ?[]const u8 = null,
        duration: ?f64 = null,
        segments: []const struct {
            start: f64 = 0,
            end: f64 = 0,
            text: ?[]const u8 = null,
        } = &.{},
    };
    var parsed = try std.json.parseFromSlice(Body, alloc, payload, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    const duration_ms = if (parsed.value.duration) |seconds| try secondsToMs(seconds) else null;
    var response = Response{
        .text = try dupOpt(alloc, parsed.value.text),
        .duration_ms = duration_ms,
    };
    errdefer deinitResponse(alloc, &response);
    response.language = try dupOpt(alloc, parsed.value.language);
    if (parsed.value.segments.len > 0) {
        const segments = try alloc.alloc(Segment, parsed.value.segments.len);
        var filled: usize = 0;
        errdefer {
            for (segments[0..filled]) |segment| {
                var owned = segment;
                deinitSegment(alloc, &owned);
            }
            alloc.free(segments);
        }
        for (parsed.value.segments, 0..) |segment, i| {
            const start_ms = try secondsToMs(segment.start);
            const end_ms = try secondsToMs(segment.end);
            if (end_ms < start_ms) return error.InvalidInferenceResponse;
            segments[i] = .{
                .text = try dupOpt(alloc, if (segment.text) |text| std.mem.trim(u8, text, " ") else null),
                .start_ms = start_ms,
                .end_ms = end_ms,
            };
            filled += 1;
        }
        response.segments = segments;
    }
    return response;
}

fn secondsToMs(seconds: f64) !i64 {
    if (!std.math.isFinite(seconds) or seconds < 0) return error.InvalidInferenceResponse;
    const milliseconds = @round(seconds * 1000.0);
    // f64(maxInt(i64)) rounds up to 2^63, which is already out of range.
    if (!std.math.isFinite(milliseconds) or milliseconds >= 0x1p63) return error.InvalidInferenceResponse;
    return @intFromFloat(milliseconds);
}

const VertexTranscriberState = struct {
    alloc: Allocator,
    options: RemoteOptions = .{},
    http: *httpx.Client,
    base_url: []const u8,
    auth_header: ?[2][]const u8 = null,
    token_source: ?*google_auth.CachedTokenSource = null,
    credentials_path: ?[]const u8 = null,
    project_id: []const u8,
    location: []const u8,
    model: []const u8,
    language_code: []const u8,
    enable_automatic_punctuation: ?bool = null,
    max_response_bytes: ?usize = null,
    max_download_bytes: ?usize = null,
    /// Provider-level defaults for the request options. A request may
    /// override either; a registered provider that asks for speaker labels
    /// must get them even when the caller says nothing about them.
    timestamps: ?bool = null,
    diarization: ?bool = null,
    max_speakers: ?u8 = null,

    fn init(alloc: Allocator, http: *httpx.Client, cfg: Config, options: RemoteOptions) !Transcriber {
        const state = try alloc.create(VertexTranscriberState);
        errdefer alloc.destroy(state);

        state.* = .{
            .alloc = alloc,
            .options = options,
            .http = http,
            .base_url = "",
            .project_id = "",
            .location = "",
            .model = "",
            .language_code = "",
            .enable_automatic_punctuation = cfg.enable_automatic_punctuation,
            .max_response_bytes = cfg.max_response_bytes,
            .max_download_bytes = cfg.max_download_bytes,
            .timestamps = cfg.timestamps,
            .diarization = cfg.diarization != null,
            .max_speakers = if (cfg.diarization) |d| if (d.max_speakers) |n| @intCast(n) else null else null,
        };
        errdefer state.deinitState();
        state.base_url = (try cfg.effectiveEndpointAlloc(alloc)).?;
        state.project_id = try cfg.effectiveProjectId(alloc) orelse return error.InvalidTranscribingConfig;
        state.location = try alloc.dupe(u8, cfg.effectiveLocation().?);
        state.model = try alloc.dupe(u8, cfg.effectiveModel().?);
        state.language_code = try alloc.dupe(u8, cfg.language_code orelse "en-US");

        if (cfg.bearer_token orelse cfg.api_key) |token| {
            try state.setBearer(token);
        } else if (options.credential_manager != null) {
            state.credentials_path = try dupOpt(alloc, cfg.credentials_path);
        } else {
            state.token_source = try initVertexTokenSource(alloc, cfg.credentials_path);
        }

        return .{
            .ptr = state,
            .vtable = &.{
                .transcribe = transcribe,
                .deinit = deinit,
            },
        };
    }

    fn deinitState(self: *VertexTranscriberState) void {
        self.alloc.free(self.base_url);
        self.alloc.free(self.project_id);
        freeOpt(self.alloc, self.credentials_path);
        self.alloc.free(self.location);
        self.alloc.free(self.model);
        self.alloc.free(self.language_code);
        if (self.auth_header) |header| self.alloc.free(header[1]);
        if (self.token_source) |source| {
            source.deinit();
            self.alloc.destroy(source);
        }
    }

    pub fn deinit(ptr: *anyopaque) void {
        const self: *VertexTranscriberState = @ptrCast(@alignCast(ptr));
        self.deinitState();
        self.alloc.destroy(self);
    }

    fn setBearer(self: *VertexTranscriberState, token: []const u8) !void {
        if (self.auth_header) |header| self.alloc.free(header[1]);
        self.auth_header = .{
            "Authorization",
            try std.fmt.allocPrint(self.alloc, "Bearer {s}", .{token}),
        };
    }

    fn appendAuthHeaders(
        self: *VertexTranscriberState,
        alloc: Allocator,
        headers: *std.ArrayList([2][]const u8),
        minted_auth: *?[]u8,
        control: google_auth.RequestControl,
    ) !void {
        if (self.auth_header) |header| {
            try headers.append(alloc, header);
            return;
        }
        const token_source = if (self.options.credential_manager) |manager|
            manager.tokenSourceWithControl(self.credentials_path, vertex_auth_scope, control) catch |err| return if (err == error.MissingGoogleCredentials) error.MissingVertexCredentials else err
        else
            self.token_source;
        if (token_source) |source| {
            minted_auth.* = try source.authorizationValueAllocWithControl(alloc, control);
            try headers.append(alloc, .{ "Authorization", minted_auth.*.? });
        }
    }

    fn transcribe(ptr: *anyopaque, alloc: Allocator, req: Request) anyerror!Response {
        if (req.diarization) |d| if (d.model != null or d.model_identity != null) return error.UnsupportedTranscriptionOptions;
        const self: *VertexTranscriberState = @ptrCast(@alignCast(ptr));
        const control = google_auth.RequestControl.fromTimeout(self.options.timeout_ms, self.options.cancellation);
        var content = try resolveAudioContentWithContext(alloc, self.http.io, req.url, self.max_download_bytes, self.options, control);
        defer content.deinit(alloc);
        const audio_bytes = content.bytes();

        const language = req.language orelse self.language_code;
        const DiarizationConfig = struct {
            minSpeakerCount: u32 = 1,
            maxSpeakerCount: u32 = 8,
        };
        const RecognitionFeatures = struct {
            enableWordTimeOffsets: bool,
            enableAutomaticPunctuation: ?bool = null,
            diarizationConfig: ?DiarizationConfig = null,
        };
        const RecognitionConfig = struct {
            autoDecodingConfig: struct {} = .{},
            model: []const u8,
            languageCodes: []const []const u8,
            features: RecognitionFeatures,
        };

        const languages = [_][]const u8{language};
        // Word offsets are what segment timing is rebuilt from, so they are
        // requested whenever timestamps are wanted; speaker labels ride on
        // the same words when diarization is on.
        // Request first, then what the provider was registered with, then
        // the default.
        const want_timestamps = req.timestamps orelse self.timestamps orelse true;
        const want_diarization = req.diarization != null or (self.diarization orelse false);
        const max_speakers: u32 = if (req.diarization) |d| if (d.max_speakers) |n| @intCast(n) else self.max_speakers orelse 8 else self.max_speakers orelse 8;
        const recognition_config: RecognitionConfig = .{
            .model = self.model,
            .languageCodes = &languages,
            .features = .{
                .enableWordTimeOffsets = want_timestamps or want_diarization,
                .enableAutomaticPunctuation = self.enable_automatic_punctuation,
                .diarizationConfig = if (want_diarization) DiarizationConfig{ .maxSpeakerCount = max_speakers } else null,
            },
        };
        var headers = std.ArrayList([2][]const u8).empty;
        defer headers.deinit(alloc);
        var minted_auth: ?[]u8 = null;
        defer if (minted_auth) |value| alloc.free(value);
        try self.appendAuthHeaders(alloc, &headers, &minted_auth, control);

        const body = try audioJsonBodyAlloc(alloc, .{ .config = recognition_config, .content = "" }, .{ .config = recognition_config, .content = Base64Audio{ .bytes = audio_bytes } }, audio_bytes);
        defer alloc.free(body);

        const url = try std.fmt.allocPrint(
            alloc,
            "{s}/projects/{s}/locations/{s}/recognizers/_:recognize",
            .{ self.base_url, self.project_id, self.location },
        );
        defer alloc.free(url);

        var resp = try self.http.post(url, .{
            .json = body,
            .headers = headers.items,
            .max_response_size = self.max_response_bytes,
            .timeout_ms = try control.remainingTimeoutMs(),
            .cancellation = self.options.cancellation,
            .max_retries = 0,
            .follow_redirects = false,
            .cookies_enabled = false,
        });
        defer resp.deinit();
        if (!resp.ok()) return error.TranscribeRequestFailed;

        const payload = resp.body orelse return error.EmptyResponse;
        return try parseVertexRecognizeResponseAlloc(alloc, payload);
    }
};

/// A word as Speech-to-Text v2 reports it: offsets are protobuf durations
/// (`"1.500s"`), and `speakerLabel` is present only with diarization.
const VertexWord = struct {
    startOffset: ?[]const u8 = null,
    endOffset: ?[]const u8 = null,
    word: ?[]const u8 = null,
    speakerLabel: ?[]const u8 = null,
};

/// Speech-to-Text v2 `recognize` answers with one result per utterance. The
/// transcript is the results joined in order; when word offsets are present
/// each result becomes a timed segment, split further wherever the speaker
/// label changes, so diarized audio yields one segment per speaker turn.
fn parseVertexRecognizeResponseAlloc(alloc: Allocator, payload: []const u8) !Response {
    const ResponseBody = struct {
        results: []const struct {
            alternatives: []const struct {
                transcript: ?[]const u8 = null,
                words: []const VertexWord = &.{},
            } = &.{},
            languageCode: ?[]const u8 = null,
            resultEndOffset: ?[]const u8 = null,
        } = &.{},
    };
    var parsed = try std.json.parseFromSlice(ResponseBody, alloc, payload, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    const results = parsed.value.results;
    if (results.len == 0 or results[0].alternatives.len == 0) return error.EmptyResponse;

    var text = std.ArrayListUnmanaged(u8).empty;
    defer text.deinit(alloc);
    var segments = std.ArrayListUnmanaged(Segment).empty;
    errdefer {
        for (segments.items) |*segment| deinitSegment(alloc, segment);
        segments.deinit(alloc);
    }
    var last_end_ms: i64 = 0;
    var speakers_seen = std.StringArrayHashMapUnmanaged(void).empty;
    defer speakers_seen.deinit(alloc);

    for (results) |result| {
        if (result.alternatives.len == 0) continue;
        const alternative = result.alternatives[0];
        const transcript = std.mem.trim(u8, alternative.transcript orelse "", " ");
        if (transcript.len > 0) {
            if (text.items.len > 0) try text.append(alloc, ' ');
            try text.appendSlice(alloc, transcript);
        }
        if (alternative.words.len == 0) {
            if (transcript.len == 0) continue;
            const end_ms = if (result.resultEndOffset) |offset| try vertexDurationToMs(offset) else last_end_ms;
            const segment_text = try alloc.dupe(u8, transcript);
            errdefer alloc.free(segment_text);
            try segments.append(alloc, .{
                .text = segment_text,
                .start_ms = last_end_ms,
                .end_ms = @max(end_ms, last_end_ms),
            });
            last_end_ms = @max(end_ms, last_end_ms);
            continue;
        }
        // One segment per run of words with the same speaker label. Each
        // run's text is sliced out of the provider's own transcript rather
        // than rebuilt from its words: rebuilding would join with spaces,
        // which is wrong for a language that does not write them (a Chinese
        // transcript would come back with spaces inserted) and loses the
        // transcript's punctuation. The text has to be a verbatim substring
        // of the transcript, because that is how the enrichment locates a
        // phrase to give it timing and a speaker.
        var transcript_cursor: usize = 0;
        var run_start: usize = 0;
        while (run_start < alternative.words.len) {
            const speaker = alternative.words[run_start].speakerLabel;
            var run_end = run_start + 1;
            while (run_end < alternative.words.len and sameSpeaker(alternative.words[run_end].speakerLabel, speaker)) : (run_end += 1) {}
            const run = alternative.words[run_start..run_end];

            var phrase = std.ArrayListUnmanaged(u8).empty;
            defer phrase.deinit(alloc);
            var words = try alloc.alloc(WordTimestamp, run.len);
            var filled: usize = 0;
            errdefer {
                for (words[0..filled]) |*word| deinitWordTimestamp(alloc, word);
                alloc.free(words);
            }
            var slice_start: ?usize = null;
            var slice_end: usize = transcript_cursor;
            var scan = transcript_cursor;
            for (run) |word| {
                const spelled = std.mem.trim(u8, word.word orelse "", " ");
                if (phrase.items.len > 0 and spelled.len > 0) try phrase.append(alloc, ' ');
                try phrase.appendSlice(alloc, spelled);
                if (spelled.len > 0) {
                    if (std.mem.indexOfPos(u8, transcript, scan, spelled)) |found| {
                        if (slice_start == null) slice_start = found;
                        scan = found + spelled.len;
                        slice_end = scan;
                    }
                }
                const start_ms = if (word.startOffset) |offset| try vertexDurationToMs(offset) else last_end_ms;
                const end_ms = if (word.endOffset) |offset| try vertexDurationToMs(offset) else start_ms;
                words[filled] = .{
                    .word = try alloc.dupe(u8, spelled),
                    .start_ms = start_ms,
                    .end_ms = @max(end_ms, start_ms),
                };
                filled += 1;
                last_end_ms = @max(last_end_ms, end_ms);
            }
            const start_ms = words[0].start_ms orelse last_end_ms;
            const end_ms = words[filled - 1].end_ms orelse start_ms;
            // Fall back to the joined words only when the run cannot be
            // found in the transcript at all, which means the provider's
            // words and transcript disagree.
            const segment_text = if (slice_start) |begin| blk: {
                transcript_cursor = slice_end;
                break :blk try alloc.dupe(u8, transcript[begin..slice_end]);
            } else try phrase.toOwnedSlice(alloc);
            errdefer alloc.free(segment_text);
            const speaker_id = try dupOpt(alloc, speaker);
            errdefer freeOpt(alloc, speaker_id);
            if (speaker) |label| _ = try speakers_seen.getOrPut(alloc, label);
            try segments.append(alloc, .{
                .text = segment_text,
                .start_ms = start_ms,
                .end_ms = end_ms,
                .speaker = speaker_id,
                .words = words,
            });
            run_start = run_end;
        }
    }

    var response = Response{
        .text = try alloc.dupe(u8, text.items),
        .language = null,
        // Recognition endpoints describe evidence positions, not the source
        // recording's duration (which may include leading/trailing silence).
        .duration_ms = null,
    };
    errdefer deinitResponse(alloc, &response);
    response.language = try dupOpt(alloc, results[0].languageCode);
    if (segments.items.len > 0) response.segments = try segments.toOwnedSlice(alloc);
    if (speakers_seen.count() > 0) {
        const speakers = try alloc.alloc(Speaker, speakers_seen.count());
        var filled: usize = 0;
        errdefer {
            for (speakers[0..filled]) |*speaker| deinitSpeaker(alloc, speaker);
            alloc.free(speakers);
        }
        for (speakers_seen.keys()) |label| {
            const id = try alloc.dupe(u8, label);
            errdefer alloc.free(id);
            speakers[filled] = .{ .id = id, .label = try alloc.dupe(u8, label) };
            filled += 1;
        }
        response.speakers = speakers;
    }
    return response;
}

fn sameSpeaker(a: ?[]const u8, b: ?[]const u8) bool {
    if (a == null and b == null) return true;
    if (a == null or b == null) return false;
    return std.mem.eql(u8, a.?, b.?);
}

/// Protobuf duration offsets use integer seconds and at most nine fractional
/// digits. Parse without floating-point loss, then round once to milliseconds.
fn vertexDurationToMs(text: []const u8) !i64 {
    if (text.len < 2 or text[text.len - 1] != 's') return error.InvalidInferenceResponse;
    var parts = std.mem.splitScalar(u8, text[0 .. text.len - 1], '.');
    const whole = parts.next().?;
    if (whole.len == 0) return error.InvalidInferenceResponse;
    for (whole) |ch| if (!std.ascii.isDigit(ch)) return error.InvalidInferenceResponse;
    const seconds = std.fmt.parseInt(u64, whole, 10) catch return error.InvalidInferenceResponse;
    if (seconds > 315576000000) return error.InvalidInferenceResponse;
    var nanos: u32 = 0;
    if (parts.next()) |fraction| {
        if (fraction.len == 0 or fraction.len > 9 or parts.next() != null) return error.InvalidInferenceResponse;
        for (fraction) |ch| if (!std.ascii.isDigit(ch)) return error.InvalidInferenceResponse;
        nanos = std.fmt.parseInt(u32, fraction, 10) catch return error.InvalidInferenceResponse;
        for (fraction.len..9) |_| nanos *= 10;
    }
    return @intCast(seconds * 1000 + (nanos + 500000) / 1000000);
}

test "vertex recognize response yields speaker turns with word timing" {
    const alloc = std.testing.allocator;
    var response = try parseVertexRecognizeResponseAlloc(alloc,
        \\{"results":[{"alternatives":[{"transcript":"hello there how are you",
        \\"words":[{"startOffset":"0s","endOffset":"0.400s","word":"hello","speakerLabel":"1"},
        \\{"startOffset":"0.400s","endOffset":"0.900s","word":"there","speakerLabel":"1"},
        \\{"startOffset":"1.200s","endOffset":"1.500s","word":"how","speakerLabel":"2"},
        \\{"startOffset":"1.500s","endOffset":"1.700s","word":"are","speakerLabel":"2"},
        \\{"startOffset":"1.700s","endOffset":"2s","word":"you","speakerLabel":"2"}]}],
        \\"languageCode":"en-US","resultEndOffset":"2s"},
        \\{"alternatives":[{"transcript":"fine thanks"}],"resultEndOffset":"3.250s"}]}
    );
    defer deinitResponse(alloc, &response);
    try std.testing.expectEqualStrings("hello there how are you fine thanks", response.text.?);
    try std.testing.expectEqualStrings("en-US", response.language.?);
    try std.testing.expectEqual(@as(?i64, null), response.duration_ms);
    const segments = response.segments.?;
    try std.testing.expectEqual(@as(usize, 3), segments.len);
    try std.testing.expectEqualStrings("hello there", segments[0].text.?);
    try std.testing.expectEqual(@as(?i64, 0), segments[0].start_ms);
    try std.testing.expectEqual(@as(?i64, 900), segments[0].end_ms);
    try std.testing.expectEqualStrings("1", segments[0].speaker.?);
    try std.testing.expectEqual(@as(usize, 2), segments[0].words.?.len);
    try std.testing.expectEqualStrings("how are you", segments[1].text.?);
    try std.testing.expectEqual(@as(?i64, 1200), segments[1].start_ms);
    try std.testing.expectEqual(@as(?i64, 2000), segments[1].end_ms);
    try std.testing.expectEqualStrings("2", segments[1].speaker.?);
    // A result without word offsets still becomes a segment spanning from the
    // previous end to its own end offset.
    try std.testing.expectEqualStrings("fine thanks", segments[2].text.?);
    try std.testing.expectEqual(@as(?i64, 2000), segments[2].start_ms);
    try std.testing.expectEqual(@as(?i64, 3250), segments[2].end_ms);
    try std.testing.expectEqual(@as(?[]const u8, null), segments[2].speaker);
    try std.testing.expectEqual(@as(usize, 2), response.speakers.?.len);
    try std.testing.expectEqualStrings("2", response.speakers.?[1].id.?);
}

test "vertex segments are sliced from the transcript, not rebuilt from words" {
    const alloc = std.testing.allocator;
    // Chinese is written without spaces between words. Rebuilding a phrase
    // by joining the provider's words would insert them, and the enrichment
    // locates a phrase by searching the transcript for it verbatim, so the
    // whole transcript would lose its timing and speaker attribution.
    var response = try parseVertexRecognizeResponseAlloc(alloc,
        \\{"results":[{"alternatives":[{"transcript":"你好世界再见",
        \\"words":[{"startOffset":"0s","endOffset":"0.400s","word":"你好","speakerLabel":"1"},
        \\{"startOffset":"0.400s","endOffset":"0.900s","word":"世界","speakerLabel":"1"},
        \\{"startOffset":"1s","endOffset":"1.400s","word":"再见","speakerLabel":"2"}]}],
        \\"languageCode":"cmn-Hans-CN","resultEndOffset":"1.400s"}]}
    );
    defer deinitResponse(alloc, &response);

    const text = response.text.?;
    try std.testing.expectEqualStrings("你好世界再见", text);
    const segments = response.segments.?;
    try std.testing.expectEqual(@as(usize, 2), segments.len);
    try std.testing.expectEqualStrings("你好世界", segments[0].text.?);
    try std.testing.expectEqualStrings("再见", segments[1].text.?);
    // Which is what makes both phrases findable in the transcript, the
    // property the enrichment's span lookup depends on.
    var cursor: usize = 0;
    for (segments) |segment| {
        const found = std.mem.indexOfPos(u8, text, cursor, segment.text.?) orelse
            return error.PhraseNotFoundInTranscript;
        cursor = found + segment.text.?.len;
    }
    // The words themselves keep their own timing and speaker runs.
    try std.testing.expectEqual(@as(?i64, 0), segments[0].start_ms);
    try std.testing.expectEqual(@as(?i64, 900), segments[0].end_ms);
    try std.testing.expectEqualStrings("1", segments[0].speaker.?);
    try std.testing.expectEqualStrings("2", segments[1].speaker.?);
}

test "vertex segments keep the transcript's punctuation" {
    const alloc = std.testing.allocator;
    // Vertex reports words without punctuation but punctuates the
    // transcript, so a rebuilt phrase would not appear in it verbatim.
    var response = try parseVertexRecognizeResponseAlloc(alloc,
        \\{"results":[{"alternatives":[{"transcript":"Hello, there! How are you?",
        \\"words":[{"startOffset":"0s","endOffset":"0.400s","word":"Hello","speakerLabel":"1"},
        \\{"startOffset":"0.400s","endOffset":"0.900s","word":"there","speakerLabel":"1"},
        \\{"startOffset":"1s","endOffset":"1.200s","word":"How","speakerLabel":"2"},
        \\{"startOffset":"1.200s","endOffset":"1.400s","word":"are","speakerLabel":"2"},
        \\{"startOffset":"1.400s","endOffset":"1.600s","word":"you","speakerLabel":"2"}]}],
        \\"languageCode":"en-US","resultEndOffset":"1.600s"}]}
    );
    defer deinitResponse(alloc, &response);
    const segments = response.segments.?;
    try std.testing.expectEqual(@as(usize, 2), segments.len);
    try std.testing.expectEqualStrings("Hello, there", segments[0].text.?);
    try std.testing.expectEqualStrings("How are you", segments[1].text.?);
    const text = response.text.?;
    try std.testing.expect(std.mem.indexOf(u8, text, segments[0].text.?) != null);
    try std.testing.expect(std.mem.indexOf(u8, text, segments[1].text.?) != null);
}

test "vertex applies request, then provider config, then default" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    // A provider registered with diarization on must send it even when the
    // request says nothing; a request's own settings (e.g. max_speakers) win.
    const Case = struct {
        config_diarization: ?Diarization,
        config_timestamps: ?bool,
        request_diarization: ?Diarization,
        request_timestamps: ?bool,
        expect_diarization: bool,
        expect_word_offsets: bool,
    };
    const cases = [_]Case{
        .{ .config_diarization = .{}, .config_timestamps = null, .request_diarization = null, .request_timestamps = null, .expect_diarization = true, .expect_word_offsets = true },
        .{ .config_diarization = null, .config_timestamps = null, .request_diarization = null, .request_timestamps = null, .expect_diarization = false, .expect_word_offsets = true },
        .{ .config_diarization = null, .config_timestamps = false, .request_diarization = null, .request_timestamps = null, .expect_diarization = false, .expect_word_offsets = false },
        .{ .config_diarization = null, .config_timestamps = null, .request_diarization = .{ .max_speakers = 3 }, .request_timestamps = null, .expect_diarization = true, .expect_word_offsets = true },
        .{ .config_diarization = null, .config_timestamps = false, .request_diarization = null, .request_timestamps = true, .expect_diarization = false, .expect_word_offsets = true },
    };

    for (cases) |case| {
        var server = try httpx.TestServer.start(alloc, io, &.{.{
            .method = .POST,
            .path = "/projects/p/locations/global/recognizers/_:recognize",
            .assert_request = captureVertexRequestBody,
            .respond = .{ .body = "{\"results\":[{\"alternatives\":[{\"transcript\":\"hi\"}],\"languageCode\":\"en-US\"}]}" },
        }});
        defer server.deinit();
        const endpoint = try std.fmt.allocPrint(alloc, "{s}", .{server.baseUrl()});
        defer alloc.free(endpoint);
        var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
        defer client.deinit();

        var response: ?Response = null;
        defer if (response) |*value| deinitResponse(alloc, value);
        var run_err: ?anyerror = null;
        var group = std.Io.Group.init;
        const Fiber = struct {
            fn run(a: Allocator, http: *httpx.Client, url: []const u8, c: Case, out: *?Response, err_out: *?anyerror) std.Io.Cancelable!void {
                out.* = transcribeWithConfig(a, http, .{
                    .provider = .vertex,
                    .base_url = url,
                    .project_id = "p",
                    .api_key = "token",
                    .timestamps = c.config_timestamps,
                    .diarization = c.config_diarization,
                }, .{
                    .url = "data:audio/wav;base64,ZmFrZQ==",
                    .timestamps = c.request_timestamps,
                    .diarization = c.request_diarization,
                }, .{}) catch |err| {
                    err_out.* = err;
                    return;
                };
            }
        };
        vertex_request_body_len = 0;
        group.concurrent(io, Fiber.run, .{ alloc, &client, endpoint, case, &response, &run_err }) catch return;
        try server.handleOne();
        group.await(io) catch {};
        if (run_err) |err| return err;

        const sent = vertex_request_body[0..vertex_request_body_len];
        const sent_diarization = std.mem.indexOf(u8, sent, "\"diarizationConfig\"") != null;
        try std.testing.expectEqual(case.expect_diarization, sent_diarization);
        const sent_word_offsets = std.mem.indexOf(u8, sent, "\"enableWordTimeOffsets\":true") != null;
        try std.testing.expectEqual(case.expect_word_offsets, sent_word_offsets);
    }
}

/// The body of the last request the Vertex fixture server received.
var vertex_request_body: [8192]u8 = undefined;
var vertex_request_body_len: usize = 0;

fn captureVertexRequestBody(req: httpx.testing_mod.RequestInfo) !void {
    vertex_request_body_len = @min(req.body.len, vertex_request_body.len);
    @memcpy(vertex_request_body[0..vertex_request_body_len], req.body[0..vertex_request_body_len]);
}

test "a zero download ceiling is treated as unset" {
    // A generated client that serializes every field sends
    // max_download_bytes: 0, which as a literal ceiling rejects every
    // recording. Zero is below the schema's minimum, so it means "unset".
    const zero = remoteFetchSecurity(0);
    try std.testing.expectEqual(default_max_download_bytes, zero.max_download_size_bytes);
    const unset = remoteFetchSecurity(null);
    try std.testing.expectEqual(default_max_download_bytes, unset.max_download_size_bytes);
    const configured = remoteFetchSecurity(4096);
    try std.testing.expectEqual(@as(usize, 4096), configured.max_download_size_bytes);
}

test "vertex durations parse protobuf seconds" {
    try std.testing.expectEqual(@as(i64, 1500), try vertexDurationToMs("1.500s"));
    try std.testing.expectEqual(@as(i64, 12000), try vertexDurationToMs("12s"));
    try std.testing.expectError(error.InvalidInferenceResponse, vertexDurationToMs("12"));
    try std.testing.expectError(error.InvalidInferenceResponse, vertexDurationToMs("s"));
}

fn initVertexTokenSource(alloc: Allocator, credentials_path: ?[]const u8) !*google_auth.CachedTokenSource {
    var cfg = if (credentials_path) |path| blk: {
        break :blk google_auth.configFromFileAlloc(alloc, path, vertex_auth_scope) catch return error.MissingVertexCredentials;
    } else google_auth.configFromEnvAlloc(alloc, vertex_auth_scope) catch return error.MissingVertexCredentials;
    errdefer cfg.deinit(alloc);

    const source = try alloc.create(google_auth.CachedTokenSource);
    errdefer alloc.destroy(source);
    source.* = try google_auth.CachedTokenSource.init(alloc, cfg);
    return source;
}

fn vertexProjectIdFromConfigAlloc(alloc: Allocator, credentials_path: ?[]const u8) !?[]u8 {
    if (credentials_path) |path| {
        return google_auth.projectIdFromFileAlloc(alloc, path) catch null;
    }
    return try google_auth.projectIdFromDefaultCredentialsAlloc(alloc);
}

const MultipartBody = struct {
    content_type: []u8,
    prefix: []u8,
    suffix: []u8,
};

/// OpenAI's transcription models do not share one response format.
/// `whisper-1` returns `verbose_json`, which carries the segment timing this
/// library maps to `Response.segments`; the GPT-4o transcription models
/// reject that format and accept `json`, which carries the transcript alone.
/// Asking the wrong one of them fails the request outright, so the format
/// follows the configured model and timing is best-effort.
fn openAiResponseFormat(model: []const u8) []const u8 {
    const trimmed = std.mem.trim(u8, model, " \t\r\n");
    if (std.mem.startsWith(u8, trimmed, "gpt-4o")) return "json";
    return "verbose_json";
}

// Randomized metadata plus an exact payload check gives a collision-free
// delimiter without hashing/copying the full recording. The nonce also makes
// progress under deterministic or entropy-free test I/O authorities.
fn selectMultipartBoundary(boundary_buf: *[69]u8, seed: [32]u8, audio_bytes: []const u8, model: []const u8, language: ?[]const u8) ![]const u8 {
    var nonce: u64 = 0;
    return while (true) : (nonce += 1) {
        var candidate_hash = std.crypto.hash.sha2.Sha256.init(.{});
        candidate_hash.update(&seed);
        candidate_hash.update(std.mem.asBytes(&nonce));
        var candidate: [32]u8 = undefined;
        candidate_hash.final(&candidate);
        const value = try std.fmt.bufPrint(boundary_buf, "afly-{s}", .{std.fmt.bytesToHex(candidate, .lower)});
        if (std.mem.indexOf(u8, audio_bytes, value) == null and
            std.mem.indexOf(u8, model, value) == null and
            std.mem.indexOf(u8, language orelse "", value) == null)
            break value;
    };
}

fn openAiAudioContentType(bytes: []const u8, hint: ?[]const u8) []const u8 {
    if (hint) |value| {
        if (scraping.data_uri.parseMediaType(value)) |mime| {
            if (std.ascii.startsWithIgnoreCase(mime.essence, "audio/") or audio_codec.detectFormatFromMime(mime.essence) != null)
                return mime.value;
        } else |_| {}
    }
    return audio_codec.mimeForBytes(bytes) catch "application/octet-stream";
}

fn buildOpenAiMultipartAlloc(
    alloc: Allocator,
    io: std.Io,
    model: []const u8,
    language: ?[]const u8,
    audio_bytes: []const u8,
    audio_content_type: []const u8,
) !MultipartBody {
    var seed: [32]u8 = undefined;
    io.random(&seed);
    var boundary_buf: [69]u8 = undefined;
    const boundary = try selectMultipartBoundary(&boundary_buf, seed, audio_bytes, model, language);
    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(alloc);

    try appendMultipartField(&buf, alloc, boundary, "model", model);
    if (language) |lang| try appendMultipartField(&buf, alloc, boundary, "language", lang);
    try appendMultipartField(&buf, alloc, boundary, "response_format", openAiResponseFormat(model));
    const filename = if (audio_codec.detectFormatFromMime(audio_content_type)) |format| switch (format) {
        .wav => "audio.wav",
        .mp3 => "audio.mp3",
        .aac => "audio.aac",
        .mp4 => "audio.mp4",
        .ogg, .opus => "audio.ogg",
        .flac => "audio.flac",
        .aiff => "audio.aiff",
        .caf => "audio.caf",
        .au => "audio.au",
        .webm => "audio.webm",
    } else "audio";
    try buf.print(alloc, "--{s}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{s}\"\r\nContent-Type: {s}\r\n\r\n", .{ boundary, filename, audio_content_type });

    const content_type = try std.fmt.allocPrint(alloc, "multipart/form-data; boundary={s}", .{boundary});
    errdefer alloc.free(content_type);
    const suffix = try std.fmt.allocPrint(alloc, "\r\n--{s}--\r\n", .{boundary});
    errdefer alloc.free(suffix);
    return .{ .content_type = content_type, .prefix = try buf.toOwnedSlice(alloc), .suffix = suffix };
}

fn appendMultipartField(
    buf: *std.ArrayList(u8),
    alloc: Allocator,
    boundary: []const u8,
    name: []const u8,
    value: []const u8,
) !void {
    try buf.print(
        alloc,
        "--{s}\r\nContent-Disposition: form-data; name=\"{s}\"\r\n\r\n{s}\r\n",
        .{ boundary, name, value },
    );
}

/// Trusted document sources remain owned by their caller until recognition
/// returns. Downloads and decoded data URIs retain their explicit cleanup owner.
const ResolvedAudioContent = union(enum) {
    borrowed: []const u8,
    owned: scraping.DownloadedContent,

    fn bytes(self: @This()) []const u8 {
        return switch (self) {
            .borrowed => |data| data,
            .owned => |content| content.data,
        };
    }
    fn contentType(self: @This(), options: RemoteOptions) ?[]const u8 {
        return switch (self) {
            .borrowed => options.resolved_audio_content_type,
            .owned => |content| content.content_type,
        };
    }

    fn deinit(self: *@This(), a: Allocator) void {
        switch (self.*) {
            .borrowed => {},
            .owned => |*content| content.deinit(a),
        }
        self.* = undefined;
    }
};

fn resolveAudioContentWithContext(a: Allocator, io: std.Io, url: []const u8, max_bytes: ?usize, options: RemoteOptions, control: google_auth.RequestControl) !ResolvedAudioContent {
    try control.check();
    if (options.resolved_audio) |bytes| {
        if (bytes.len > effectiveMaxDownloadBytes(max_bytes)) return error.ResponseTooLarge;
        try options.checkEncodedAttachment(bytes.len);
        return .{ .borrowed = bytes };
    }
    const security = remoteFetchSecurity(max_bytes);
    var content = if (scraping.data_uri.hasScheme(url))
        try resolveAudioContentAlloc(a, url, max_bytes)
    else
        try scraping.downloadContentAllocWithContext(a, .{ .io = io, .timeout_ms = try control.remainingTimeoutMs(), .cancellation = if (options.cancellation) |token| scraping.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn) else null }, url, &security, null);
    errdefer content.deinit(a);
    try options.checkEncodedAttachment(content.data.len);
    return .{ .owned = content };
}

fn resolveAudioInputAlloc(alloc: Allocator, url: []const u8, max_download_bytes: ?usize) ![]u8 {
    var content = try resolveAudioContentAlloc(alloc, url, max_download_bytes);
    alloc.free(content.content_type);
    const data = content.data;
    content = undefined;
    return data;
}

fn resolveAudioContentAlloc(alloc: Allocator, url: []const u8, max_download_bytes: ?usize) !scraping.DownloadedContent {
    const security = remoteFetchSecurity(max_download_bytes);
    if (scraping.data_uri.hasScheme(url)) {
        const parsed = try scraping.data_uri.parseRequired(url);
        if (!parsed.has_explicit_media_type or
            !(std.ascii.startsWithIgnoreCase(parsed.media_type_essence, "audio/") or
                std.ascii.startsWithIgnoreCase(parsed.media_type_essence, "video/") or
                std.ascii.eqlIgnoreCase(parsed.media_type_essence, "application/octet-stream")))
            return error.InvalidDataUri;
        return try scraping.downloadContentAlloc(alloc, url, &security, null);
    }

    const fetched = try scraping.downloadContentOutcomeAlloc(alloc, url, &security, null);
    switch (fetched) {
        .http_error => |err_resp| {
            _ = err_resp;
            return error.RemoteAudioFetchFailed;
        },
        .ok => |response| return response,
    }
}

fn dupOpt(alloc: Allocator, value: ?[]const u8) !?[]const u8 {
    return if (value) |v| try alloc.dupe(u8, v) else null;
}

fn freeOpt(alloc: Allocator, value: ?[]const u8) void {
    if (value) |v| alloc.free(v);
}

test "transcribing registry preserves named providers and default" {
    const alloc = std.testing.allocator;
    const raw =
        \\{
        \\  "whisper-local": { "provider": "antfly", "api_url": "http://127.0.0.1:8080", "model": "openai/whisper-base" },
        \\  "whisper-remote": { "provider": "openai", "model": "whisper-1" }
        \\}
    ;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{ .allocate = .alloc_always });
    defer parsed.deinit();

    var registry = try Registry.parseFromValue(alloc, parsed.value);
    defer registry.deinit();

    try std.testing.expectEqualStrings("whisper-local", registry.defaultProviderName().?);
    const default_cfg = try registry.getConfig(null);
    try std.testing.expectEqual(Provider.antfly, default_cfg.provider);
    try std.testing.expectEqualStrings("openai/whisper-base", default_cfg.model.?);

    const explicit_cfg = try registry.getConfig("whisper-remote");
    try std.testing.expectEqual(Provider.openai, explicit_cfg.provider);
    try std.testing.expectEqualStrings("whisper-1", explicit_cfg.model.?);
}

test "transcribing config clone preserves the route response ceiling" {
    const alloc = std.testing.allocator;
    var cloned = try cloneConfig(alloc, .{
        .provider = .antfly,
        .max_response_bytes = 1234,
    });
    defer deinitConfig(alloc, &cloned);
    try std.testing.expectEqual(@as(?usize, 1234), cloned.max_response_bytes);
}

test "transcribing registry duplicate provider error does not double free config" {
    const alloc = std.testing.allocator;
    var registry = Registry.init(alloc);
    defer registry.deinit();

    try registry.registerConfig("speech", .{ .provider = .antfly, .model = "transcriber-model" });
    try std.testing.expectError(error.DuplicateTranscribingProviderName, registry.registerConfig("speech", .{
        .provider = .vertex,
        .model = "latest_long",
        .project_id = "proj",
        .credentials_path = "/tmp/does-not-matter.json",
    }));
}

test "transcribing runtime rejects an Antfly provider without a routing model" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var client = httpx.Client.initWithConfig(alloc, io_impl.io(), .{ .keep_alive = false });
    defer client.deinit();
    var registry = Registry.init(alloc);
    defer registry.deinit();
    try registry.registerConfig("speech", .{ .provider = .antfly });
    var runtime = Runtime.init(alloc);
    defer runtime.deinit();

    try std.testing.expectError(
        error.InvalidTranscribingConfig,
        runtime.loadFromRegistry(&client, &registry),
    );
}

test "transcribing runtime loads antfly provider and transcribes data uri input" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    const Check = struct {
        fn request(req: httpx.testing_mod.RequestInfo) !void {
            try expectAntflyTranscriberBearer(req);
            const parsed_request = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, req.body, .{});
            defer parsed_request.deinit();
            const options = parsed_request.value.object.get("audio_options").?.object;
            try std.testing.expectEqualStrings("fr", options.get("language").?.string);
            try std.testing.expect(options.get("timestamps").?.bool);
            try std.testing.expect(options.get("diarization").? == .object);
        }
    };
    var server = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .POST, .path = "/read", .assert_request = Check.request, .respond = .{
            .body = "{\"object\":\"list\",\"data\":[{\"object\":\"read\",\"index\":0,\"text\":\"hello from antfly\",\"status\":\"complete\",\"audio\":{\"duration_ms\":0,\"language\":\"en\"}}],\"model\":\"openai/whisper-base\",\"usage\":{\"prompt_tokens\":0,\"completion_tokens\":3,\"total_tokens\":3}}",
        } },
    });
    defer server.deinit();

    const api_url = try std.fmt.allocPrint(alloc, "{s}", .{server.baseUrl()});
    defer alloc.free(api_url);
    const raw =
        \\{
        \\  "whisper-local": { "provider": "antfly", "api_url": "
    ;
    const suffix =
        \\", "model": "openai/whisper-base", "api_key": "antfly-secret", "language_code": "fr", "timestamps": true, "diarization": {} }
        \\}
    ;
    const cfg_json = try std.fmt.allocPrint(alloc, "{s}{s}{s}", .{ raw, api_url, suffix });
    defer alloc.free(cfg_json);

    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, cfg_json, .{ .allocate = .alloc_always });
    defer parsed.deinit();

    var registry = try Registry.parseFromValue(alloc, parsed.value);
    defer registry.deinit();

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();

    var runtime = Runtime.init(alloc);
    defer runtime.deinit();
    try runtime.loadFromRegistry(&client, &registry);

    var response: ?Response = null;
    defer if (response) |*value| deinitResponse(alloc, value);
    var run_err: ?anyerror = null;
    var group = std.Io.Group.init;

    const Fiber = struct {
        fn run(a: Allocator, transcribing_runtime: *Runtime, out: *?Response, err_out: *?anyerror) std.Io.Cancelable!void {
            const transcriber = transcribing_runtime.get(null) catch |err| {
                err_out.* = err;
                return;
            };
            out.* = transcriber.transcribe(a, .{
                .url = "data:audio/wav;base64,ZmFrZQ==",
            }) catch |err| {
                err_out.* = err;
                return;
            };
        }
    };

    group.concurrent(io, Fiber.run, .{ alloc, &runtime, &response, &run_err }) catch return;
    try server.handleOne();
    group.await(io) catch {};
    if (run_err) |err| return err;

    try std.testing.expectEqualStrings("hello from antfly", response.?.text.?);
    try std.testing.expectEqualStrings("en", response.?.language.?);
}

test "Antfly transcriber sends negotiated framed audio attachments and infers missing MIME" {
    const allocator = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var server = try httpx.TestServer.start(allocator, io, &.{.{
        .method = .POST,
        .path = "/read",
        .assert_request = expectAntflyTranscriberFramed,
        .respond = .{
            .body = "{\"object\":\"list\",\"data\":[{\"object\":\"read\",\"index\":0,\"text\":\"framed\",\"status\":\"complete\",\"audio\":{\"duration_ms\":0}}],\"model\":\"whisper\",\"usage\":{\"prompt_tokens\":0,\"completion_tokens\":1,\"total_tokens\":1}}",
        },
    }});
    defer server.deinit();
    const endpoint = try std.fmt.allocPrint(allocator, "{s}", .{server.baseUrl()});
    defer allocator.free(endpoint);
    var client = httpx.Client.initWithConfig(allocator, io, .{ .keep_alive = false });
    defer client.deinit();
    var response: ?Response = null;
    defer if (response) |*value| deinitResponse(allocator, value);
    var run_err: ?anyerror = null;
    var group = std.Io.Group.init;
    const Fiber = struct {
        fn run(a: Allocator, http: *httpx.Client, url: []const u8, out: *?Response, err_out: *?anyerror) std.Io.Cancelable!void {
            out.* = transcribeWithConfig(a, http, .{
                .provider = .antfly,
                .model = "whisper",
                .url = url,
                .framed_attachments = true,
            }, .{ .url = "gs://private/must-not-fetch.wav" }, .{ .resolved_audio = framed_audio_fixture }) catch |err| {
                err_out.* = err;
                return;
            };
        }
    };
    group.concurrent(io, Fiber.run, .{ allocator, &client, endpoint, &response, &run_err }) catch return;
    try server.handleOne();
    group.await(io) catch {};
    if (run_err) |err| return err;
    try std.testing.expectEqualStrings("framed", response.?.text.?);
}

test "transcribing runtime loads openai provider and transcribes data uri input" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var server = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .POST, .path = "/audio/transcriptions", .assert_request = expectOpenAiTranscriberBearer, .respond = .{
            .body = "{\"text\":\"hello from openai\",\"language\":\"en\"}",
        } },
    });
    defer server.deinit();

    // Normalization must also reach transport, so the fixture still sees
    // /audio/transcriptions rather than a doubled path separator.
    const base_url = try std.fmt.allocPrint(alloc, "{s}/", .{server.baseUrl()});
    defer alloc.free(base_url);
    const cfg_json = try std.fmt.allocPrint(
        alloc,
        \\{{"whisper-remote":{{"provider":"openai","base_url":"{s}","bearer_token":"openai-bearer","model":"whisper-1"}}}}
    ,
        .{base_url},
    );
    defer alloc.free(cfg_json);

    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, cfg_json, .{ .allocate = .alloc_always });
    defer parsed.deinit();

    var registry = try Registry.parseFromValue(alloc, parsed.value);
    defer registry.deinit();

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();

    var runtime = Runtime.init(alloc);
    defer runtime.deinit();
    try runtime.loadFromRegistry(&client, &registry);

    var response: ?Response = null;
    defer if (response) |*value| deinitResponse(alloc, value);
    var run_err: ?anyerror = null;
    var group = std.Io.Group.init;

    const Fiber = struct {
        fn run(a: Allocator, transcribing_runtime: *Runtime, out: *?Response, err_out: *?anyerror) std.Io.Cancelable!void {
            const transcriber = transcribing_runtime.get(null) catch |err| {
                err_out.* = err;
                return;
            };
            out.* = transcriber.transcribe(a, .{
                .url = "data:audio/mpeg;base64,ZmFrZQ==",
            }) catch |err| {
                err_out.* = err;
                return;
            };
        }
    };

    group.concurrent(io, Fiber.run, .{ alloc, &runtime, &response, &run_err }) catch return;
    try server.handleOne();
    group.await(io) catch {};
    if (run_err) |err| return err;

    try std.testing.expectEqualStrings("hello from openai", response.?.text.?);
    try std.testing.expectEqualStrings("en", response.?.language.?);
}

test "vertex transcriber exchanges service account credentials and sends bearer auth" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var server = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .POST, .path = "/token", .respond = .{
            .body = "{\"access_token\":\"vertex-token\",\"expires_in\":3600,\"token_type\":\"Bearer\"}",
        } },
        .{ .method = .POST, .path = "/projects/proj-from-json/locations/global/recognizers/_:recognize", .assert_request = expectVertexBearer, .respond = .{
            .body = "{\"results\":[{\"alternatives\":[{\"transcript\":\"transcribed by vertex\"}],\"languageCode\":\"en-US\"}]}",
        } },
    });
    defer server.deinit();

    const token_uri = try std.fmt.allocPrint(alloc, "{s}/token", .{server.baseUrl()});
    defer alloc.free(token_uri);
    const credentials_json = try fakeVertexCredentialsJsonAlloc(alloc, token_uri);
    defer alloc.free(credentials_json);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "credentials.json", .data = credentials_json });
    const credentials_path = try std.fs.path.join(alloc, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "credentials.json" });
    defer alloc.free(credentials_path);

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();

    const transcriber = try initTranscriber(alloc, &client, .{
        .provider = .vertex,
        .base_url = server.baseUrl(),
        .credentials_path = credentials_path,
        .model = "latest_long",
    });
    defer transcriber.deinit();

    var response: ?Response = null;
    defer if (response) |*value| deinitResponse(alloc, value);
    var run_err: ?anyerror = null;
    var group = std.Io.Group.init;

    const Fiber = struct {
        fn run(a: Allocator, t: Transcriber, out: *?Response, err_out: *?anyerror) std.Io.Cancelable!void {
            out.* = t.transcribe(a, .{
                .url = "data:audio/wav;base64,ZmFrZQ==",
            }) catch |err| {
                err_out.* = err;
                return;
            };
        }
    };

    group.concurrent(io, Fiber.run, .{ alloc, transcriber, &response, &run_err }) catch return;
    try server.handleOne();
    try server.handleOne();
    group.await(io) catch {};
    if (run_err) |err| return err;

    try std.testing.expectEqualStrings("transcribed by vertex", response.?.text.?);
    try std.testing.expectEqualStrings("en-US", response.?.language.?);
}

const fake_vertex_private_key_json =
    "-----BEGIN PRIVATE KEY-----\\n" ++
    "MIICeAIBADANBgkqhkiG9w0BAQEFAASCAmIwggJeAgEAAoGBAOXaLd9jk03zcJ95\\n" ++
    "CfwKjyqHiZAaf0KC4rwRWd+TSvrqdiZUHneOXchF4FtwAJ6m+qi5KsTyazOWv4S0\\n" ++
    "FRLd49XFNv8op9e8x+gnItgt4QoQ2UT+QU7qG+wyavU25+m61G2CFB8+I9wXzH3x\\n" ++
    "HMfUuOWgqfy+szxUFNRf3sEfGW8DAgMBAAECgYEAmR1LG5mQggfeCU2vGgfKsRES\\n" ++
    "0Tzlc2APPCruzKGo/Bb917CHjyr2TDhIKYEl2InxRj37QLEgOoB8WiFAPI41e2mZ\\n" ++
    "r/sshHAB74N7OOCG6G4Jin1qsnQKgSwloBctDxtvUydD1ApmjfKQB1vENL6h4jKU\\n" ++
    "VMBm/65DU/4iWJkWgBECQQD4oRPl63IemtUsRTnz+j8tEC5MsH7CNvwNj5os2ptm\\n" ++
    "X3/rAge3BKYMWlN237K6yapZMHfiLj3K3fv8Kkbn7VwpAkEA7KqY97XZaLr4sI3a\\n" ++
    "9EHgbB2GjzJAsnzXSfn7OXLuc812rDpK/+6mcXFSbe1OmQTbzPIOJIARcIz3fqXI\\n" ++
    "uAHXSwJAOlA1RYjKVElGVELMS9/Wr3ALG+uNX2ncBiY3J+wB5Knja7AnNRK/C0io\\n" ++
    "KMpgthSUgqSuiXsE/S7BaixUQxNVuQJBAJC8hHB5tkxmjFDtcEqRPz7fj7tjcE24\\n" ++
    "K7ICP7ISp+IKddk+jT+YJBKcy1yPFNJgNkxQfHW2HPRIQdQib26ZMaECQQCcW21U\\n" ++
    "jsnUTXZp0WrOnzoqkJtQmmey1Bb9ZxBym/IoaQdDefgbdlyeFQTz2tWKDwqAlEsl\\n" ++
    "8peeQ6Fmi8Vuw9qK\\n" ++
    "-----END PRIVATE KEY-----\\n";

fn fakeVertexCredentialsJsonAlloc(alloc: Allocator, token_uri: []const u8) ![]u8 {
    return try std.fmt.allocPrint(
        alloc,
        \\{{
        \\  "project_id": "proj-from-json",
        \\  "private_key_id": "kid-1",
        \\  "private_key": "{s}",
        \\  "client_email": "svc@example.iam.gserviceaccount.com",
        \\  "token_uri": "{s}"
        \\}}
    ,
        .{ fake_vertex_private_key_json, token_uri },
    );
}

fn expectVertexBearer(req: httpx.testing_mod.RequestInfo) !void {
    try std.testing.expectEqual(httpx.Method.POST, req.method);
    try std.testing.expectEqualStrings("Bearer vertex-token", req.header("Authorization") orelse return error.MissingHeader);
}

fn expectAntflyTranscriberBearer(req: httpx.testing_mod.RequestInfo) !void {
    try std.testing.expectEqual(httpx.Method.POST, req.method);
    try std.testing.expectEqualStrings("Bearer antfly-secret", req.header("Authorization") orelse return error.MissingHeader);
}

test "registered provider config keeps every option, not only its strings" {
    const alloc = std.testing.allocator;
    var registry = Registry.init(alloc);
    defer registry.deinit();

    var model_buf = "openai/whisper-base".*;
    try registry.registerConfig("speech", .{
        .provider = .antfly,
        .model = &model_buf,
        .max_download_bytes = 4096,
        .max_response_bytes = 8192,
        .timestamps = false,
        .diarization = .{},
    });

    const stored = try registry.getConfig("speech");
    try std.testing.expectEqual(@as(?usize, 4096), stored.max_download_bytes);
    try std.testing.expectEqual(@as(?usize, 8192), stored.max_response_bytes);
    try std.testing.expectEqual(@as(?bool, false), stored.timestamps);
    try std.testing.expect(stored.diarization != null);
    // Owned text is copied, so the caller's buffer can go away or change.
    @memset(&model_buf, 'x');
    try std.testing.expectEqualStrings("openai/whisper-base", stored.model.?);
}

test "openai response format follows the model's capability" {
    // whisper-1 is the only model that returns segment timing.
    try std.testing.expectEqualStrings("verbose_json", openAiResponseFormat("whisper-1"));
    try std.testing.expectEqualStrings("verbose_json", openAiResponseFormat("  whisper-1\n"));
    // The GPT-4o transcription models reject verbose_json.
    try std.testing.expectEqualStrings("json", openAiResponseFormat("gpt-4o-transcribe"));
    try std.testing.expectEqualStrings("json", openAiResponseFormat("gpt-4o-mini-transcribe"));

    const multipart = try buildOpenAiMultipartAlloc(std.testing.allocator, std.testing.io, "gpt-4o-transcribe", null, "fake", "audio/wav");
    defer std.testing.allocator.free(multipart.content_type);
    defer std.testing.allocator.free(multipart.prefix);
    defer std.testing.allocator.free(multipart.suffix);
    try std.testing.expect(std.mem.indexOf(u8, multipart.prefix, "name=\"response_format\"\r\n\r\njson\r\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, multipart.prefix, "verbose_json") == null);
}

test "a json-only openai response still yields its transcript" {
    const alloc = std.testing.allocator;
    var response = try parseOpenAiVerboseResponseAlloc(alloc, "{\"text\":\"hello there\"}");
    defer deinitResponse(alloc, &response);
    try std.testing.expectEqualStrings("hello there", response.text.?);
    try std.testing.expectEqual(@as(?[]const Segment, null), response.segments);
    try std.testing.expectEqual(@as(?i64, null), response.duration_ms);
}

test "remote antfly transcription asks for diarization and keeps the labels" {
    const allocator = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var server = try httpx.TestServer.start(allocator, io, &.{.{
        .method = .POST,
        .path = "/read",
        .assert_request = expectAntflyTranscriberDiarization,
        .respond = .{
            .body = "{\"object\":\"list\",\"data\":[{\"object\":\"read\",\"index\":0,\"text\":\"hello there\",\"status\":\"complete\",\"audio\":{\"duration_ms\":0,\"segments\":[{\"text\":\"hello\",\"start_ms\":0,\"end_ms\":500,\"speaker\":\"SPEAKER_00\",\"text_start\":0,\"text_end\":5},{\"text\":\"there\",\"start_ms\":500,\"end_ms\":900,\"speaker\":\"SPEAKER_01\",\"text_start\":6,\"text_end\":11}],\"speakers\":[\"SPEAKER_00\",\"SPEAKER_01\"]}}],\"model\":\"whisper\",\"usage\":{\"prompt_tokens\":0,\"completion_tokens\":2,\"total_tokens\":2}}",
        },
    }});
    defer server.deinit();
    const endpoint = try std.fmt.allocPrint(allocator, "{s}", .{server.baseUrl()});
    defer allocator.free(endpoint);
    var client = httpx.Client.initWithConfig(allocator, io, .{ .keep_alive = false });
    defer client.deinit();
    var response: ?Response = null;
    defer if (response) |*value| deinitResponse(allocator, value);
    var run_err: ?anyerror = null;
    var group = std.Io.Group.init;
    const Fiber = struct {
        fn run(a: Allocator, http: *httpx.Client, url: []const u8, out: *?Response, err_out: *?anyerror) std.Io.Cancelable!void {
            out.* = transcribeWithConfig(a, http, .{
                .provider = .antfly,
                .model = "whisper",
                .url = url,
            }, .{ .url = "gs://private/must-not-fetch.wav", .diarization = .{} }, .{ .resolved_audio = "fake", .resolved_audio_content_type = "audio/wav" }) catch |err| {
                err_out.* = err;
                return;
            };
        }
    };
    group.concurrent(io, Fiber.run, .{ allocator, &client, endpoint, &response, &run_err }) catch return;
    try server.handleOne();
    group.await(io) catch {};
    if (run_err) |err| return err;

    const value = response.?;
    try std.testing.expectEqualStrings("hello there", value.text.?);
    const speakers = value.speakers orelse return error.MissingSpeakers;
    try std.testing.expectEqual(@as(usize, 2), speakers.len);
    try std.testing.expectEqualStrings("SPEAKER_00", speakers[0].label.?);
    try std.testing.expectEqualStrings("SPEAKER_01", speakers[1].id.?);
    const segments = value.segments orelse return error.MissingSegments;
    try std.testing.expectEqual(@as(usize, 2), segments.len);
    try std.testing.expectEqualStrings("SPEAKER_00", segments[0].speaker.?);
    try std.testing.expectEqualStrings("SPEAKER_01", segments[1].speaker.?);

    // The same transcript, as text, keeps the turns.
    const attributed = try speakerAttributedTextAlloc(allocator, &value);
    defer allocator.free(attributed);
    try std.testing.expectEqualStrings("SPEAKER_00: hello\nSPEAKER_01: there", attributed);
}

fn expectAntflyTranscriberDiarization(req: httpx.testing_mod.RequestInfo) !void {
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"audio\":\"ZmFrZQ==\"") != null);
    try std.testing.expectEqual(httpx.Method.POST, req.method);
    try std.testing.expect(std.mem.indexOf(u8, req.body, "\"diarization\":{") != null);
}

const framed_audio_fixture = "RIFF\x26\x00\x00\x00WAVEfmt \x10\x00\x00\x00\x01\x00\x01\x00\x80\x3e\x00\x00\x00\x7d\x00\x00\x02\x00\x10\x00data\x02\x00\x00\x00\x00\x00";

fn expectAntflyTranscriberFramed(req: httpx.testing_mod.RequestInfo) !void {
    try std.testing.expectEqualStrings(
        httpx.attachment_envelope.content_type,
        req.header("Content-Type") orelse return error.MissingHeader,
    );
    var envelope = try httpx.attachment_envelope.parseAlloc(std.testing.allocator, req.body, .{});
    defer envelope.deinit();
    try std.testing.expectEqual(@as(usize, 1), envelope.attachments.len);
    try std.testing.expectEqualStrings("audio/wav", envelope.attachments[0].mime_type);
    try std.testing.expectEqualStrings(framed_audio_fixture, envelope.attachments[0].data);
    try std.testing.expect(std.mem.indexOf(u8, envelope.metadata, "\"audio\":\"attachment:0\"") != null);
}

fn expectOpenAiTranscriberBearer(req: httpx.testing_mod.RequestInfo) !void {
    try std.testing.expectEqual(httpx.Method.POST, req.method);
    try std.testing.expectEqualStrings("Bearer openai-bearer", req.header("Authorization") orelse return error.MissingHeader);
}

fn canonicalName(name: []const u8) []const u8 {
    const prefix = "transcribers/";
    return if (std.mem.startsWith(u8, name, prefix)) name[prefix.len..] else name;
}

test "transcribing named defaults preserve explicit request overrides" {
    const cfg = Config{ .provider = .antfly, .model = "whisper", .language_code = "fr", .timestamps = true, .diarization = .{} };
    const inherited = withRequestDefaults(cfg, .{ .url = "data:audio/wav;base64,AA==" });
    try std.testing.expectEqualStrings("fr", inherited.language.?);
    try std.testing.expect(inherited.timestamps.?);
    try std.testing.expect(inherited.diarization != null);
    const overridden = withRequestDefaults(cfg, .{ .url = "data:audio/wav;base64,AA==", .language = "de", .timestamps = false, .diarization = .{ .max_speakers = 2 } });
    try std.testing.expectEqualStrings("de", overridden.language.?);
    try std.testing.expect(!overridden.timestamps.?);
    try std.testing.expectEqual(@as(?i64, 2), overridden.diarization.?.max_speakers);
}

test "OpenAI uploads Ogg Opus using its container filename" {
    const a = std.testing.allocator;
    const bytes = "OggS00000000OpusHead";
    const mime = openAiAudioContentType(bytes, null);
    const multipart = try buildOpenAiMultipartAlloc(a, std.testing.io, "whisper-1", null, bytes, mime);
    defer a.free(multipart.content_type);
    defer a.free(multipart.prefix);
    defer a.free(multipart.suffix);
    try std.testing.expect(std.mem.endsWith(u8, multipart.prefix, "filename=\"audio.ogg\"\r\nContent-Type: audio/opus\r\n\r\n"));
}

test "dictation keeps WebM bytes and MIME through inline and framed OpenAI uploads" {
    const alloc = std.testing.allocator;
    const webm = @embedFile("testdata/apple-speech.webm");
    const encoder = std.base64.standard.Encoder;
    const encoded = try alloc.alloc(u8, encoder.calcSize(webm.len));
    defer alloc.free(encoded);
    const uri = try base64AudioSourceAlloc(alloc, encoder.encode(encoded, webm));
    defer alloc.free(uri);
    try std.testing.expect(std.mem.startsWith(u8, uri, "data:audio/webm;base64,"));

    const unrecognized = try base64AudioSourceAlloc(alloc, "ZmFrZQ==");
    defer alloc.free(unrecognized);
    try std.testing.expectEqualStrings("data:application/octet-stream;base64,ZmFrZQ==", unrecognized);

    const cases = [_]struct { source: []const u8, options: RemoteOptions, mime: []const u8 }{
        .{ .source = uri, .options = .{}, .mime = "audio/webm" },
        .{
            .source = "attachment:0",
            .options = .{ .resolved_audio = webm, .resolved_audio_content_type = "audio/webm;codecs=opus" },
            .mime = "audio/webm;codecs=opus",
        },
    };
    for (cases) |case| {
        var content = try resolveAudioContentWithContext(alloc, std.testing.io, case.source, null, case.options, .{});
        defer content.deinit(alloc);
        try std.testing.expectEqualSlices(u8, webm, content.bytes());
        const mime = openAiAudioContentType(content.bytes(), content.contentType(case.options));
        try std.testing.expectEqualStrings(case.mime, mime);

        const multipart = try buildOpenAiMultipartAlloc(alloc, std.testing.io, "whisper-1", null, content.bytes(), mime);
        defer alloc.free(multipart.content_type);
        defer alloc.free(multipart.prefix);
        defer alloc.free(multipart.suffix);
        const header = try std.fmt.allocPrint(alloc, "filename=\"audio.webm\"\r\nContent-Type: {s}\r\n\r\n", .{case.mime});
        defer alloc.free(header);
        try std.testing.expect(std.mem.endsWith(u8, multipart.prefix, header));
    }
}

test "audio read normalized base64 transport obeys source limits and rejects non-audio declarations" {
    const a = std.testing.allocator;
    var content = try resolveAudioContentAlloc(a, "data:application/octet-stream;base64,ZmFrZQ==", 4);
    defer content.deinit(a);
    try std.testing.expectEqualStrings("fake", content.data);
    try std.testing.expectError(error.InvalidDataUri, resolveAudioContentAlloc(a, "data:image/png;base64,ZmFrZQ==", 4));
}

test "transcription effective model uses the provider adapter defaults" {
    try std.testing.expectEqualStrings("whisper-1", (Config{ .provider = .openai }).effectiveModel().?);
    try std.testing.expectEqualStrings("latest_long", (Config{ .provider = .vertex }).effectiveModel().?);
    try std.testing.expectEqualStrings("custom", (Config{ .provider = .openai, .model = "custom" }).effectiveModel().?);
    try std.testing.expect((Config{ .provider = .apple }).effectiveModel() == null);
}

test "transcription physical identity resolves Vertex resource defaults" {
    const a = std.testing.allocator;
    const implicit = Config{ .provider = .vertex, .project_id = "project" };
    const explicit = Config{ .provider = .vertex, .project_id = "project", .location = "global", .model = "latest_long", .api_key = "different-credential" };
    try std.testing.expectEqual(try implicit.modelIdentity(a), try explicit.modelIdentity(a));
}

test "audio read Cloudflare physical identity shares transport endpoint resolution" {
    const a = std.testing.allocator;
    const implicit = Config{ .provider = .cloudflare, .account_id = "account", .model = "@cf/openai/whisper-large-v3-turbo" };
    const endpoint = (try implicit.effectiveEndpointAlloc(a)).?;
    defer a.free(endpoint);
    var explicit = implicit;
    explicit.base_url = endpoint;
    explicit.gateway_id = "logging-gateway";
    explicit.api_key = "different-credential";
    try std.testing.expectEqual(try implicit.modelIdentity(a), try explicit.modelIdentity(a));
    // On an explicit full URL the account field does not select the endpoint.
    explicit.account_id = "other-account";
    try std.testing.expectEqual(try implicit.modelIdentity(a), try explicit.modelIdentity(a));
    explicit.base_url = "https://other.example/recognizer";
    try std.testing.expect(!std.mem.eql(u8, &try implicit.modelIdentity(a), &try explicit.modelIdentity(a)));
}

test "audio read Vertex duration remains unknown while evidence clocks survive" {
    const a = std.testing.allocator;
    var response = try parseVertexRecognizeResponseAlloc(a,
        \\{"results":[{"alternatives":[{"transcript":"hello"}],"resultEndOffset":"2s","languageCode":"en-US"}]}
    );
    defer deinitResponse(a, &response);
    try std.testing.expectEqual(@as(?i64, null), response.duration_ms);
    const wire = try readResponseJsonAlloc(a, "speech", .{ .provider = .vertex, .project_id = "project" }, response, .{ .timestamps = true });
    defer a.free(wire);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, wire, .{});
    defer parsed.deinit();
    const metadata = parsed.value.object.get("data").?.array.items[0].object.get("audio").?.object;
    try std.testing.expect(metadata.get("duration_ms").? == .null);
    try std.testing.expectEqual(@as(i64, 2000), metadata.get("segments").?.array.items[0].object.get("end_ms").?.integer);
}

test "audio read endpoint identity and dispatch share canonical URL resolution" {
    const a = std.testing.allocator;
    const openai = Config{ .provider = .openai };
    const expected = try openai.modelIdentity(a);
    for ([_][]const u8{ "https://api.openai.com:443/v1", "HTTPS://API.OPENAI.COM/v1/", "https://api.openai.com:443/v1/#ignored" }) |url| {
        const config = Config{ .provider = .openai, .base_url = url };
        try std.testing.expectEqual(expected, try config.modelIdentity(a));
        const endpoint = (try config.effectiveEndpointAlloc(a)).?;
        defer a.free(endpoint);
        try std.testing.expectEqualStrings("https://api.openai.com/v1", endpoint);
    }
    const vertex = Config{ .provider = .vertex, .project_id = "project" };
    try std.testing.expectEqual(try vertex.modelIdentity(a), try (Config{ .provider = .vertex, .project_id = "project", .base_url = "HTTPS://SPEECH.GOOGLEAPIS.COM:443/v2/" }).modelIdentity(a));
    const antfly = Config{ .provider = .antfly, .model = "speech", .url = "http://localhost/ai/v1" };
    try std.testing.expectEqual(try antfly.modelIdentity(a), try (Config{ .provider = .antfly, .model = "speech", .url = "HTTP://LOCALHOST:80/ai/v1/" }).modelIdentity(a));
    const cf_config = Config{ .provider = .cloudflare, .account_id = "account", .model = "@cf/openai/whisper-large-v3-turbo" };
    try std.testing.expectEqual(try cf_config.modelIdentity(a), try (Config{ .provider = .cloudflare, .account_id = "account", .model = "@cf/openai/whisper-large-v3-turbo", .base_url = "HTTPS://API.CLOUDFLARE.COM:443/client/v4/accounts/account/ai/run/@cf/openai/whisper-large-v3-turbo#ignored" }).modelIdentity(a));
    for ([_][]const u8{ "http://api.openai.com/v1", "https://api.openai.com:8443/v1", "https://api.openai.com/v2", "https://other.example/v1" }) |url| {
        try std.testing.expect(!std.mem.eql(u8, &expected, &try (Config{ .provider = .openai, .base_url = url }).modelIdentity(a)));
    }
    const ipv6 = (try (Config{ .provider = .openai, .base_url = "HTTP://[::1]:8080/v1/" }).effectiveEndpointAlloc(a)).?;
    defer a.free(ipv6);
    try std.testing.expectEqualStrings("http://[::1]:8080/v1", ipv6);
    for ([_][]const u8{ "file:///tmp/speech", "https:///v1", "https://user:password@example.com/v1" }) |url| {
        try std.testing.expectError(error.InvalidTranscribingConfig, (Config{ .provider = .openai, .base_url = url }).effectiveEndpointAlloc(a));
    }
}

test "audio read Vertex runtime credentials reuse tokens across calls and refresh without retaining cancellation" {
    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(a, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var manager = CredentialManager.init(a, io);
    defer manager.deinit();
    var upstream = try httpx.TestServer.start(a, io, &.{
        .{ .method = .POST, .path = "/token", .respond = .{ .body = "{\"access_token\":\"vertex-token\",\"expires_in\":3600,\"token_type\":\"Bearer\"}" } },
        .{ .method = .POST, .path = "/projects/proj-from-json/locations/global/recognizers/_:recognize", .assert_request = expectVertexBearer, .respond = .{ .body = "{\"results\":[{\"alternatives\":[{\"transcript\":\"hello\"}],\"languageCode\":\"en-US\"}]}" } },
    });
    defer upstream.deinit();
    const token_uri = try std.fmt.allocPrint(a, "{s}/token", .{upstream.baseUrl()});
    defer a.free(token_uri);
    const credentials = try fakeVertexCredentialsJsonAlloc(a, token_uri);
    defer a.free(credentials);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "credentials.json", .data = credentials });
    const path = try tmp.dir.realPathFileAlloc(io, "credentials.json", a);
    defer a.free(path);
    var client = httpx.Client.initWithConfig(a, io, .{ .keep_alive = false });
    defer client.deinit();
    const cfg = Config{ .provider = .vertex, .project_id = "proj-from-json", .base_url = upstream.baseUrl(), .credentials_path = path, .timestamps = false };
    var cancelled = false;
    const Cancel = struct {
        fn check(raw: *const anyopaque) bool {
            return @as(*const bool, @ptrCast(@alignCast(raw))).*;
        }
    };
    var options = RemoteOptions{ .credential_manager = &manager, .resolved_audio = "recording", .timeout_ms = 5000, .cancellation = httpx.CancellationToken.fromCallback(&cancelled, Cancel.check) };
    var group: std.Io.Group = .init;
    defer group.cancel(io);
    var failure: ?anyerror = null;
    const Serve = struct {
        fn run(server: *httpx.TestServer, err: *?anyerror) std.Io.Cancelable!void {
            // Two OAuth exchanges (initial and expired), three recognitions.
            for (0..5) |_| server.handleOne() catch |problem| {
                err.* = problem;
                return;
            };
        }
    };
    try group.concurrent(io, Serve.run, .{ &upstream, &failure });
    for (0..3) |index| {
        if (index == 1) {
            cancelled = true;
            try std.testing.expectError(error.Cancelled, transcribeWithConfig(a, &client, cfg, .{ .url = "antfly:resolved-audio" }, options));
            // The previous request stays cancelled. The next request must not
            // inherit its callback through the credential/token cache.
            options.cancellation = null;
        }
        if (index == 2) {
            const source = try manager.tokenSource(path, vertex_auth_scope);
            source.cached_token.?.expires_at_s = 0;
        }
        var response = try transcribeWithConfig(a, &client, cfg, .{ .url = "antfly:resolved-audio" }, options);
        defer deinitResponse(a, &response);
        try std.testing.expectEqualStrings("hello", response.text.?);
        try std.testing.expectEqual(@as(usize, if (index == 2) 2 else 1), upstream.routeHitCount(0));
    }
    try group.await(io);
    if (failure) |err| return err;
    try std.testing.expectEqual(@as(usize, 3), upstream.routeHitCount(1));
    try std.testing.expectEqual(@as(usize, 1), manager.sources.count());
}

test "audio read resolved recording is borrowed with constant memory and keeps limits and cancellation" {
    const a = std.testing.allocator;
    const recording = try a.alloc(u8, 8 * 1024 * 1024);
    defer a.free(recording);
    @memset(recording, 0);
    var scratch: [64]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&scratch);
    var content = try resolveAudioContentWithContext(bounded.allocator(), std.testing.io, "http://127.0.0.1:1/must-not-fetch", null, .{ .resolved_audio = recording }, .{});
    try std.testing.expect(content == .borrowed);
    try std.testing.expect(content.bytes().ptr == recording.ptr);
    try std.testing.expectEqual(recording.len, content.bytes().len);
    content.deinit(bounded.allocator());
    try std.testing.expectEqual(@as(usize, 0), bounded.end_index);
    // Caller ownership survives provider cleanup, including writable storage.
    recording[0] = 42;
    try std.testing.expectEqual(@as(u8, 42), recording[0]);
    try std.testing.expectError(error.EncodedAttachmentTooLarge, resolveAudioContentWithContext(bounded.allocator(), std.testing.io, "unused", null, .{ .resolved_audio = recording, .max_encoded_bytes_per_attachment = recording.len - 1 }, .{}));
    try std.testing.expectError(error.EncodedAttachmentTooLarge, resolveAudioContentWithContext(std.testing.allocator, std.testing.io, "data:audio/wav;base64,ZmFrZQ==", null, .{ .max_encoded_bytes_per_attachment = 3 }, .{}));
    try std.testing.expectError(error.ResponseTooLarge, resolveAudioContentWithContext(bounded.allocator(), std.testing.io, "unused", recording.len - 1, .{ .resolved_audio = recording }, .{}));
    const Cancel = struct {
        fn check(_: *const anyopaque) bool {
            return true;
        }
    };
    try std.testing.expectError(error.Cancelled, resolveAudioContentWithContext(bounded.allocator(), std.testing.io, "unused", null, .{ .resolved_audio = recording }, .{ .cancellation = httpx.CancellationToken.fromCallback(recording.ptr, Cancel.check) }));
    try std.testing.expectEqual(@as(usize, 0), bounded.end_index);
}

test "audio read owned inline content releases every allocation" {
    const Case = struct {
        fn run(a: Allocator) !void {
            var content = try resolveAudioContentWithContext(a, std.testing.io, "data:Audio/Wav;base64,ZmFrZQ==", null, .{}, .{});
            defer content.deinit(a);
            try std.testing.expect(content == .owned);
            try std.testing.expectEqualStrings("fake", content.bytes());
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "borrowed audio MIME uses native headers without decoding and preserves container evidence" {
    const wav = "RIFF\x24\x00\x00\x00WAVEfmt ";
    try std.testing.expectEqualStrings("audio/wav", try audioContentType(wav, null));
    try std.testing.expectEqualStrings("audio/wav", try audioContentType(wav, "application/octet-stream"));
    try std.testing.expectEqualStrings("audio/x-wav", try audioContentType(wav, "audio/x-wav"));
    try std.testing.expectEqualStrings("audio/opus", try audioContentType("OggS00000000OpusHead", null));
    try std.testing.expectError(error.UnsupportedAudioFormat, audioContentType("#!AMR\n", null));
    try std.testing.expectError(error.UnsupportedAudioFormat, audioContentType(wav, "image/png"));
}

test "Antfly audio JSON encoding owns one exactly sized body under a tight allocator" {
    const a = std.testing.allocator;
    const bytes = try a.alloc(u8, 65536);
    defer a.free(bytes);
    @memset(bytes, 42);
    const capacity = std.base64.standard.Encoder.calcSize(bytes.len) + 1024;
    const buffer = try a.alloc(u8, capacity);
    defer a.free(buffer);
    var fixed = std.heap.FixedBufferAllocator.init(buffer);
    const body = try antflyAudioReadBodyAlloc(fixed.allocator(), "owner/escaped\"model", .{ .timestamps = true }, bytes, false);
    const value = try std.json.parseFromSlice(std.json.Value, a, body, .{});
    defer value.deinit();
    try std.testing.expectEqualStrings("owner/escaped\"model", value.value.object.get("model").?.string);
    const encoded = value.value.object.get("audio").?.string;
    const decoded = try a.alloc(u8, bytes.len);
    defer a.free(decoded);
    try std.base64.standard.Decoder.decode(decoded, encoded);
    try std.testing.expectEqualSlices(u8, bytes, decoded);
}

test "OpenAI multipart preserves recordings containing the old boundary" {
    const a = std.testing.allocator;
    const recording =
        "\x52\x49\x46\x46\x86\x00\x00\x00\x57\x41\x56\x45\x66\x6d\x74\x20\x10\x00\x00\x00\x01\x00\x01\x00\x80\x3e\x00\x00\x00\x7d\x00\x00\x02\x00\x10\x00\x64\x61\x74\x61\x62\x00\x00\x00" ++
        "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00" ++
        "\r\n--antfly-zig-audio-boundary--\r\n" ++
        "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00";
    const multipart = try buildOpenAiMultipartAlloc(a, std.testing.io, "whisper-1", "en", recording, "audio/wav");
    defer a.free(multipart.prefix);
    defer a.free(multipart.content_type);
    defer a.free(multipart.suffix);
    const boundary = multipart.content_type["multipart/form-data; boundary=".len..];
    try std.testing.expect(boundary.len <= 70);
    try std.testing.expect(std.mem.indexOf(u8, recording, boundary) == null);
    const body = try std.mem.concat(a, u8, &.{ multipart.prefix, recording, multipart.suffix });
    defer a.free(body);
    const file_header = "Content-Type: audio/wav\r\n\r\n";
    const start = (std.mem.indexOf(u8, body, file_header) orelse return error.MissingFile) + file_header.len;
    const end = std.mem.indexOfPos(u8, body, start, multipart.suffix) orelse return error.MissingFileEnd;
    try std.testing.expectEqualSlices(u8, recording, body[start..end]);
}

test "multipart boundary selection retries actual payload collisions" {
    var first: [69]u8 = undefined;
    var second: [69]u8 = undefined;
    const seed: [32]u8 = @splat(0);
    const original = try selectMultipartBoundary(&first, seed, "", "whisper-1", null);
    const selected = try selectMultipartBoundary(&second, seed, original, "whisper-1", null);
    try std.testing.expect(!std.mem.eql(u8, original, selected));
    try std.testing.expect(std.mem.indexOf(u8, original, selected) == null);
}

test "transcription constructors release every partial allocation" {
    const Case = struct {
        fn run(a: Allocator, cfg: Config) !void {
            var http = httpx.Client.init(a, std.testing.io);
            defer http.deinit();
            const transcriber = try initTranscriberWithOptions(a, &http, cfg, .{ .source_table = "fixture" });
            defer transcriber.deinit();
        }
    };
    const cases = [_]Config{
        .{ .provider = .openai, .api_key = "fixture", .language_code = "en", .base_url = "http://localhost/v1?fixture=yes" },
        .{ .provider = .vertex, .project_id = "fixture", .api_key = "fixture", .language_code = "en" },
        .{ .provider = .antfly, .model = "speech", .api_key = "fixture", .language_code = "en" },
        .{ .provider = .cloudflare, .account_id = "fixture", .model = "@cf/openai/whisper-large-v3-turbo", .api_key = "fixture" },
    };
    for (cases) |cfg| try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{cfg});
}

test "transcription result builders release every partial allocation" {
    const Case = struct {
        fn run(a: Allocator, kind: usize) !void {
            var response = switch (kind) {
                0 => try parseVertexRecognizeResponseAlloc(a,
                    \\{"results":[{"alternatives":[{"transcript":"hello"}],"languageCode":"en-US","resultEndOffset":"1s"},{"alternatives":[{"transcript":"there"}],"resultEndOffset":"2s"}]}
                ),
                1 => try parseVertexRecognizeResponseAlloc(a,
                    \\{"results":[{"alternatives":[{"transcript":"hello there","words":[{"word":"hello","startOffset":"0s","endOffset":"1s","speakerLabel":"1"},{"word":"there","startOffset":"1s","endOffset":"2s","speakerLabel":"2"}]}],"languageCode":"en-US"}]}
                ),
                2 => try fromReadObjectAlloc(a, .{ .object = "read", .index = 0, .text = "hello there", .audio = .{ .value = .{ .duration_ms = null, .segments = .{ .value = &.{ .{ .text = "hello", .start_ms = 0, .end_ms = 100, .text_start = 0, .text_end = 5, .granularity = .{ .value = "phrase" }, .speaker = .fromNullable("speaker") }, .{ .text = "there", .start_ms = 100, .end_ms = 200, .text_start = 6, .text_end = 11, .granularity = .{ .value = "phrase" }, .speaker = .fromNullable("speaker") } } }, .speakers = .{ .value = &.{"speaker"} } } } }),
                else => try parseOpenAiVerboseResponseAlloc(a, "{\"text\":\"hello\",\"language\":\"en\",\"duration\":1,\"segments\":[{\"text\":\"hello\",\"start\":0,\"end\":1}]}"),
            };
            defer deinitResponse(a, &response);
        }
    };
    for (0..4) |kind| try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{kind});
}

test "provider timestamps reject nonfinite negative and overflowing values" {
    for ([_]f64{ -1, 1e300, 1e308, std.math.inf(f64), std.math.nan(f64), 0x1p63 / 1000.0 }) |value| {
        try std.testing.expectError(error.InvalidInferenceResponse, secondsToMs(value));
        try std.testing.expectError(error.InvalidCloudflareResponse, cloudflareTimestamp(value));
    }
    try std.testing.expectEqual(@as(i64, 1235), try secondsToMs(1.2345));
    try std.testing.expectEqual(@as(i64, 0), try secondsToMs(0));
    try std.testing.expectEqual(@as(i64, 9223372036854773760), try secondsToMs(9223372036854774.0));
    try std.testing.expectEqual(@as(i64, 1000), try vertexDurationToMs("0.999999999s"));
    try std.testing.expectEqual(@as(i64, 1235), try vertexDurationToMs("1.234500000s"));
    try std.testing.expectEqual(@as(i64, 315576000000000), try vertexDurationToMs("315576000000s"));
    for ([_][]const u8{ "1e300s", "-1s", "NaNs", "1ss", "1.s", ".1s", "1.1234567890s", "315576000001s", "18446744073709551615s" }) |offset| try std.testing.expectError(error.InvalidInferenceResponse, vertexDurationToMs(offset));
    try std.testing.expectError(error.InvalidInferenceResponse, parseOpenAiVerboseResponseAlloc(std.testing.allocator, "{\"text\":\"hello\",\"duration\":1e300}"));
    try std.testing.expectError(error.InvalidInferenceResponse, parseOpenAiVerboseResponseAlloc(std.testing.allocator, "{\"text\":\"hello there\",\"segments\":[{\"text\":\"hello\",\"start\":0,\"end\":1},{\"text\":\"there\",\"start\":1,\"end\":1e300}]}"));
    try std.testing.expectError(error.InvalidInferenceResponse, parseVertexRecognizeResponseAlloc(std.testing.allocator, "{\"results\":[{\"alternatives\":[{\"transcript\":\"hello\"}],\"resultEndOffset\":\"1e300s\"}]}"));
}

test "native transcription clones every evidence field with allocation rollback" {
    const Case = struct {
        fn run(a: Allocator) !void {
            var response = try cloneResponse(a, .{ .text = "hello", .status = "complete", .language = "en", .duration_ms = 100, .segments = &.{.{ .text = "hello", .speaker = "1", .start_ms = 0, .end_ms = 100, .words = &.{.{ .word = "hello", .start_ms = 0, .end_ms = 100 }} }}, .speakers = &.{.{ .id = "1", .label = "Speaker 1" }} });
            defer deinitResponse(a, &response);
            try std.testing.expectEqualStrings("Speaker 1", response.speakers.?[0].label.?);
            try std.testing.expectEqualStrings("hello", response.segments.?[0].words.?[0].word.?);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "overlap and saturation survive transcription cloning and read conversion" {
    const Case = struct {
        fn run(a: Allocator) !void {
            const labels = [_][]const u8{ "SPEAKER_01", "SPEAKER_00" };
            var copy = try cloneResponse(a, .{ .text = "hi", .speakers_saturated = true, .segments = &.{.{ .text = "hi", .start_ms = 0, .end_ms = 100, .speaker = labels[0], .speakers = &labels }} });
            defer deinitResponse(a, &copy);
            const json = try readResponseJsonAlloc(a, "speech", .{ .provider = .antfly }, copy, .{ .diarization = .{} });
            defer a.free(json);
            var parsed = try std.json.parseFromSlice(inference_api.ReadResponse, a, json, .{});
            defer parsed.deinit();
            var result = try fromReadObjectAlloc(a, parsed.value.data[0]);
            defer deinitResponse(a, &result);
            try std.testing.expectEqual(true, result.speakers_saturated.?);
            try std.testing.expectEqual(2, result.speakers.?.len);
            try std.testing.expectEqualStrings(labels[1], result.segments.?[0].speakers.?[1]);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "diarization rejects out-of-range limits and unsupported Vertex model pins" {
    const cfg = Config{ .provider = .vertex };
    for ([_]i64{ -1, 0, 9 }) |n| {
        try std.testing.expectError(error.UnsupportedAudioReadCapability, validateReadOptions(cfg, .{ .diarization = .{ .max_speakers = n } }));
        try std.testing.expectError(error.UnsupportedTranscriptionOptions, (Config{ .provider = .vertex, .diarization = .{ .max_speakers = n } }).validate());
    }
    try std.testing.expectError(error.UnsupportedAudioReadCapability, validateReadOptions(cfg, .{ .diarization = .{ .model_identity = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" } }));
    try std.testing.expectError(error.UnsupportedTranscriptionOptions, (Config{ .provider = .vertex, .diarization = .{ .model = "local" } }).validate());
    try validateReadOptions(cfg, .{ .diarization = .{ .max_speakers = 8 } });
}

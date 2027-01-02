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
const record_reader = @import("antfly-json").records;
const index_metadata = @import("../api/index_metadata.zig");
const ant_json = @import("antfly-json");
const CancellationToken = @import("antfly_cancellation").CancellationToken;
const request_context = @import("antfly_inference_execution_context");
pub const RequestContext = request_context.RequestContext;
const platform_sync = @import("antfly_platform").sync;
const builtin = @import("builtin");
const httpx = @import("httpx");
const hbs = @import("handlebars");
const openai_api = @import("openai_api");
const google_auth = @import("antfly_google").auth;
const inference_config = @import("../common/config.zig");
const common_secrets = @import("../common/secrets.zig");
const credential_source_identity = @import("../common/credential_source_identity.zig");
const credential_safety = @import("../common/credential_safety.zig");
const provider_defaults = @import("antfly_inference_provider_defaults");
const indexes_openapi = @import("antfly_indexes_openapi");
const producer_identity = @import("embedding_producer_identity.zig");
const embeddings_types = @import("antfly_embeddings");
const scraping = @import("antfly_scraping");
const inference_types = @import("antfly_inference_types");
const bedrock_provider = @import("antfly_inference_bedrock");
const vertex_provider = @import("antfly_inference_vertex");
const openai_provider = @import("antfly_inference_openai");
const antfly_provider_mod = @import("antfly_inference_local");
const chunking_types = @import("../chunking/types.zig");
const inference_chunker = @import("inference_chunker");
const transcribing = @import("antfly_transcribing");
const readers = @import("antfly_readers");
const extracting = @import("antfly_extracting");
const template_mod = if (builtin.os.tag == .freestanding or builtin.is_test)
    @import("../storage/db/template_stub.zig")
else
    @import("../template.zig");
const template_remote = if (builtin.os.tag == .freestanding or builtin.is_test)
    @import("../storage/db/template_remote_stub.zig")
else
    @import("../template_remote.zig");
const db_embedder = @import("../storage/db/enrichment/embedder.zig");
const http_common = @import("../common/http/http_common.zig");
const std_http_listener = @import("../common/http/std_http_listener.zig");
const enrichment_types = @import("../storage/db/enrichment/enrichment_types.zig");
const runtime_callback_abi = @import("../runtime_callback_abi.zig");
const inference_work = @import("antfly_inference_work");
const embedding_wire = @import("antfly_inference_embedding_wire");
const remote_capabilities = @import("antfly_inference_remote_capabilities");
const execution_context = @import("antfly_inference_execution_context");
const shared_vector = @import("antfly_vector").vector;
const antfly_image = @import("antfly_image");
var traced_local_batches = @import("antfly_platform").atomic.Value(u64).init(0);
const platform_time = @import("antfly_platform").time;
// Dimension-probe retry shares its transient/permanent error classification
// contract with operator repair: both treat admission refusals, a model
// still loading, and provider rate limits as clearing on their own.
const repair_failure = @import("../storage/db/repair_failure.zig");

pub const SparseEmbedding = db_embedder.SparseEmbedding;

fn getenv(name: [*:0]const u8) ?[*:0]u8 {
    if (!builtin.link_libc) return null;
    return std.c.getenv(name);
}

pub const ProviderKind = enum {
    cloudflare,
    openai,
    openrouter,
    ollama,
    bedrock,
    cohere,
    gemini,
    vertex,
    antfly,
};

/// Antfly assigns retrieval roles from the operation: artifact/index writes
/// are documents and semantic-search inputs are queries. Provider adapters
/// translate these canonical roles to their wire-specific spelling.
pub const EmbeddingTaskType = @import("antfly_inference_request_types").EmbeddingTaskType;
pub const EmbeddingRequestContext = @import("antfly_inference_request_types").EmbeddingRequestContext;

pub const AntflyProvider = struct {
    ptr: *anyopaque,
    /// Optional process/runtime-owned distributed capability cache. Stateless
    /// task adapters (for example reranking) borrow this rather than creating
    /// a cache for every query.
    remote_capability_cache: ?*remote_capabilities.Cache = null,
    boundary_dispatch: runtime_callback_abi.CallbackDispatch = AntflyProviderBoundary.local_dispatch,
    embed_dense_texts: *const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        texts: []const []const u8,
    ) anyerror![][]f32,
    embed_dense_texts_with_context: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        texts: []const []const u8,
        context: EmbeddingRequestContext,
    ) anyerror![][]f32 = null,
    embed_sparse_texts: *const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        texts: []const []const u8,
    ) anyerror![]db_embedder.SparseEmbedding,
    embed_sparse_texts_with_context: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        texts: []const []const u8,
        context: EmbeddingRequestContext,
    ) anyerror![]db_embedder.SparseEmbedding = null,
    embed_dense_parts: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        parts: []const template_mod.ContentPart,
    ) anyerror![][]f32 = null,
    embed_dense_parts_with_context: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        parts: []const template_mod.ContentPart,
        context: EmbeddingRequestContext,
    ) anyerror![][]f32 = null,
    /// One vector from ordered parts. Independent media batches continue to
    /// use embed_dense_parts_with_context and return one vector per item.
    embed_dense_group_with_context: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, []const template_mod.ContentPart, EmbeddingRequestContext) anyerror![][]f32 = null,
    rerank_texts: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        query: []const u8,
        documents: []const []const u8,
    ) anyerror![]f32 = null,
    rerank_texts_with_context: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        query: []const u8,
        documents: []const []const u8,
        context: RequestContext,
    ) anyerror![]f32 = null,
    /// Reranks documents given as ordered content parts, which may include
    /// images. Binary media stays borrowed for the synchronous call.
    rerank_documents_with_context: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        query: []const u8,
        documents: []const []const template_mod.ContentPart,
        context: RequestContext,
    ) anyerror![]f32 = null,
    generate_text: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        roles: []const []const u8,
        contents: []const []const u8,
        options: inference_types.GenerationOptions,
    ) anyerror![]u8 = null,
    generate_messages: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        messages: []const inference_types.ChatMessage,
        options: inference_types.GenerationOptions,
    ) anyerror![]u8 = null,
    /// Binary media remains borrowed for the synchronous call. Message media
    /// parts with empty data are matched to attachments in encounter order.
    generate_messages_with_attachments: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        messages: []const inference_types.ChatMessage,
        attachments: []const inference_work.Attachment,
    ) anyerror![]u8 = null,
    /// Capabilities are resolved by model and backend. Callers must not infer
    /// native batching from provider identity.
    model_capabilities: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        task: inference_work.Task,
    ) anyerror!inference_work.InferenceCapabilities = null,
    chunk_input: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        input: inference_chunker.Input,
        config: chunking_types.Config,
    ) anyerror![]inference_chunker.Chunk = null,
    chunk_input_with_context: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        input: inference_chunker.Input,
        config: chunking_types.Config,
        context: execution_context.RequestContext,
    ) anyerror![]inference_chunker.Chunk = null,
    chunk_page_with_context: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        input: inference_chunker.Input,
        config: chunking_types.Config,
        context: execution_context.RequestContext,
    ) anyerror!inference_chunker.types.ChunkPage = null,
    /// The result slice and every returned string are owned by `alloc`.
    rewrite_texts: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        inputs: []const []const u8,
    ) anyerror![][]const u8 = null,
    /// The outer slice, every row, and every score label are owned by `alloc`.
    classify_texts: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        request: ClassificationRequest,
    ) anyerror![]const []const ClassificationScore = null,
    transcribe_audio: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        request: transcribing.Request,
    ) anyerror!transcribing.Response = null,
    read_images: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        request: readers.Request,
    ) anyerror![]readers.Result = null,
    read_encoded_images: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        request: readers.EncodedRequest,
    ) anyerror![]readers.Result = null,
    read_encoded_images_reported: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        request: readers.EncodedRequest,
    ) anyerror!readers.BatchResult = null,
    extract: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        request: extracting.Request,
    ) anyerror!extracting.Response = null,
    /// Returns the task-keyed /ai/v1/models JSON body for the embedded node.
    list_models_json: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
    ) anyerror![]u8 = null,
    /// The concrete provider applies hard request/media/decoder/model admission
    /// inside every model callback. Request and result allocations still use
    /// the bounded allocator supplied by this public boundary. Only the linked
    /// inference-node boundary may normally set this; arbitrary callbacks fail
    /// closed when a public invocation plan depends on this guarantee. Keep new
    /// boundary fields append-only so callback offsets remain stable.
    owns_invocation_admission: bool = false,
    generate_text_with_context: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        roles: []const []const u8,
        contents: []const []const u8,
        options: inference_types.GenerationOptions,
        context: RequestContext,
    ) anyerror![]u8 = null,
    generate_messages_with_context: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        messages: []const inference_types.ChatMessage,
        options: inference_types.GenerationOptions,
        context: RequestContext,
    ) anyerror![]u8 = null,
    generate_messages_with_attachments_with_context: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        messages: []const inference_types.ChatMessage,
        attachments: []const inference_work.Attachment,
        context: RequestContext,
    ) anyerror![]u8 = null,
    model_capabilities_with_context: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        task: inference_work.Task,
        context: RequestContext,
    ) anyerror!inference_work.InferenceCapabilities = null,
    transcribe_audio_with_context: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        request: transcribing.Request,
        context: RequestContext,
    ) anyerror!transcribing.Response = null,
    read_images_with_context: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        request: readers.Request,
        context: RequestContext,
    ) anyerror![]readers.Result = null,
    read_encoded_images_with_context: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        request: readers.EncodedRequest,
        context: RequestContext,
    ) anyerror![]readers.Result = null,
    read_encoded_images_reported_with_context: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        request: readers.EncodedRequest,
        context: RequestContext,
    ) anyerror!readers.BatchResult = null,
    extract_with_context: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        request: extracting.Request,
        context: RequestContext,
    ) anyerror!extracting.Response = null,
    /// Linked-process raw rasters stay borrowed for this synchronous call.
    /// Capability `borrowed_rasters` must be true before invoking it. Keep
    /// these fields append-only for provider boundary layout compatibility.
    read_raster_images_reported: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        request: readers.RasterRequest,
    ) anyerror!readers.BatchResult = null,
    read_raster_images_reported_with_context: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        request: readers.RasterRequest,
        context: RequestContext,
    ) anyerror!readers.BatchResult = null,
    embed_dense_rasters: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        model: []const u8,
        rasters: []const antfly_image.BorrowedRasterAttachment,
        context: EmbeddingRequestContext,
    ) anyerror![][]f32 = null,
    /// Dense and raster responses use the owned numeric-row ABI, not JSON.
    typed_dense_results: bool = false,
    /// Canonical generation request/response on the admitted runtime route.
    decide_json: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, ?RequestContext) anyerror![]u8 = null,

    generate_json: ?*const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        request_json: []const u8,
        context: ?RequestContext,
    ) anyerror![]u8 = null,

    document_json: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, bool, RequestContext) anyerror![]u8 = null,

    /// Context-aware image reads check the selected installation before dispatch.
    checks_reader_publication: bool = false,

    pub fn decideJson(self: AntflyProvider, alloc: std.mem.Allocator, body: []const u8, context: ?RequestContext) ![]u8 {
        const callback = self.decide_json orelse return error.UnsupportedDecisionProvider;
        return AntflyProviderBoundary.call("decide_json", self.boundary_dispatch, callback, .{ self.ptr, alloc, body, context });
    }

    pub fn generateJson(self: AntflyProvider, alloc: std.mem.Allocator, body: []const u8, context: ?RequestContext) ![]u8 {
        const callback = self.generate_json orelse return error.UnsupportedGeneratorProvider;
        return AntflyProviderBoundary.call("generate_json", self.boundary_dispatch, callback, .{ self.ptr, alloc, body, context });
    }
};

pub const ClassificationRequest = @import("antfly_inference_request_types").ClassificationRequest;
pub const ClassificationScore = @import("antfly_inference_request_types").ClassificationScore;

pub fn deinitRewrittenTexts(alloc: std.mem.Allocator, texts: []const []const u8) void {
    for (texts) |text| alloc.free(text);
    alloc.free(texts);
}

pub fn deinitClassificationScores(alloc: std.mem.Allocator, results: []const []const ClassificationScore) void {
    for (results) |row| {
        for (row) |score| alloc.free(score.label);
        alloc.free(row);
    }
    alloc.free(results);
}

/// The checked native boundary for every callback carried by AntflyProvider.
///
/// AntflyProvider crosses hidden static runtime units in the standalone build.
/// Consumers must invoke callbacks through this boundary so the owning unit can
/// validate method/signature/layout contracts and translate errors through the
/// stable status ABI. Keep this public and shared instead of defining
/// task-family-specific trampolines with independently drifting contracts.
pub const AntflyProviderBoundary = runtime_callback_abi.Boundary(AntflyProvider);

const BedrockCredentialPool = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    mutex: std.Io.Mutex = .init,
    by_region: @import("../common/string_pointer_map.zig").StringPointerMap(bedrock_provider.CredentialCache) = .empty,

    fn init(alloc: std.mem.Allocator, io: std.Io) BedrockCredentialPool {
        return .{ .alloc = alloc, .io = io };
    }

    fn cacheForRegion(self: *BedrockCredentialPool, region: []const u8) !*bedrock_provider.CredentialCache {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        if (self.by_region.get(region)) |cache| return cache;

        const owned_region = try self.alloc.dupe(u8, region);
        errdefer self.alloc.free(owned_region);
        const cache = try self.alloc.create(bedrock_provider.CredentialCache);
        errdefer self.alloc.destroy(cache);
        cache.* = .{};
        try self.by_region.put(self.alloc, owned_region, cache);
        return cache;
    }

    pub fn deinit(self: *BedrockCredentialPool) void {
        var iterator = self.by_region.iterator();
        while (iterator.next()) |entry| {
            entry.value.deinit(self.alloc);
            self.alloc.destroy(entry.value);
            self.alloc.free(entry.key);
        }
        self.by_region.deinit(self.alloc);
        self.* = undefined;
    }
};

/// Long-lived provider resources shared by independently constructed managed
/// embedders. API runtimes should own one of these for their full service
/// lifetime so request-scoped embedders reuse credentials and refresh work.
pub const ProviderRuntime = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    limits: *provider_limits.Registry = &provider_limits.process_registry,
    google_credentials: google_auth.CredentialManager,
    bedrock_credentials: BedrockCredentialPool,
    remote_capability_cache: remote_capabilities.Cache,
    http_mutex: std.atomic.Mutex = .unlocked,
    http_client: std.atomic.Value(?*httpx.Client) = .init(null),
    generation_http_client: std.atomic.Value(?*httpx.Client) = .init(null),
    asset_http_client: std.atomic.Value(?*httpx.Client) = .init(null),

    pub fn init(alloc: std.mem.Allocator, io: std.Io) ProviderRuntime {
        return .{
            .alloc = alloc,
            .io = io,
            .google_credentials = google_auth.CredentialManager.init(alloc, io),
            .bedrock_credentials = BedrockCredentialPool.init(alloc, io),
            .remote_capability_cache = remote_capabilities.Cache.init(alloc, io),
        };
    }

    pub fn bedrockCredentialsForRegion(self: *ProviderRuntime, region: []const u8) !*bedrock_provider.CredentialCache {
        return self.bedrock_credentials.cacheForRegion(region);
    }

    /// Lazily publish one service-scoped transport. Provider request objects
    /// retain per-request URLs, authentication, cancellation, and deadlines;
    /// the client owns only reusable DNS/TLS/connection state.
    pub fn httpClient(self: *ProviderRuntime) !*httpx.Client {
        return self.pooledHttpClient(&self.http_client, .{ .response_limit = remote_embedding_max_response_bytes, .io_timeout_ms = max_embedding_request_timeout_ms });
    }

    /// A client's response ceiling is a hard transport cap, even when a caller
    /// supplies a larger request limit. Generation therefore has its own
    /// reusable pool, while embedding retains its smaller family safeguards.
    pub fn generationHttpClient(self: *ProviderRuntime) !*httpx.Client {
        return self.pooledHttpClient(&self.generation_http_client, .{ .response_limit = httpx.types.default_max_body_size, .io_timeout_ms = 300_000, .cancel_on_shutdown = true });
    }

    /// Media/task adapters apply their own operation ceilings within this
    /// stable outer envelope. Keep large audio/read responses out of the
    /// smaller embedding and ordinary generation pools.
    pub fn assetHttpClient(self: *ProviderRuntime) !*httpx.Client {
        return self.pooledHttpClient(&self.asset_http_client, .{ .response_limit = 64 << 20, .io_timeout_ms = 300_000, .request_timeout_ms = 300_000, .cancel_on_shutdown = true });
    }

    const HttpPolicy = struct {
        response_limit: usize,
        io_timeout_ms: u64,
        request_timeout_ms: u64 = 0,
        cancel_on_shutdown: bool = false,
    };

    fn pooledHttpClient(self: *ProviderRuntime, slot: *std.atomic.Value(?*httpx.Client), policy: HttpPolicy) !*httpx.Client {
        if (slot.load(.acquire)) |client| return client;
        lockAtomic(&self.http_mutex);
        defer self.http_mutex.unlock();
        if (slot.load(.acquire)) |client| return client;
        const client = try self.alloc.create(httpx.Client);
        errdefer self.alloc.destroy(client);
        var timeouts = httpx.Timeouts.uniform(policy.io_timeout_ms);
        timeouts.request_ms = policy.request_timeout_ms;
        client.* = httpx.Client.initWithConfig(std.heap.smp_allocator, self.io, .{
            .keep_alive = true,
            .cookies_enabled = false,
            .max_response_size = policy.response_limit,
            .equivalent_route = try @import("../common/provider_transport_route.zig").configured(),
            .timeouts = timeouts,
            .cancel_in_flight_on_shutdown = policy.cancel_on_shutdown,
        });
        slot.store(client, .release);
        return client;
    }

    pub fn deinit(self: *ProviderRuntime) void {
        self.remote_capability_cache.deinit();
        inline for (.{ &self.asset_http_client, &self.generation_http_client, &self.http_client }) |slot| if (slot.swap(null, .acq_rel)) |client| {
            client.deinit();
            self.alloc.destroy(client);
        };
        self.bedrock_credentials.deinit();
        self.google_credentials.deinit();
        self.* = undefined;
    }
};

pub const InitOptions = struct {
    /// Borrowed by request-scoped entries, including dimension probes.
    /// The caller must keep it alive until the embedder is destroyed.
    admission_guard: ?provider_limits.AdmissionGuard = null,
    /// Used only while constructing the provider. Never retained by entries.
    setup_context: ?RequestContext = null,
    antfly_provider: ?AntflyProvider = null,
    /// Runtime-owned cache shared by distributed task adapters. Managed
    /// embedders borrow it; standalone callers retain an owned fallback.
    remote_capability_cache: ?*remote_capabilities.Cache = null,
    io: ?std.Io = null,
    /// Borrowed for the constructed embedder and its request-local overlays.
    provider_http: ?*httpx.Client = null,
    inference_connections: ?*const inference_config.Config.ConnectionsConfig = null,
    attribution_principal: ?[]const u8 = null,
    attribution_metadata_json: []const u8 = "",
    attribution_scope: ?inference_config.InferenceAttributionScope = null,
    enable_index_attribution: bool = false,
    /// Query planning can load several indexes before selecting a target.
    defer_attribution_denial: bool = false,
    /// The supplied I/O executor can run the provider request and its timeout
    /// watchdog concurrently. Keep this explicit: merely having an Io value
    /// does not imply concurrency (query probes often use the global
    /// single-threaded executor).
    bounded_http_request: bool = false,
    deadline_ns: ?u64 = null,
    cancellation: ?CancellationToken = null,
    progress: ?request_context.ProgressSink = null,
    secret_store: ?*common_secrets.FileStore = null,
    remote_content: ?*const scraping.RemoteContentConfig = null,
    inference_api_url: ?[]const u8 = null,
    inference_api_key: ?[]const u8 = null,
    source_table: []const u8 = "",
    /// Borrowed until the constructed ManagedEmbedder is deinitialized.
    request_id: []const u8 = "",
    /// Borrowed for the lifetime of the constructed ManagedEmbedder. Services
    /// should supply their runtime; standalone embedders retain an owned
    /// fallback for compatibility.
    provider_runtime: ?*ProviderRuntime = null,
    /// Bound on retrying a transient strict dimension probe (local-provider
    /// admission refusal, a model still loading, a remote rate limit)
    /// before giving up with `error.EmbeddingProbeUnavailable`. Null uses
    /// `default_probe_retry_budget_ns`. `0` disables retrying, not the
    /// probe: the single attempt keeps its normal deadline (the caller's
    /// deadline if set, otherwise the provider's default request timeout),
    /// and a transient failure on it fails immediately. A nonzero budget is
    /// one absolute deadline for the whole probe, first attempt included,
    /// intersected with the caller's deadline; keep it at least as long as
    /// one provider request.
    probe_retry_budget_ns: ?u64 = null,
};

/// Default budget for `InitOptions.probe_retry_budget_ns`. Table and index
/// creation probe the embedder right after `antfly inference pull`, when the
/// local `antfly` provider's model may not be admitted or finished loading
/// yet; that condition usually clears within tens of seconds.
pub const default_probe_retry_budget_ns: u64 = 45 * std.time.ns_per_s;

fn bindOwnedHttpIoIfNeeded(
    alloc: std.mem.Allocator,
    options: *InitOptions,
) !?*std.Io.Threaded {
    if (options.io != null) return null;
    const io_impl = try alloc.create(std.Io.Threaded);
    errdefer alloc.destroy(io_impl);
    // The caller allocator owns only this stable-lifetime shell. Threaded uses
    // its allocator from worker threads for futures, groups, and runtime
    // bookkeeping, so its internal allocator must be thread-safe regardless
    // of whether the public owner supplied an arena or another local allocator.
    io_impl.* = std.Io.Threaded.init(std.heap.smp_allocator, .{});
    options.io = io_impl.io();
    options.bounded_http_request = true;
    return io_impl;
}

fn deinitOwnedHttpIo(alloc: std.mem.Allocator, owned: ?*std.Io.Threaded) void {
    const io_impl = owned orelse return;
    io_impl.deinit();
    alloc.destroy(io_impl);
}

const DimensionProbeValidation = enum {
    strict,
    defer_probe,
};

pub const QueryTemplateError = error{
    PermanentPromptFailure,
    TransientPromptFailure,
};

const provider_limits = @import("../common/provider_limits.zig");
const default_pacing_burst: u32 = 1;
const max_embedding_request_timeout_ms: u64 = 30_000;
const max_embedding_index_sources: usize = 64;
const max_embedding_request_timeout_ns: u64 = max_embedding_request_timeout_ms * std.time.ns_per_ms;
const query_cache_secret_refresh_interval_ns: u64 = std.time.ns_per_s;
const dimension_probe_text = "antfly embedding dimension probe";

// Advance logical operation time in timeout regressions without sleeping
// through production-sized budgets. Test artifacts run cases serially; the
// atomic also lets a real HTTP listener advance time from its worker thread.
const TestClock = if (builtin.is_test) struct {
    var offset_ns: std.atomic.Value(u64) = .init(0);
} else struct {};

fn monotonicNowNs() u64 {
    var ts: std.posix.timespec = undefined;
    const now: u64 = switch (std.posix.errno(std.posix.system.clock_gettime(.MONOTONIC, &ts))) {
        .SUCCESS => @intCast(@as(i128, ts.sec) * std.time.ns_per_s + ts.nsec),
        else => 0,
    };
    return if (builtin.is_test) now +| TestClock.offset_ns.load(.monotonic) else now;
}

fn lockAtomic(mutex: *std.atomic.Mutex) void {
    platform_sync.lockYielding(mutex);
}

pub const ManagedEmbeddingEntry = struct {
    alloc: std.mem.Allocator,
    io: ?std.Io = null,
    discovery_context: ?RequestContext = null,
    bounded_http_request: bool = false,
    deadline_ns: ?u64 = null,
    cancellation: ?CancellationToken = null,
    progress: ?request_context.ProgressSink = null,
    index_name: []u8,
    embedding_name: []u8 = "",
    embedding_names: [][]u8 = &.{},
    /// Additional public index names that select this producer for query
    /// embedding. Artifact names remain separate so vector-space validation
    /// only reasons about durable artifact streams.
    lookup_aliases: [][]u8 = &.{},
    provider: ProviderKind,
    model: []u8,
    base_url: []u8,
    gateway_id: ?[]const u8 = null,
    source_table: []u8 = "",
    region: []u8 = "",
    project_id: []u8 = "",
    location: []u8 = "",
    credentials_path: []u8 = "",
    bedrock_request_format: bedrock_provider.RequestFormat = .auto,
    google_request_format: vertex_provider.RequestFormat = .predict,
    google_task_encoding: vertex_provider.TaskEncoding = .task_type,
    google_batch_size: ?u32 = null,
    input_type: []u8 = "",
    /// Advanced provider overrides. When omitted, Antfly derives these from
    /// whether it is embedding an indexed document or a search query.
    query_input_type: []u8 = "",
    document_input_type: []u8 = "",
    query_instruction: []u8 = "",
    model_identity: []u8 = "",
    planned_embedding_lease: ?inference_work.CapabilityLease = null,
    truncate: []u8 = "",
    /// Borrowed from the service ProviderRuntime, or from the owning
    /// ManagedEmbedder's standalone fallback. Service-scoped managers keep
    /// cloud credentials across request embedders and serialize refreshes.
    google_credentials: ?*google_auth.CredentialManager = null,
    bedrock_credentials: ?*bedrock_provider.CredentialCache = null,
    owns_bedrock_credentials: bool = false,
    api_key: ?common_secrets.SecretValue = null,
    auth_header_cache: common_secrets.BearerAuthHeaderCache = .{},
    secret_store: ?*common_secrets.FileStore = null,
    remote_content: ?*const scraping.RemoteContentConfig = null,
    /// Lifetime-owned by ManagedEmbedder and shared by all remote operations.
    /// Request-local overlays borrow this pointer, preserving connection/DNS/
    /// TLS state without moving client synchronization objects.
    shared_http_client: ?*httpx.Client = null,
    scoped_http: ?*ScopedEmbeddingHttp = null,
    attribution_denied: bool = false,
    provider_runtime: ?*ProviderRuntime = null,
    request_id: []const u8 = "",
    remote_query_workload: bool = false,
    retry_after_ms: ?*u64 = null,
    retry_not_before_ns: ?*u64 = null,
    dimensions: u32,
    sparse: bool = false,
    /// Configured `inputs`: replaces the model's discovered input types, for
    /// models whose capabilities Antfly cannot discover yet. Null means the
    /// capabilities come from the model.
    declared_inputs: ?embeddings_types.Inputs = null,
    requests_per_minute: u32 = 0,
    burst: u32 = default_pacing_burst,
    rate_limit: provider_limits.Policy = .{},
    quota: ?provider_limits.Handle = null,
    guarded_attempt: ?provider_limits.GuardedAttempt = null,
    antfly_provider: ?AntflyProvider = null,
    shared_remote_capability_cache: ?*remote_capabilities.Cache = null,
    remote_capability_cache: ?remote_capabilities.Cache = null,

    // Local providers have no HTTP attempt observer. Keep capability
    // discovery, sparse text and every dense input on the same grant, even
    // when the provider fails or returns owned vectors after withdrawal.
    fn callLocalEmbedding(
        self: *const ManagedEmbeddingEntry,
        comptime method: []const u8,
        dispatch: AntflyProviderBoundary.Dispatch,
        callback: anytype,
        args: anytype,
    ) @TypeOf(@call(.auto, callback, args)) {
        if (self.guarded_attempt) |attempt| try attempt.guard.revalidate();
        const result = AntflyProviderBoundary.call(method, dispatch, callback, args) catch |err| {
            if (self.guarded_attempt) |attempt| try attempt.guard.revalidate();
            if (comptime std.mem.startsWith(u8, method, "embed_")) return normalizeLocalEmbeddingError(err);
            return err;
        };
        // All provider callbacks allocate their responses with the second
        // argument. Transfer ownership to the caller only after revalidation.
        errdefer switch (@TypeOf(result)) {
            [][]f32 => db_embedder.freeDenseEmbeddingBatch(args[1], result),
            []db_embedder.SparseEmbedding => db_embedder.freeSparseEmbeddingBatch(args[1], result),
            inference_work.InferenceCapabilities => {},
            else => @compileError("define cleanup for this local embedding result"),
        };
        if (self.guarded_attempt) |attempt| try attempt.guard.revalidate();
        return result;
    }

    fn capabilityCache(self: *const ManagedEmbeddingEntry) ?*remote_capabilities.Cache {
        if (self.shared_remote_capability_cache) |cache| return cache;
        if (self.remote_capability_cache != null)
            return &@constCast(self).remote_capability_cache.?;
        return null;
    }

    fn requestOverlay(self: *const ManagedEmbeddingEntry, alloc: std.mem.Allocator) ManagedEmbeddingEntry {
        var overlay: ManagedEmbeddingEntry = undefined;
        inline for (@typeInfo(ManagedEmbeddingEntry).@"struct".field_names) |name| {
            // These caches may be changing under their owner locks. Even a
            // discarded bitwise copy would read concurrently mutated state.
            if (comptime std.mem.eql(u8, name, "auth_header_cache") or
                std.mem.eql(u8, name, "remote_capability_cache")) continue;
            @field(overlay, name) = @field(self.*, name);
        }
        // A request overlay may replace cancellation and credential caches,
        // but it must borrow the configured entry's synchronization owner.
        // Its authorization cache belongs to the request allocator and must
        // be deinitialized before that allocator's lifetime ends.
        overlay.shared_remote_capability_cache = self.capabilityCache();
        overlay.remote_capability_cache = null;
        overlay.alloc = alloc;
        overlay.owns_bedrock_credentials = false;
        overlay.auth_header_cache = .{};
        return overlay;
    }

    /// True when configuration declares image or audio inputs.
    fn declaresMedia(self: *const ManagedEmbeddingEntry) bool {
        return if (self.declared_inputs) |inputs| inputs.hasMedia() else false;
    }

    /// Whether media may be sent to this entry at all. Declared inputs
    /// decide when present. Otherwise an Antfly model is eligible and its
    /// capabilities, resolved per request, decide; Bedrock is eligible for
    /// the request formats that carry images; other adapters are text-only.
    fn mayEmbedMedia(self: *const ManagedEmbeddingEntry) bool {
        if (self.declared_inputs) |inputs| return inputs.hasMedia();
        return switch (self.provider) {
            .antfly => true,
            .bedrock => self.bedrock_request_format == .titan_multimodal or self.bedrock_request_format == .cohere_v4,
            else => false,
        };
    }

    fn httpClient(self: *const ManagedEmbeddingEntry, alloc: std.mem.Allocator, fallback: *?httpx.Client) !*httpx.Client {
        if (self.attribution_denied) return error.InferenceAttributionDenied;
        if (self.shared_http_client) |client| return client;
        if (self.provider_runtime) |runtime| return runtime.httpClient();
        // Direct unit construction remains supported; production constructors
        // always attach the lifetime client below.
        fallback.* = httpx.Client.initWithConfig(alloc, try embeddingHttpIo(self), try embeddingHttpClientConfig(self));
        return &fallback.*.?;
    }

    pub fn deinit(self: *ManagedEmbeddingEntry, alloc: std.mem.Allocator) void {
        std.debug.assert(self.alloc.ptr == alloc.ptr);
        if (self.remote_capability_cache) |*cache| cache.deinit();
        if (self.scoped_http) |http| http.deinit(alloc);
        if (self.quota) |*quota| quota.release();
        alloc.free(self.index_name);
        if (self.embedding_name.len > 0) alloc.free(self.embedding_name);
        for (self.embedding_names) |name| alloc.free(name);
        if (self.embedding_names.len > 0) alloc.free(self.embedding_names);
        for (self.lookup_aliases) |name| alloc.free(name);
        if (self.lookup_aliases.len > 0) alloc.free(self.lookup_aliases);
        alloc.free(self.model);
        alloc.free(self.base_url);
        if (self.gateway_id) |id| alloc.free(id);
        if (self.source_table.len > 0) alloc.free(self.source_table);
        if (self.region.len > 0) alloc.free(self.region);
        if (self.project_id.len > 0) alloc.free(self.project_id);
        if (self.location.len > 0) alloc.free(self.location);
        if (self.credentials_path.len > 0) alloc.free(self.credentials_path);
        if (self.input_type.len > 0) alloc.free(self.input_type);
        if (self.query_input_type.len > 0) alloc.free(self.query_input_type);
        if (self.document_input_type.len > 0) alloc.free(self.document_input_type);
        if (self.query_instruction.len > 0) alloc.free(self.query_instruction);
        if (self.model_identity.len > 0) alloc.free(self.model_identity);
        if (self.truncate.len > 0) alloc.free(self.truncate);
        if (self.owns_bedrock_credentials) {
            const cache = self.bedrock_credentials.?;
            cache.deinit(alloc);
            alloc.destroy(cache);
        }
        if (self.api_key) |*api_key| api_key.deinit(alloc);
        self.auth_header_cache.deinit(alloc);
        self.* = undefined;
    }
};

test "managed embedding request overlays borrow capability cache synchronization" {
    var entry = ManagedEmbeddingEntry{
        .alloc = std.testing.allocator,
        .index_name = @constCast("index"),
        .provider = .antfly,
        .model = @constCast("model"),
        .base_url = @constCast("http://inference.invalid"),
        .dimensions = 8,
        .remote_capability_cache = remote_capabilities.Cache.init(
            std.testing.allocator,
            std.Io.Threaded.global_single_threaded.io(),
        ),
    };
    defer entry.remote_capability_cache.?.deinit();

    const overlay = entry.requestOverlay(std.testing.allocator);
    try std.testing.expect(overlay.remote_capability_cache == null);
    try std.testing.expect(overlay.shared_remote_capability_cache.? == &entry.remote_capability_cache.?);
}

fn attachProviderQuota(entry: *ManagedEmbeddingEntry, options: InitOptions) !void {
    if (entry.antfly_provider != null) {
        if (entry.rate_limit.enabled()) return error.UnsupportedLocalRateLimit;
        return;
    }
    const registry = if (options.provider_runtime) |runtime| runtime.limits else &provider_limits.process_registry;
    entry.quota = try registry.acquire(.{ .endpoint = managedEmbeddingEndpointIdentity(entry), .operation = .embedding }, entry.rate_limit);
    if (entry.guarded_attempt) |*attempt| attempt.quota = entry.quota.?.limiter();
}

fn managedEmbeddingEndpointIdentity(entry: *const ManagedEmbeddingEntry) provider_limits.EndpointIdentity {
    return .{
        .provider = std.meta.stringToEnum(provider_limits.Provider, @tagName(entry.provider)).?,
        .endpoint = entry.base_url,
        .model = entry.model,
        .region = entry.region,
        .project = entry.project_id,
        .location = entry.location,
        .gateway_id = entry.gateway_id orelse "",
        .credentials = managedEmbeddingCredentialSourceIdentity(entry),
    };
}

fn managedEmbeddingCredentialSourceIdentity(
    entry: *const ManagedEmbeddingEntry,
) credential_source_identity.CredentialSourceIdentity {
    const Identity = credential_source_identity.CredentialSourceIdentity;
    return switch (entry.provider) {
        .cloudflare, .openai, .openrouter, .cohere, .gemini, .antfly => credential_source_identity.fromSecretValue(entry.api_key),
        .vertex => Identity.googleAdc(if (entry.credentials_path.len > 0) entry.credentials_path else null),
        // Managed Bedrock currently exposes the process-wide AWS default
        // chain. Profile and web-identity constructors live in the shared
        // identity type so future per-index sources cannot bypass these
        // execution/cache boundaries.
        .bedrock => Identity.awsDefaultChain(),
        .ollama => Identity.none(),
    };
}

fn managedEmbeddingEntriesEquivalentForLookup(
    lhs: *const ManagedEmbeddingEntry,
    rhs: *const ManagedEmbeddingEntry,
) bool {
    return managedEmbeddingEndpointIdentity(lhs).eql(managedEmbeddingEndpointIdentity(rhs)) and
        lhs.dimensions == rhs.dimensions and
        lhs.sparse == rhs.sparse and
        std.meta.eql(lhs.declared_inputs, rhs.declared_inputs) and
        std.meta.eql(lhs.rate_limit, rhs.rate_limit) and
        lhs.requests_per_minute == rhs.requests_per_minute and
        lhs.burst == rhs.burst and
        (lhs.antfly_provider != null) == (rhs.antfly_provider != null) and
        managedEmbeddingCredentialSourceIdentity(lhs).eql(managedEmbeddingCredentialSourceIdentity(rhs)) and
        std.mem.eql(u8, lhs.model, rhs.model) and
        std.mem.eql(u8, lhs.base_url, rhs.base_url) and
        std.mem.eql(u8, lhs.region, rhs.region) and
        std.mem.eql(u8, lhs.project_id, rhs.project_id) and
        std.mem.eql(u8, lhs.location, rhs.location) and
        lhs.bedrock_request_format == rhs.bedrock_request_format and
        lhs.google_request_format == rhs.google_request_format and
        lhs.google_task_encoding == rhs.google_task_encoding and
        lhs.google_batch_size == rhs.google_batch_size and
        std.mem.eql(u8, lhs.input_type, rhs.input_type) and
        std.mem.eql(u8, lhs.query_input_type, rhs.query_input_type) and
        std.mem.eql(u8, lhs.document_input_type, rhs.document_input_type) and
        std.mem.eql(u8, lhs.query_instruction, rhs.query_instruction) and
        std.mem.eql(u8, lhs.model_identity, rhs.model_identity) and
        std.mem.eql(u8, lhs.truncate, rhs.truncate);
}

/// Compare only durable vector-production semantics. Credentials, pacing, and
/// the concrete in-process provider are execution state owned by the managed
/// index and are intentionally absent from artifact provenance.
fn managedEmbeddingEntriesSemanticallyEquivalent(
    lhs: *const ManagedEmbeddingEntry,
    rhs: *const ManagedEmbeddingEntry,
) bool {
    return lhs.provider == rhs.provider and
        lhs.dimensions == rhs.dimensions and
        lhs.sparse == rhs.sparse and
        std.meta.eql(lhs.declared_inputs, rhs.declared_inputs) and
        std.mem.eql(u8, lhs.model, rhs.model) and
        std.mem.eql(u8, lhs.base_url, rhs.base_url) and
        std.mem.eql(u8, lhs.region, rhs.region) and
        std.mem.eql(u8, lhs.project_id, rhs.project_id) and
        std.mem.eql(u8, lhs.location, rhs.location) and
        lhs.bedrock_request_format == rhs.bedrock_request_format and
        lhs.google_request_format == rhs.google_request_format and
        lhs.google_task_encoding == rhs.google_task_encoding and
        std.mem.eql(u8, lhs.input_type, rhs.input_type) and
        std.mem.eql(u8, lhs.query_input_type, rhs.query_input_type) and
        std.mem.eql(u8, lhs.document_input_type, rhs.document_input_type) and
        std.mem.eql(u8, lhs.query_instruction, rhs.query_instruction) and
        std.mem.eql(u8, lhs.model_identity, rhs.model_identity) and
        std.mem.eql(u8, lhs.truncate, rhs.truncate);
}

const VectorSpaceMap = std.StringHashMapUnmanaged([]const u8);

fn collectEmbeddingVectorSpaces(value: std.json.Value, spaces: *VectorSpaceMap, alloc: std.mem.Allocator) !void {
    switch (value) {
        .object => |object| {
            if (object.get("enrichments")) |enrichments| {
                if (enrichments != .array) return error.InvalidManagedEmbeddingIndex;
                for (enrichments.array.items) |enrichment| {
                    if (enrichment != .object) return error.InvalidManagedEmbeddingIndex;
                    const kind = enrichment.object.get("kind") orelse continue;
                    if (kind != .string or !std.mem.eql(u8, kind.string, "embedding")) continue;
                    const name = enrichment.object.get("name") orelse return error.InvalidManagedEmbeddingIndex;
                    if (name != .string or name.string.len == 0) return error.InvalidManagedEmbeddingIndex;
                    const vector_space = if (enrichment.object.get("vector_space")) |space| blk: {
                        if (space != .string or space.string.len == 0) return error.InvalidManagedEmbeddingIndex;
                        break :blk space.string;
                    } else "";
                    const gop = try spaces.getOrPut(alloc, name.string);
                    if (gop.found_existing) {
                        if (!std.mem.eql(u8, gop.value_ptr.*, vector_space)) return error.InvalidManagedEmbeddingIndex;
                    } else {
                        gop.value_ptr.* = vector_space;
                    }
                }
            }
            var it = object.iterator();
            while (it.next()) |entry| {
                if (std.mem.eql(u8, entry.key_ptr.*, "enrichments") or index_metadata.isOpaqueEntry(entry.key_ptr.*)) continue;
                try collectEmbeddingVectorSpaces(entry.value_ptr.*, spaces, alloc);
            }
        },
        .array => |array| for (array.items) |item| try collectEmbeddingVectorSpaces(item, spaces, alloc),
        else => {},
    }
}

fn recordEntryVectorSpace(
    spaces: *const VectorSpaceMap,
    name: []const u8,
    explicit_space: *?[]const u8,
    has_implicit: *bool,
) !void {
    const vector_space: []const u8 = spaces.get(name) orelse &.{};
    if (vector_space.len == 0) {
        has_implicit.* = true;
    } else if (explicit_space.*) |expected| {
        if (!std.mem.eql(u8, expected, vector_space)) return error.InvalidManagedEmbeddingIndex;
    } else {
        explicit_space.* = vector_space;
    }
}

fn entryExplicitVectorSpace(entry: *const ManagedEmbeddingEntry, spaces: *const VectorSpaceMap) !?[]const u8 {
    var explicit_space: ?[]const u8 = null;
    var has_implicit = false;
    if (entry.embedding_name.len > 0) {
        try recordEntryVectorSpace(spaces, entry.embedding_name, &explicit_space, &has_implicit);
    }
    for (entry.embedding_names) |name| {
        try recordEntryVectorSpace(spaces, name, &explicit_space, &has_implicit);
    }
    if (has_implicit and explicit_space != null) return error.InvalidManagedEmbeddingIndex;
    return explicit_space;
}

fn validateEntryVectorSpaceMode(entry: *const ManagedEmbeddingEntry, spaces: *const VectorSpaceMap) !void {
    _ = try entryExplicitVectorSpace(entry, spaces);
}

fn validateManagedEmbeddingLookupName(
    alloc: std.mem.Allocator,
    names: *std.StringHashMapUnmanaged(*const ManagedEmbeddingEntry),
    vector_spaces: *const VectorSpaceMap,
    name: []const u8,
    entry: *const ManagedEmbeddingEntry,
) !void {
    const gop = try names.getOrPut(alloc, name);
    if (!gop.found_existing) {
        gop.value_ptr.* = entry;
        return;
    }
    // Dimensions and dense/sparse representation can never be overridden.
    if (gop.value_ptr.*.dimensions != entry.dimensions or gop.value_ptr.*.sparse != entry.sparse) {
        return error.InvalidManagedEmbeddingIndex;
    }
    // A stable vector_space is an explicit application assertion that otherwise
    // distinct producers emit compatible vectors. Without one, prove semantic
    // compatibility from the effective managed embedder configuration.
    if (vector_spaces.get(name)) |vector_space| {
        if (vector_space.len > 0) return;
    }
    // Artifact-backed multi-source indexes register one runtime entry for each
    // producer. Their shared query name is compatible when every producer's
    // durable artifact stream asserts the same explicit vector space.
    const existing_space = try entryExplicitVectorSpace(gop.value_ptr.*, vector_spaces);
    const candidate_space = try entryExplicitVectorSpace(entry, vector_spaces);
    if (existing_space) |expected| {
        if (candidate_space) |candidate| {
            if (std.mem.eql(u8, expected, candidate)) return;
        }
    }
    if (!managedEmbeddingEntriesEquivalentForLookup(gop.value_ptr.*, entry)) return error.InvalidManagedEmbeddingIndex;
}

fn validateManagedEmbeddingLookupNames(
    alloc: std.mem.Allocator,
    entries: []const ManagedEmbeddingEntry,
    vector_spaces: *const VectorSpaceMap,
) !void {
    var query_names = std.StringHashMapUnmanaged(*const ManagedEmbeddingEntry).empty;
    defer query_names.deinit(alloc);
    var artifact_names = std.StringHashMapUnmanaged(*const ManagedEmbeddingEntry).empty;
    defer artifact_names.deinit(alloc);

    for (entries) |*entry| {
        try validateEntryVectorSpaceMode(entry, vector_spaces);
        try validateManagedEmbeddingLookupName(alloc, &query_names, vector_spaces, entry.index_name, entry);
        if (entry.embedding_name.len > 0) try validateManagedEmbeddingLookupName(alloc, &artifact_names, vector_spaces, entry.embedding_name, entry);
        for (entry.embedding_names) |embedding_name| {
            try validateManagedEmbeddingLookupName(alloc, &artifact_names, vector_spaces, embedding_name, entry);
        }
        for (entry.lookup_aliases) |alias| {
            try validateManagedEmbeddingLookupName(alloc, &query_names, vector_spaces, alias, entry);
        }
    }
}

fn requestPacerScopeKeyAlloc(alloc: std.mem.Allocator, entry: *const ManagedEmbeddingEntry) ![]u8 {
    const key = (provider_limits.QuotaIdentity{ .endpoint = managedEmbeddingEndpointIdentity(entry), .operation = .embedding }).digest();
    return alloc.dupe(u8, &key);
}

pub fn testManagedEmbeddingCredentialSourceIdentities() !void {
    const alloc = std.testing.allocator;
    const base = ManagedEmbeddingEntry{
        .alloc = alloc,
        .index_name = @constCast("dense"),
        .provider = .vertex,
        .model = @constCast("gemini-embedding-001"),
        .base_url = @constCast("https://us-central1-aiplatform.googleapis.com/v1"),
        .project_id = @constCast("project-a"),
        .location = @constCast("us-central1"),
        .dimensions = 3072,
    };

    var vertex_default = base;
    var vertex_file_a = base;
    vertex_file_a.credentials_path = @constCast("credentials-a.json");
    var vertex_file_b = base;
    vertex_file_b.credentials_path = @constCast("credentials-b.json");
    try std.testing.expect(!managedEmbeddingEntriesEquivalentForLookup(&vertex_default, &vertex_file_a));
    try std.testing.expect(!managedEmbeddingEntriesEquivalentForLookup(&vertex_file_a, &vertex_file_b));

    var cohere_a = base;
    cohere_a.provider = .cohere;
    cohere_a.api_key = .{ .secret_ref = @constCast("cohere-a") };
    var cohere_b = cohere_a;
    cohere_b.api_key = .{ .secret_ref = @constCast("cohere-b") };
    try std.testing.expect(!managedEmbeddingEntriesEquivalentForLookup(&cohere_a, &cohere_b));

    var bedrock_a = base;
    bedrock_a.provider = .bedrock;
    bedrock_a.region = @constCast("us-east-1");
    var bedrock_b = bedrock_a;
    try std.testing.expect(managedEmbeddingEntriesEquivalentForLookup(&bedrock_a, &bedrock_b));
    try std.testing.expectEqual(
        credential_source_identity.CredentialSourceIdentity.Kind.aws_default_chain,
        managedEmbeddingCredentialSourceIdentity(&bedrock_a).kind,
    );

    const default_scope = try requestPacerScopeKeyAlloc(alloc, &vertex_default);
    defer alloc.free(default_scope);
    const file_scope = try requestPacerScopeKeyAlloc(alloc, &vertex_file_a);
    defer alloc.free(file_scope);
    try std.testing.expect(!std.mem.eql(u8, default_scope, file_scope));

    // These two scopes collided under delimiter-based concatenation because
    // the separator could be moved between adjacent user-controlled fields.
    var framed_a = base;
    framed_a.model = @constCast("alpha\x1fbeta");
    framed_a.project_id = @constCast("gamma");
    var framed_b = base;
    framed_b.model = @constCast("alpha");
    framed_b.project_id = @constCast("beta\x1fgamma");
    const framed_scope_a = try requestPacerScopeKeyAlloc(alloc, &framed_a);
    defer alloc.free(framed_scope_a);
    const framed_scope_b = try requestPacerScopeKeyAlloc(alloc, &framed_b);
    defer alloc.free(framed_scope_b);
    try std.testing.expect(!std.mem.eql(u8, framed_scope_a, framed_scope_b));
}

test "managed embedding execution identities include every credential source" {
    try testManagedEmbeddingCredentialSourceIdentities();
}

fn attachManagedGoogleCredentialManager(
    alloc: std.mem.Allocator,
    io: ?std.Io,
    entries: []ManagedEmbeddingEntry,
    provider_runtime: ?*ProviderRuntime,
) !?*google_auth.CredentialManager {
    var has_vertex = false;
    for (entries) |entry| {
        if (entry.provider == .vertex) {
            has_vertex = true;
            break;
        }
    }
    if (!has_vertex) return null;

    const owned_manager = if (provider_runtime == null)
        try alloc.create(google_auth.CredentialManager)
    else
        null;
    errdefer if (owned_manager) |manager| alloc.destroy(manager);
    if (owned_manager) |manager| {
        manager.* = google_auth.CredentialManager.init(
            alloc,
            io orelse std.Io.Threaded.global_single_threaded.io(),
        );
    }
    const manager = if (provider_runtime) |runtime|
        &runtime.google_credentials
    else
        owned_manager.?;
    for (entries) |*entry| {
        if (entry.provider == .vertex) entry.google_credentials = manager;
    }
    return owned_manager;
}

fn attachManagedBedrockCredentialCaches(
    alloc: std.mem.Allocator,
    entries: []ManagedEmbeddingEntry,
    provider_runtime: ?*ProviderRuntime,
) !void {
    for (entries) |*entry| {
        if (entry.provider != .bedrock) continue;
        if (provider_runtime) |runtime| {
            entry.bedrock_credentials = try runtime.bedrock_credentials.cacheForRegion(entry.region);
            continue;
        }

        const cache = try alloc.create(bedrock_provider.CredentialCache);
        cache.* = .{};
        entry.bedrock_credentials = cache;
        entry.owns_bedrock_credentials = true;
    }
}

pub const ManagedEmbedder = struct {
    retained_options: InitOptions = .{},
    retained_options_arena: ?std.heap.ArenaAllocator = null,
    alloc: std.mem.Allocator,
    entries: []ManagedEmbeddingEntry,
    /// Standalone owners without an injected runtime executor share one
    /// lifetime-owned concurrent service across every entry and invocation.
    /// The heap allocation keeps std.Io's self pointer stable if this aggregate
    /// is moved after construction.
    owned_http_io: ?*std.Io.Threaded = null,
    owned_http_client: ?*httpx.Client = null,
    owned_google_credentials: ?*google_auth.CredentialManager = null,

    pub fn initFromIndexesJson(alloc: std.mem.Allocator, indexes_json: []const u8) !ManagedEmbedder {
        return try initFromIndexesJsonWithOptions(alloc, indexes_json, .{});
    }

    pub fn initFromIndexesJsonWithAntflyProvider(
        alloc: std.mem.Allocator,
        indexes_json: []const u8,
        antfly_provider: ?AntflyProvider,
    ) !ManagedEmbedder {
        return try initFromIndexesJsonWithOptions(alloc, indexes_json, .{
            .antfly_provider = antfly_provider,
        });
    }

    pub fn initFromIndexesJsonWithOptions(alloc: std.mem.Allocator, indexes_json: []const u8, options: InitOptions) !ManagedEmbedder {
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{});
        defer parsed.deinit();
        return try initFromIndexValueObjectWithOptions(alloc, parsed.value, options);
    }

    pub fn initFromIndexValueObject(alloc: std.mem.Allocator, root: std.json.Value) !ManagedEmbedder {
        return try initFromIndexValueObjectWithOptions(alloc, root, .{});
    }

    pub fn initFromIndexValueObjectWithOptions(alloc: std.mem.Allocator, root: std.json.Value, options: InitOptions) !ManagedEmbedder {
        return try initFromIndexValueObjectWithOptionsAndKind(alloc, root, options, null);
    }

    pub fn initDenseFromIndexValueObjectWithOptions(alloc: std.mem.Allocator, root: std.json.Value, options: InitOptions) !ManagedEmbedder {
        return try initFromIndexValueObjectWithOptionsAndKind(alloc, root, options, false);
    }

    fn initFromIndexValueObjectWithOptionsAndKind(
        alloc: std.mem.Allocator,
        root: std.json.Value,
        supplied_options: InitOptions,
        sparse_kind: ?bool,
    ) !ManagedEmbedder {
        const object = switch (root) {
            .object => |object| object,
            else => return error.InvalidManagedEmbeddingIndex,
        };

        var options = supplied_options;
        const SetupCancellation = struct {
            original: ?CancellationToken,
            request: ?CancellationToken,
            fn cancelled(raw: *const anyopaque) bool {
                const value: *const @This() = @ptrCast(@alignCast(raw));
                if (value.original) |token| if (token.isCancelled()) return true;
                return if (value.request) |token| token.isCancelled() else false;
            }
        };
        const setup_cancel = SetupCancellation{
            .original = supplied_options.cancellation,
            .request = if (options.setup_context) |control| control.cancellation else null,
        };
        if (options.setup_context) |control| {
            try control.check();
            if (control.deadline_ns) |deadline| options.deadline_ns = @min(deadline, options.deadline_ns orelse deadline);
            options.cancellation = .{ .ptr = &setup_cancel, .is_cancelled_fn = SetupCancellation.cancelled };
        }
        const owned_http_io = try bindOwnedHttpIoIfNeeded(alloc, &options);
        errdefer deinitOwnedHttpIo(alloc, owned_http_io);

        var entries = std.ArrayListUnmanaged(ManagedEmbeddingEntry).empty;
        errdefer {
            for (entries.items) |*entry| entry.deinit(alloc);
            entries.deinit(alloc);
        }

        var it = object.iterator();
        while (it.next()) |entry| {
            if (options.setup_context) |control| try control.check();
            if (index_metadata.isOpaqueEntry(entry.key_ptr.*)) continue;
            var managed = try parseManagedEmbeddingEntry(alloc, entry.key_ptr.*, entry.value_ptr.*, options, sparse_kind) orelse continue;
            entries.append(alloc, managed) catch |err| {
                managed.deinit(alloc);
                return err;
            };
        }
        try validateAllEmbeddingEnrichmentProducers(alloc, root, options, entries.items, sparse_kind);
        try addArtifactBackedManagedEmbeddingEntries(alloc, root, options, &entries, sparse_kind);
        var vector_spaces = VectorSpaceMap.empty;
        defer vector_spaces.deinit(alloc);
        try collectEmbeddingVectorSpaces(root, &vector_spaces, alloc);
        try validateManagedEmbeddingLookupNames(alloc, entries.items, &vector_spaces);

        for (entries.items) |*entry| {
            if (options.setup_context) |control| try control.check();
            try attachProviderQuota(entry, options);
        }

        const owned_google_credentials = try attachManagedGoogleCredentialManager(
            alloc,
            options.io,
            entries.items,
            options.provider_runtime,
        );
        errdefer if (owned_google_credentials) |manager| {
            manager.deinit();
            alloc.destroy(manager);
        };
        try attachManagedBedrockCredentialCaches(
            alloc,
            entries.items,
            options.provider_runtime,
        );

        const owned_entries = try entries.toOwnedSlice(alloc);
        entries = .empty;
        errdefer {
            for (owned_entries) |*entry| entry.deinit(alloc);
            alloc.free(owned_entries);
        }
        for (owned_entries) |*entry| {
            if (entry.antfly_provider == null) entry.provider_runtime = options.provider_runtime;
        }
        const owned_http_client = if (options.provider_runtime == null and options.provider_http == null)
            try createManagedEmbeddingHttpClient(alloc, owned_entries)
        else
            null;
        errdefer deinitManagedEmbeddingHttpClient(alloc, owned_http_client);
        if (owned_http_client) |client| for (owned_entries) |*entry| {
            if (entry.antfly_provider == null and entry.shared_http_client == null) entry.shared_http_client = client;
        };
        if (options.setup_context) |control| try control.check();
        for (owned_entries) |*entry| {
            entry.deadline_ns = supplied_options.deadline_ns;
            entry.cancellation = supplied_options.cancellation;
        }
        var options_arena = std.heap.ArenaAllocator.init(alloc);
        errdefer options_arena.deinit();
        var retained_options = supplied_options;
        retained_options.io = options.io;
        retained_options.bounded_http_request = options.bounded_http_request;
        retained_options.setup_context = null;
        retained_options.deadline_ns = null;
        retained_options.cancellation = null;
        retained_options.progress = null;
        retained_options.request_id = "";
        if (supplied_options.attribution_principal) |principal| retained_options.attribution_principal = try options_arena.allocator().dupe(u8, principal);
        retained_options.source_table = try options_arena.allocator().dupe(u8, supplied_options.source_table);
        if (supplied_options.inference_api_url) |value| retained_options.inference_api_url = try options_arena.allocator().dupe(u8, value);
        if (supplied_options.inference_api_key) |value| retained_options.inference_api_key = try options_arena.allocator().dupe(u8, value);
        return .{
            .retained_options = retained_options,
            .retained_options_arena = options_arena,
            .alloc = alloc,
            .entries = owned_entries,
            .owned_http_io = owned_http_io,
            .owned_http_client = owned_http_client,
            .owned_google_credentials = owned_google_credentials,
        };
    }

    pub fn deinit(self: *ManagedEmbedder) void {
        if (self.retained_options_arena) |*arena| arena.deinit();
        for (self.entries) |*entry| entry.deinit(self.alloc);
        self.alloc.free(self.entries);
        deinitManagedEmbeddingHttpClient(self.alloc, self.owned_http_client);
        if (self.owned_google_credentials) |manager| {
            manager.deinit();
            self.alloc.destroy(manager);
        }
        // Every managed provider resource borrows this executor; tear it down
        // only after clients and credential managers have stopped using it.
        deinitOwnedHttpIo(self.alloc, self.owned_http_io);
        self.* = undefined;
    }

    pub fn hasEntries(self: ManagedEmbedder) bool {
        return self.entries.len > 0;
    }

    /// Native task adapters retain the runtime's complete envelope while using
    /// the same credential source and embedding quota as typed vector calls.
    /// The observer borrows this embedder and must not outlive it.
    pub const NativeRequestControls = struct {
        endpoint: []const u8,
        authorization: ?[]u8,
        attempt_observer: ?httpx.AttemptObserver,
    };

    pub fn nativeRequestControls(self: *ManagedEmbedder, alloc: std.mem.Allocator, name: []const u8) !NativeRequestControls {
        const entry = self.findArtifactEntry(name) orelse return error.EmbeddingIndexNotFound;
        if (entry.provider != .antfly) return error.UnsupportedEmbeddingProvider;
        const authorization = if (entry.api_key) |*key| try optionalBearerAuthHeaderOwned(@constCast(entry), alloc, key) else null;
        return .{
            .endpoint = entry.base_url,
            .authorization = authorization,
            .attempt_observer = embeddingAttemptObserver(entry),
        };
    }

    pub fn hasDenseEntries(self: ManagedEmbedder) bool {
        for (self.entries) |entry| {
            if (!entry.sparse) return true;
        }
        return false;
    }

    pub fn hasSparseEntries(self: ManagedEmbedder) bool {
        for (self.entries) |entry| {
            if (entry.sparse) return true;
        }
        return false;
    }

    fn cloneDenseForIndexes(raw: *anyopaque, alloc: std.mem.Allocator, indexes: []const u8, control: RequestContext) !db_embedder.DenseEmbedder {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(raw));
        var options = self.retained_options;
        options.setup_context = control;
        return (try createDenseEmbedderWithOptions(alloc, indexes, options)) orelse error.ReembedUnavailable;
    }

    pub fn denseInterface(self: *ManagedEmbedder) db_embedder.DenseEmbedder {
        return .{
            .ptr = self,
            .clone_for_indexes_fn = cloneDenseForIndexes,
            .dense_embed_fn = embedDense,
            .computation_namespace_fn = documentComputationNamespace,
            .dense_embed_batch_fn = embedDenseBatch,
            .dense_embed_batch_planned_fn = embedDenseBatchPlanned,
            .dense_embed_parts_fn = embedDenseParts,
            .dense_embed_parts_planned_fn = embedDensePartsPlanned,
            .text_parts_equivalent_fn = textPartsEquivalent,
            .dense_embed_part_items_fn = embedDensePartItems,
            .dense_embed_raster_items_fn = embedDenseRasterItems,
            .dense_embed_part_items_with_context_fn = embedDensePartItemsWithContext,
            .dense_embed_part_items_planned_fn = embedDensePartItemsPlanned,
            .resolve_part_lease_fn = resolveDensePartLease,
            .resolve_media_part_lease_fn = resolveDenseMediaPartLease,
            .part_batch_limit_fn = densePartBatchLimit,
            .capabilities_with_context_fn = denseCapabilitiesWithContext,
            .dense_embed_raster_items_with_context_fn = embedDenseRasterItemsWithContext,
            .dense_embed_with_context_fn = embedDenseWithContext,
            .dense_embed_batch_with_context_fn = embedDenseBatchWithContext,
            .dense_batch_concurrency = 4,
            .dense_embed_parts_with_context_fn = embedDensePartsWithContext,
            .media_part_limit_fn = denseMediaPartLimit,
            .capabilities_fn = denseCapabilities,
            .part_invocation_memory_fn = densePartInvocationMemory,
            .deinit_fn = deinitDenseEmbedder,
            .set_cancellation_fn = setEmbedderCancellation,
            .set_progress_fn = setEmbedderProgress,
            .cache_revision_fn = cacheRevision,
            .cache_revision_from_model_fn = cacheRevisionFromModel,
            .recovery_identity_fn = recoveryIdentity,
            .foreground_bounded = self.denseForegroundBounded(),
        };
    }

    pub fn sparseInterface(self: *ManagedEmbedder) db_embedder.SparseEmbedder {
        return .{
            .ptr = self,
            .sparse_embed_fn = embedSparse,
            .sparse_embed_batch_fn = embedSparseBatch,
            .sparse_embed_with_context_fn = embedSparseWithContext,
            .sparse_embed_batch_with_context_fn = embedSparseBatchWithContext,
            .resolve_generation_fn = resolveSparseGeneration,
            .sparse_embed_batch_planned_fn = embedSparseBatchPlanned,
            .deinit_fn = deinitSparseEmbedder,
            .set_cancellation_fn = setEmbedderCancellation,
            .set_progress_fn = setEmbedderProgress,
            .cache_revision_fn = sparseCacheRevision,
            .cache_revision_with_context_fn = sparseCacheRevisionWithContext,
            .recovery_identity_fn = recoveryIdentity,
            .foreground_bounded = self.sparseForegroundBounded(),
        };
    }

    fn denseForegroundBounded(self: *const ManagedEmbedder) bool {
        for (self.entries) |*entry| {
            if (entry.sparse) continue;
            if (!entryForegroundBounded(entry, false)) return false;
        }
        return true;
    }

    fn sparseForegroundBounded(self: *const ManagedEmbedder) bool {
        for (self.entries) |*entry| {
            if (!entry.sparse) continue;
            if (!entryForegroundBounded(entry, true)) return false;
        }
        return true;
    }

    pub fn createDenseEmbedder(alloc: std.mem.Allocator, indexes_json: []const u8) !?db_embedder.DenseEmbedder {
        return try createDenseEmbedderWithAntflyProvider(alloc, indexes_json, null);
    }

    pub fn createDenseEmbedderWithAntflyProvider(
        alloc: std.mem.Allocator,
        indexes_json: []const u8,
        antfly_provider: ?AntflyProvider,
    ) !?db_embedder.DenseEmbedder {
        return try createDenseEmbedderWithOptions(alloc, indexes_json, .{ .antfly_provider = antfly_provider });
    }

    pub fn createDenseEmbedderWithOptions(
        alloc: std.mem.Allocator,
        indexes_json: []const u8,
        options: InitOptions,
    ) !?db_embedder.DenseEmbedder {
        if (options.setup_context) |control| try control.check();
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{});
        defer parsed.deinit();
        if (options.setup_context) |control| try control.check();
        return try createDenseEmbedderFromIndexValueWithOptions(alloc, parsed.value, options);
    }

    pub fn createDenseEmbedderFromIndexValueWithOptions(
        alloc: std.mem.Allocator,
        root: std.json.Value,
        options: InitOptions,
    ) !?db_embedder.DenseEmbedder {
        const owned = try alloc.create(ManagedEmbedder);
        errdefer alloc.destroy(owned);
        owned.* = try initFromIndexValueObjectWithOptionsAndKind(alloc, root, options, false);
        if (!owned.hasDenseEntries()) {
            owned.deinit();
            alloc.destroy(owned);
            return null;
        }
        return owned.denseInterface();
    }

    pub fn createSparseEmbedder(alloc: std.mem.Allocator, indexes_json: []const u8) !?db_embedder.SparseEmbedder {
        return try createSparseEmbedderWithAntflyProvider(alloc, indexes_json, null);
    }

    pub fn createSparseEmbedderWithAntflyProvider(
        alloc: std.mem.Allocator,
        indexes_json: []const u8,
        antfly_provider: ?AntflyProvider,
    ) !?db_embedder.SparseEmbedder {
        return try createSparseEmbedderWithOptions(alloc, indexes_json, .{ .antfly_provider = antfly_provider });
    }

    pub fn createSparseEmbedderWithOptions(
        alloc: std.mem.Allocator,
        indexes_json: []const u8,
        options: InitOptions,
    ) !?db_embedder.SparseEmbedder {
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{});
        defer parsed.deinit();
        return try createSparseEmbedderFromIndexValueWithOptions(alloc, parsed.value, options);
    }

    pub fn createSparseEmbedderFromIndexValueWithOptions(
        alloc: std.mem.Allocator,
        root: std.json.Value,
        options: InitOptions,
    ) !?db_embedder.SparseEmbedder {
        const owned = try alloc.create(ManagedEmbedder);
        errdefer alloc.destroy(owned);
        owned.* = try initFromIndexValueObjectWithOptionsAndKind(alloc, root, options, true);
        if (!owned.hasSparseEntries()) {
            owned.deinit();
            alloc.destroy(owned);
            return null;
        }
        return owned.sparseInterface();
    }

    pub fn embedQuery(self: *const ManagedEmbedder, alloc: std.mem.Allocator, index_name: []const u8, text: []const u8) ![]f32 {
        const entry = self.findQueryEntry(index_name) orelse return error.EmbeddingIndexNotFound;
        return try embedWithEntryForTask(alloc, entry, text, entry.dimensions, .retrieval_query);
    }

    /// Role-aware query batching uses the same provider limits, instructions,
    /// retry policy and admission as scalar query embeddings.
    pub fn embedQueries(self: *const ManagedEmbedder, alloc: std.mem.Allocator, index_name: []const u8, texts: []const []const u8) ![]const []const f32 {
        const entry = self.findQueryEntry(index_name) orelse return error.EmbeddingIndexNotFound;
        return embedBatchWithEntryForTask(alloc, entry, texts, entry.dimensions, .retrieval_query);
    }

    pub fn embedQueryWithCancellation(
        self: *const ManagedEmbedder,
        alloc: std.mem.Allocator,
        index_name: []const u8,
        text: []const u8,
        cancellation: CancellationToken,
    ) ![]f32 {
        const configured_entry = self.findQueryEntry(index_name) orelse return error.EmbeddingIndexNotFound;
        var request_entry = configured_entry.requestOverlay(alloc);
        defer request_entry.auth_header_cache.deinit(alloc);
        request_entry.cancellation = cancellation;
        return try embedWithEntryForTask(alloc, &request_entry, text, request_entry.dimensions, .retrieval_query);
    }

    pub fn prepareQueryEmbedding(
        self: *const ManagedEmbedder,
        alloc: std.mem.Allocator,
        index_name: []const u8,
        deadline_ns: u64,
        cancellation: ?CancellationToken,
        request_id: []const u8,
        retry_not_before_ns: ?*u64,
    ) !PreparedQueryEmbedding {
        return self.prepareQueryEmbeddingWithPlacement(alloc, index_name, deadline_ns, cancellation, request_id, retry_not_before_ns, .generic, null);
    }

    pub fn prepareQueryEmbeddingForInvocation(
        self: *const ManagedEmbedder,
        alloc: std.mem.Allocator,
        index_name: []const u8,
        deadline_ns: u64,
        cancellation: ?CancellationToken,
        request_id: []const u8,
        retry_not_before_ns: ?*u64,
        uses_template: bool,
    ) !PreparedQueryEmbedding {
        return self.prepareAdmittedQueryEmbedding(alloc, index_name, deadline_ns, cancellation, request_id, retry_not_before_ns, uses_template, null);
    }

    /// Shared provider configurations outlive individual callers. Install
    /// their read grant only on the overlay, before capability discovery.
    pub fn prepareAdmittedQueryEmbedding(
        self: *const ManagedEmbedder,
        alloc: std.mem.Allocator,
        index_name: []const u8,
        deadline_ns: u64,
        cancellation: ?CancellationToken,
        request_id: []const u8,
        retry_not_before_ns: ?*u64,
        uses_template: bool,
        admission: ?provider_limits.AdmissionGuard,
    ) !PreparedQueryEmbedding {
        return self.prepareQueryEmbeddingWithPlacement(alloc, index_name, deadline_ns, cancellation, request_id, retry_not_before_ns, if (uses_template) .after_render else .text, admission);
    }

    fn prepareQueryEmbeddingWithPlacement(
        self: *const ManagedEmbedder,
        alloc: std.mem.Allocator,
        index_name: []const u8,
        deadline_ns: u64,
        cancellation: ?CancellationToken,
        request_id: []const u8,
        retry_not_before_ns: ?*u64,
        placement: enum { generic, text, after_render },
        admission: ?provider_limits.AdmissionGuard,
    ) !PreparedQueryEmbedding {
        const configured = self.findQueryEntry(index_name) orelse return error.EmbeddingIndexNotFound;
        if (configured.attribution_denied) return error.InferenceAttributionDenied;
        var entry = configured.requestOverlay(alloc);
        errdefer entry.auth_header_cache.deinit(alloc);
        if (admission) |grant| {
            if (entry.guarded_attempt) |bound| {
                if (bound.guard.ptr != grant.ptr or bound.guard.check != grant.check) return error.Forbidden;
            } else {
                entry.guarded_attempt = .{ .guard = grant, .quota = if (entry.quota) |quota| quota.limiter() else null };
            }
            try grant.revalidate();
        }
        entry.deadline_ns = deadline_ns;
        if (cancellation) |token| entry.cancellation = token;
        entry.request_id = request_id;
        entry.retry_not_before_ns = retry_not_before_ns;
        entry.remote_query_workload = isAntflyProvider(entry.provider) and entry.antfly_provider == null;
        // A template may produce media. Its invocation chooses placement after
        // rendering, and its result is not published in the text query cache.
        if (placement != .after_render) {
            const shape: ?remote_capabilities.DiscoveryShape = if (placement == .text) .{ .items = 1, .modalities = .{ .text = true }, .output_tokens = 0 } else null;
            if (try prepareRemoteQueryEmbedding(alloc, &entry, shape)) |lease| entry.planned_embedding_lease = lease;
        }
        return .{ .entry = entry };
    }

    pub const PreparedQueryEmbedding = struct {
        entry: ManagedEmbeddingEntry,

        pub fn deinit(self: *PreparedQueryEmbedding, alloc: std.mem.Allocator) void {
            self.entry.auth_header_cache.deinit(alloc);
        }

        pub fn cacheHasFixedExpiration(self: *const PreparedQueryEmbedding) bool {
            if (!self.entry.remote_query_workload) return false;
            const lease = self.entry.planned_embedding_lease orelse return true;
            const caps = lease.capabilities orelse return true;
            return !caps.model_revision_pinning or caps.model_revision == null;
        }

        pub fn cacheKey(self: *const PreparedQueryEmbedding, domain: QueryCacheSecurityDomain, scope: []const u8, text: []const u8) ![32]u8 {
            const base = try queryCacheKeyForEntry(&self.entry, domain, scope, text);
            if (!self.entry.remote_query_workload) return base;
            const lease = self.entry.planned_embedding_lease orelse return error.QueryEmbeddingNotCacheable;
            const routing_scope = lease.scope_digest orelse return error.QueryEmbeddingNotCacheable;
            var hash = std.crypto.hash.sha2.Sha256.init(.{});
            hash.update(&base);
            // An alias without a published revision uses the same bounded
            // cache contract as an unversioned embedding endpoint. Keep that
            // namespace distinct from every advertised physical revision.
            hash.update(&routing_scope);
            // A successful legacy lookup can establish the route without
            // a catalog. Bound reuse by the same absolute TTL as aliases.
            // An absent plan or an unknown scope is still uncacheable.
            const caps = lease.capabilities orelse {
                if (lease.routing_token != null or lease.descriptor_revision != null) return error.QueryEmbeddingNotCacheable;
                hash.update(&.{2});
                return hash.finalResult();
            };
            if (!self.cacheHasFixedExpiration()) {
                hash.update(&.{1});
                hash.update(&caps.model_revision.?);
            } else {
                hash.update(&.{0});
                if (caps.observed_model_revision orelse caps.model_revision) |seen| hashQueryCacheField(&hash, &seen);
                if (lease.descriptor_revision) |descriptor| hash.update(descriptor.slice());
            }
            return hash.finalResult();
        }

        pub fn embed(self: *const PreparedQueryEmbedding, alloc: std.mem.Allocator, text: []const u8, embedding_template: ?[]const u8) ![]f32 {
            if (embedding_template) |value| return embedQueryTemplateForEntry(alloc, &self.entry, text, value);
            return embedWithEntryForTask(alloc, &self.entry, text, self.entry.dimensions, .retrieval_query);
        }
        pub fn embedWithRetryHint(self: *const PreparedQueryEmbedding, alloc: std.mem.Allocator, text: []const u8, embedding_template: ?[]const u8, retry_not_before_ns: ?*u64) ![]f32 {
            var prepared = self.*;
            prepared.entry.retry_not_before_ns = retry_not_before_ns;
            return prepared.embed(alloc, text, embedding_template);
        }
    };

    /// Digest the effective dense-text embedding operation. Table and index
    /// names are intentionally excluded so equivalent configurations share
    /// results; the server-derived scope prevents cross-principal reuse.
    pub fn queryCacheKey(
        self: *const ManagedEmbedder,
        index_name: []const u8,
        security_domain: QueryCacheSecurityDomain,
        security_scope: []const u8,
        text: []const u8,
    ) ![32]u8 {
        const entry = self.findQueryEntry(index_name) orelse return error.EmbeddingIndexNotFound;
        return queryCacheKeyForEntry(entry, security_domain, security_scope, text);
    }

    fn queryCacheKeyForEntry(entry: *const ManagedEmbeddingEntry, security_domain: QueryCacheSecurityDomain, security_scope: []const u8, text: []const u8) ![32]u8 {
        if (entry.sparse or entry.declaresMedia() or entry.scoped_http != null) return error.QueryEmbeddingNotCacheable;
        const endpoint = managedEmbeddingEndpointIdentity(entry);
        // Only effective file-backed credentials depend on this store. Other
        // credential sources must neither refresh it nor invalidate on rotation.
        const secret_store = if (endpoint.credentials.kind == .secret_ref)
            entry.secret_store
        else
            null;
        if (secret_store) |store| {
            _ = try store.refreshIfChangedThrottled(query_cache_secret_refresh_interval_ns);
        }

        var hasher = std.crypto.hash.sha2.Sha256.init(.{});
        hashQueryCacheField(&hasher, "antfly-query-embedding-v3");
        hashQueryCacheField(&hasher, @tagName(security_domain));
        hashQueryCacheField(&hasher, security_scope);
        endpoint.updateHash(&hasher);
        hashQueryCacheField(&hasher, @tagName(entry.bedrock_request_format));
        hashQueryCacheField(&hasher, @tagName(entry.google_request_format));
        hashQueryCacheField(&hasher, @tagName(entry.google_task_encoding));
        hashQueryCacheField(&hasher, entry.input_type);
        hashQueryCacheField(&hasher, entry.query_input_type);
        hashQueryCacheField(&hasher, entry.document_input_type);
        hashQueryCacheField(&hasher, entry.query_instruction);
        hashQueryCacheField(&hasher, entry.model_identity);
        hashQueryCacheField(&hasher, EmbeddingTaskType.retrieval_query.canonical());
        hashQueryCacheField(&hasher, entry.truncate);
        hashQueryCacheU64(&hasher, entry.dimensions);
        hashQueryCacheU64(&hasher, if (secret_store) |store| store.generationFast() else 0);
        hashQueryCacheField(&hasher, text);
        var digest: [32]u8 = undefined;
        hasher.final(&digest);
        return digest;
    }

    pub fn embedQueryWithTemplate(
        self: *const ManagedEmbedder,
        alloc: std.mem.Allocator,
        index_name: []const u8,
        text: []const u8,
        embedding_template: []const u8,
    ) ![]f32 {
        const entry = self.findQueryEntry(index_name) orelse return error.EmbeddingIndexNotFound;
        return embedQueryTemplateForEntry(alloc, entry, text, embedding_template);
    }

    fn embedQueryTemplateForEntry(alloc: std.mem.Allocator, entry: *const ManagedEmbeddingEntry, text: []const u8, embedding_template: []const u8) ![]f32 {
        const rendered = try renderQueryTemplateWithEntry(alloc, embedding_template, text, entry);
        defer alloc.free(rendered);
        try ensureEntryDeadline(entry);
        try validateRenderedTemplate(alloc, rendered);
        const parts = try template_mod.textToParts(alloc, rendered);
        defer template_mod.freeContentParts(alloc, parts);
        return embedWithEntryPartsForTask(alloc, entry, parts, entry.dimensions, .retrieval_query) catch |err| return err;
    }

    pub fn embedQueryWithTemplateAndCancellation(
        self: *const ManagedEmbedder,
        alloc: std.mem.Allocator,
        index_name: []const u8,
        text: []const u8,
        embedding_template: []const u8,
        cancellation: CancellationToken,
    ) ![]f32 {
        const configured_entry = self.findQueryEntry(index_name) orelse return error.EmbeddingIndexNotFound;
        var request_entry = configured_entry.requestOverlay(alloc);
        defer request_entry.auth_header_cache.deinit(alloc);
        request_entry.cancellation = cancellation;
        return embedQueryTemplateForEntry(alloc, &request_entry, text, embedding_template);
    }

    pub fn isSparseQueryIndex(self: *const ManagedEmbedder, name: []const u8) bool {
        const entry = self.findQueryEntry(name) orelse return false;
        return entry.sparse;
    }

    pub fn embedSparseQuery(self: *const ManagedEmbedder, alloc: std.mem.Allocator, name: []const u8, text: []const u8, template: ?[]const u8, deadline: u64, cancellation: ?CancellationToken, request_id: []const u8, retry_hint: ?*u64) !db_embedder.SparseEmbedding {
        var prepared = try self.prepareQueryEmbeddingForInvocation(alloc, name, deadline, cancellation, request_id, retry_hint, template != null);
        defer prepared.deinit(alloc);
        const entry = &prepared.entry;
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        const input = if (template) |pattern| input: {
            const rendered = try renderQueryTemplateWithEntry(scratch.allocator(), pattern, text, entry);
            try validateRenderedTemplate(scratch.allocator(), rendered);
            const parts = try template_mod.textToParts(scratch.allocator(), rendered);
            if (parts.len != 1 or parts[0] != .text) return error.UnsupportedQueryRequest;
            break :input parts[0].text;
        } else text;
        return withQueryEmbeddingRetry(db_embedder.SparseEmbedding, alloc, entry, embedSparseWithEntryForTask, .{ input, EmbeddingTaskType.retrieval_query }, .retrieval_query, textWindowPlacement(1));
    }

    fn findQueryEntry(self: *const ManagedEmbedder, index_name: []const u8) ?*const ManagedEmbeddingEntry {
        // Query names have a global precedence order. In particular, a public
        // index alias must not lose to an unrelated artifact whose producer
        // happened to be registered earlier in the catalog.
        for (self.entries) |*entry| {
            if (std.mem.eql(u8, entry.index_name, index_name)) return entry;
        }
        for (self.entries) |*entry| {
            for (entry.lookup_aliases) |alias| {
                if (std.mem.eql(u8, alias, index_name)) return entry;
            }
        }
        for (self.entries) |*entry| {
            if (entry.embedding_name.len > 0 and std.mem.eql(u8, entry.embedding_name, index_name)) return entry;
            for (entry.embedding_names) |embedding_name| {
                if (std.mem.eql(u8, embedding_name, index_name)) return entry;
            }
        }
        return null;
    }

    fn findArtifactEntry(self: *const ManagedEmbedder, embedding_name: []const u8) ?*const ManagedEmbeddingEntry {
        // Artifact production has a distinct namespace from public index query
        // lookup. Prefer an explicitly registered artifact producer even when
        // an unrelated public index happens to have the same name.
        for (self.entries) |*entry| {
            if (entry.embedding_name.len > 0 and std.mem.eql(u8, entry.embedding_name, embedding_name)) return entry;
            for (entry.embedding_names) |name| {
                if (std.mem.eql(u8, name, embedding_name)) return entry;
            }
        }
        // Shorthand managed indexes historically name their generated artifact
        // after the index without persisting embedding_name in the public
        // config. Retain that compatibility only after explicit artifacts.
        for (self.entries) |*entry| {
            if (std.mem.eql(u8, entry.index_name, embedding_name)) return entry;
        }
        return null;
    }

    fn findEntry(self: *const ManagedEmbedder, name: []const u8) ?*const ManagedEmbeddingEntry {
        return self.findQueryEntry(name) orelse self.findArtifactEntry(name);
    }

    fn cacheRevision(ptr: *anyopaque, a: std.mem.Allocator, name: []const u8) !?[32]u8 {
        const capabilities = denseCapabilities(ptr, a, name) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return null,
        };
        return cacheRevisionFromModel(ptr, a, name, capabilities.model_revision orelse capabilities.observed_model_revision);
    }

    fn cacheRevisionFromModel(ptr: *anyopaque, a: std.mem.Allocator, name: []const u8, model: ?[32]u8) !?[32]u8 {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const entry = self.findArtifactEntry(name) orelse return error.EmbeddingIndexNotFound;
        const endpoint = managedEmbeddingEndpointIdentity(entry);
        const secret_store = if (endpoint.credentials.kind == .secret_ref) entry.secret_store else null;
        if (secret_store) |store| _ = try store.refreshIfChangedThrottled(query_cache_secret_refresh_interval_ns);
        var hasher = std.crypto.hash.sha2.Sha256.init(.{});
        endpoint.updateHash(&hasher);
        hashQueryCacheU64(&hasher, if (secret_store) |store| store.generationFast() else 0);
        // Hash the effective secret too: environment variables and secret
        // references can rotate without changing their configured locator.
        if (entry.antfly_provider == null) if (entry.api_key) |secret| {
            var resolved: ?common_secrets.ResolvedSecret = secret.resolveOwnedWithGeneration(a, entry.secret_store) catch |err| switch (err) {
                error.SecretNotFound => null,
                else => return err,
            };
            if (resolved) |*value| {
                defer value.deinit(a);
                hashQueryCacheField(&hasher, "present");
                hashQueryCacheField(&hasher, value.value);
            } else hashQueryCacheField(&hasher, "absent");
        };
        var endpoint_digest: [32]u8 = undefined;
        hasher.final(&endpoint_digest);
        return try @import("antfly_resolver").fingerprint(a, .{
            endpoint_digest,
            // A null revision is an operator-managed compatible space.
            // Keep it distinct even from an all-zero physical revision.
            model != null,
            model orelse @as([32]u8, @splat(0)),
            entry.input_type,
            entry.query_input_type,
            entry.document_input_type,
            entry.query_instruction,
            entry.model_identity,
            entry.truncate,
            @tagName(entry.bedrock_request_format),
            @tagName(entry.google_request_format),
            @tagName(entry.google_task_encoding),
            entry.dimensions,
            EmbeddingTaskType.retrieval_document.canonical(),
        });
    }

    fn sparseCacheRevisionWithContext(ptr: *anyopaque, a: std.mem.Allocator, name: []const u8, context: RequestContext) !?[32]u8 {
        try context.check();
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const configured = self.findArtifactEntry(name) orelse return error.EmbeddingIndexNotFound;
        if (!configured.sparse) return error.UnsupportedEmbeddingProvider;
        var entry = configured.requestOverlay(a);
        defer entry.auth_header_cache.deinit(a);
        var cancellation = CombinedCancellation.init(configured.cancellation, context.cancellation);
        applyRequestContext(&entry, context, &cancellation);
        const control = entry.discovery_context.?;
        const local = entry.antfly_provider orelse return null;
        const resolve = local.model_capabilities_with_context orelse {
            if (local.model_capabilities != null) return error.UncancellableInferenceProvider;
            return null;
        };
        const capabilities = try entry.callLocalEmbedding("model_capabilities_with_context", local.boundary_dispatch, resolve, .{ local.ptr, a, entry.model, inference_work.Task.embed, control });
        try control.check();
        try capabilities.validate();
        if (capabilities.task != .embed) return error.InvalidInferenceCapabilities;
        return capabilities.model_revision;
    }

    fn sparseCacheRevision(ptr: *anyopaque, a: std.mem.Allocator, name: []const u8) !?[32]u8 {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const entry = self.findArtifactEntry(name) orelse return error.EmbeddingIndexNotFound;
        if (!entry.sparse) return error.UnsupportedEmbeddingProvider;
        const local = entry.antfly_provider orelse return null;
        const resolve = local.model_capabilities orelse return null;
        const capabilities = try entry.callLocalEmbedding("model_capabilities", local.boundary_dispatch, resolve, .{ local.ptr, a, entry.model, inference_work.Task.embed });
        try capabilities.validate();
        if (capabilities.task != .embed) return error.InvalidInferenceCapabilities;
        return capabilities.model_revision;
    }

    fn documentComputationNamespace(ptr: *anyopaque, a: std.mem.Allocator, name: []const u8, planned: ?inference_work.CapabilityLease) !?[32]u8 {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const entry = self.findArtifactEntry(name) orelse return null;
        if (entry.sparse or entry.declaresMedia() or entry.scoped_http != null) return null;
        const lease = planned orelse return cacheRevision(ptr, a, name);
        const caps = lease.capabilities;
        const revision = if (caps) |c| c.model_revision orelse c.observed_model_revision else null;
        const base = (try cacheRevisionFromModel(ptr, a, name, revision)) orelse return null;
        if (lease.scope_digest == null and lease.descriptor_revision == null) return base;
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update(&base);
        if (lease.scope_digest) |scope| hashQueryCacheField(&hash, &scope);
        if (lease.descriptor_revision) |descriptor| hashQueryCacheField(&hash, descriptor.slice());
        return hash.finalResult();
    }

    fn recoveryIdentity(ptr: *anyopaque, embedding_name: []const u8) ?db_embedder.RecoveryIdentity {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const entry = self.findArtifactEntry(embedding_name) orelse return null;
        return .{ .model = entry.model, .backend = @tagName(entry.provider) };
    }

    fn embedDense(ptr: *anyopaque, alloc: std.mem.Allocator, embedding_name: []const u8, text: []const u8, dims: u32) ![]f32 {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const entry = self.findArtifactEntry(embedding_name) orelse return error.EmbeddingIndexNotFound;
        if (entry.sparse) return error.UnsupportedEmbeddingProvider;
        return try embedWithEntry(alloc, entry, text, dims);
    }

    fn embedDenseWithContext(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        embedding_name: []const u8,
        text: []const u8,
        dims: u32,
        context: RequestContext,
    ) ![]f32 {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const configured = self.findArtifactEntry(embedding_name) orelse return error.EmbeddingIndexNotFound;
        if (configured.sparse) return error.UnsupportedEmbeddingProvider;
        var cancellation = CombinedCancellation.init(configured.cancellation, context.cancellation);
        var entry = configured.requestOverlay(alloc);
        defer entry.auth_header_cache.deinit(alloc);
        applyRequestContext(&entry, context, &cancellation);
        return try embedWithEntry(alloc, &entry, text, dims);
    }

    fn embedDenseBatch(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        embedding_name: []const u8,
        texts: []const []const u8,
        dims: u32,
    ) ![]const []const f32 {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const entry = self.findArtifactEntry(embedding_name) orelse return error.EmbeddingIndexNotFound;
        if (entry.sparse) return error.UnsupportedEmbeddingProvider;
        return try embedBatchWithEntry(alloc, entry, texts, dims);
    }

    fn embedDenseBatchWithContext(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        embedding_name: []const u8,
        texts: []const []const u8,
        dims: u32,
        context: RequestContext,
    ) ![]const []const f32 {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        return self.embedTaskBatchUnchecked(alloc, embedding_name, texts, dims, .retrieval_document, context);
    }

    /// Explicit task execution shares the same provider, quota, credentials,
    /// deadlines and sanitization as indexing, without imposing a retrieval role.
    pub fn embedTaskBatchWithContext(self: *ManagedEmbedder, alloc: std.mem.Allocator, embedding_name: []const u8, texts: []const []const u8, dims: u32, task_type: EmbeddingTaskType, context: RequestContext) ![]const []const f32 {
        try context.check();
        var sanitized = try db_embedder.sanitizeUtf8BatchForEmbeddingAlloc(alloc, texts);
        defer sanitized.deinit(alloc);
        const vectors = try self.embedTaskBatchUnchecked(alloc, embedding_name, sanitized.texts(), dims, task_type, context);
        errdefer db_embedder.freeDenseEmbeddingBatch(alloc, vectors);
        try context.check();
        return vectors;
    }

    fn embedTaskBatchUnchecked(self: *ManagedEmbedder, alloc: std.mem.Allocator, embedding_name: []const u8, texts: []const []const u8, dims: u32, task_type: EmbeddingTaskType, context: RequestContext) ![]const []const f32 {
        const configured = self.findArtifactEntry(embedding_name) orelse return error.EmbeddingIndexNotFound;
        if (configured.sparse) return error.UnsupportedEmbeddingProvider;
        var cancellation = CombinedCancellation.init(configured.cancellation, context.cancellation);
        var entry = configured.requestOverlay(alloc);
        defer entry.auth_header_cache.deinit(alloc);
        applyRequestContext(&entry, context, &cancellation);
        return try embedBatchWithEntryForTask(alloc, &entry, texts, dims, task_type);
    }

    fn embedDenseBatchPlanned(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, texts: []const []const u8, dims: u32, context: ?RequestContext, lease: inference_work.CapabilityLease) ![]const []const f32 {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const configured = self.findArtifactEntry(name) orelse return error.EmbeddingIndexNotFound;
        if (configured.sparse) return error.UnsupportedEmbeddingProvider;
        var cancellation = CombinedCancellation.init(configured.cancellation, if (context) |value| value.cancellation else null);
        var entry = configured.requestOverlay(alloc);
        defer entry.auth_header_cache.deinit(alloc);
        if (context) |value| {
            try value.check();
            applyRequestContext(&entry, value, &cancellation);
        }
        entry.planned_embedding_lease = lease;
        return embedBatchWithEntry(alloc, &entry, texts, dims);
    }

    fn textPartsEquivalent(ptr: *anyopaque, name: []const u8) bool {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const entry = self.findArtifactEntry(name) orelse return false;
        // Declared multimodal routes may implement text through a different
        // parts executor. The text-only adapter path already flattens one
        // text part into precisely the same text invocation.
        return !entry.sparse and !entry.declaresMedia();
    }

    fn embedDenseParts(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        embedding_name: []const u8,
        parts: []const template_mod.ContentPart,
        dims: u32,
    ) ![]f32 {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const entry = self.findArtifactEntry(embedding_name) orelse return error.EmbeddingIndexNotFound;
        if (entry.sparse) return error.UnsupportedEmbeddingProvider;
        return try embedWithEntryParts(alloc, entry, parts, dims);
    }

    fn embedDensePartItems(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        embedding_name: []const u8,
        items: []const template_mod.ContentPart,
        dims: u32,
    ) ![]const []const f32 {
        return embedDensePartItemsControlled(ptr, alloc, embedding_name, items, dims, null, null);
    }

    fn embedDensePartItemsWithContext(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        embedding_name: []const u8,
        items: []const template_mod.ContentPart,
        dims: u32,
        context: RequestContext,
    ) ![]const []const f32 {
        return embedDensePartItemsControlled(ptr, alloc, embedding_name, items, dims, context, null);
    }

    fn embedDensePartItemsPlanned(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, items: []const template_mod.ContentPart, dims: u32, context: ?RequestContext, lease: inference_work.CapabilityLease) ![]const []const f32 {
        return embedDensePartItemsControlled(ptr, alloc, name, items, dims, context, lease);
    }

    fn embedDensePartItemsControlled(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        embedding_name: []const u8,
        items: []const template_mod.ContentPart,
        dims: u32,
        context: ?RequestContext,
        resolved_lease: ?inference_work.CapabilityLease,
    ) ![]const []const f32 {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const configured = self.findArtifactEntry(embedding_name) orelse return error.EmbeddingIndexNotFound;
        var local_entry = configured.requestOverlay(alloc);
        defer local_entry.auth_header_cache.deinit(alloc);
        var cancellation = CombinedCancellation.init(configured.cancellation, if (context) |value| value.cancellation else null);
        if (context) |value| {
            try value.check();
            applyRequestContext(&local_entry, value, &cancellation);
        }
        const entry = &local_entry;
        if (entry.sparse or !entry.mayEmbedMedia()) return error.UnsupportedEmbeddingProvider;
        const lease = resolved_lease orelse try densePartLeaseForEntry(entry, alloc);
        var capabilities = lease.capabilities orelse return error.EmbeddingCapabilitiesUnavailable;
        capabilities.batch.max_items = try densePartBatchLimit(ptr, embedding_name, dims, lease, capabilities.batch.max_items);
        capabilities.batch.preferred_items = @min(capabilities.batch.preferred_items, capabilities.batch.max_items);
        const attachment_transport: inference_work.AttachmentTransport = if (entry.antfly_provider != null)
            .borrowed_binary
        else if (entry.provider == .antfly and capabilities.framed_attachments)
            .segmented_framed_binary
        else
            .base64_payload;
        if (items.len == 0) return try alloc.alloc([]const f32, 0);

        // The planner normally forms capability-sized windows, but this is
        // also a public executor boundary. Partition here so direct callers
        // cannot accidentally turn a valid large document window into an
        // oversized provider invocation.
        const vectors = try alloc.alloc([]const f32, items.len);
        var initialized: usize = 0;
        errdefer {
            for (vectors[0..initialized]) |vector| alloc.free(vector);
            alloc.free(vectors);
        }
        entry.planned_embedding_lease = lease;
        const wire_options = if (entry.antfly_provider) |local|
            if (local.embed_dense_parts_with_context != null)
                embedding_wire.Options.fromEmbeddingContext(entry.model, embeddingRequestContext(entry, .retrieval_document), false)
            else
                embedding_wire.Options{ .model = entry.model }
        else
            embedding_wire.Options{ .model = entry.model };
        var offset: usize = 0;
        while (offset < items.len) {
            const end = try densePartBatchEnd(alloc, capabilities, attachment_transport, items, offset, wire_options);
            const chunk = items[offset..end];
            try validateDensePartItemInvocation(alloc, capabilities, attachment_transport, chunk);
            const chunk_vectors = try embedPartItemsWithEntry(alloc, entry, chunk, dims, lease);
            defer alloc.free(chunk_vectors);
            for (chunk_vectors) |vector| {
                vectors[initialized] = vector;
                initialized += 1;
            }
            offset = end;
        }
        return vectors;
    }

    fn embedDenseRasterItems(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        embedding_name: []const u8,
        items: []const antfly_image.BorrowedRasterAttachment,
        dims: u32,
    ) ![]const []const f32 {
        return embedDenseRasterItemsControlled(ptr, alloc, embedding_name, items, dims, null);
    }

    fn embedDenseRasterItemsWithContext(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        embedding_name: []const u8,
        items: []const antfly_image.BorrowedRasterAttachment,
        dims: u32,
        context: RequestContext,
    ) ![]const []const f32 {
        return embedDenseRasterItemsControlled(ptr, alloc, embedding_name, items, dims, context);
    }

    fn embedDenseRasterItemsControlled(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        embedding_name: []const u8,
        items: []const antfly_image.BorrowedRasterAttachment,
        dims: u32,
        context: ?RequestContext,
    ) ![]const []const f32 {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const configured = self.findArtifactEntry(embedding_name) orelse return error.EmbeddingIndexNotFound;
        var local_entry = configured.requestOverlay(alloc);
        defer local_entry.auth_header_cache.deinit(alloc);
        var cancellation = CombinedCancellation.init(configured.cancellation, if (context) |value| value.cancellation else null);
        if (context) |value| {
            try value.check();
            applyRequestContext(&local_entry, value, &cancellation);
        }
        const entry = &local_entry;
        if (entry.sparse or !entry.mayEmbedMedia()) return error.UnsupportedEmbeddingProvider;
        const local = entry.antfly_provider orelse return error.UnsupportedEmbeddingProvider;
        const embed_rasters = local.embed_dense_rasters orelse return error.UnsupportedEmbeddingProvider;
        if (items.len == 0) return try alloc.alloc([]const f32, 0);
        try checkEntryDispatchDeadline(entry);
        const invocation_context = embeddingRequestContext(entry, .retrieval_document);
        try invocation_context.check();
        const vectors = try entry.callLocalEmbedding(
            "embed_dense_rasters",
            local.boundary_dispatch,
            embed_rasters,
            .{ local.ptr, alloc, entry.model, items, invocation_context },
        );
        errdefer db_embedder.freeDenseEmbeddingBatch(alloc, vectors);
        try invocation_context.check();
        try validateDenseBatch(vectors, items.len, dims);
        return vectors;
    }

    fn embedDensePartsPlanned(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, parts: []const template_mod.ContentPart, dims: u32, context: ?RequestContext, lease: inference_work.CapabilityLease) ![]f32 {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const configured = self.findArtifactEntry(name) orelse return error.EmbeddingIndexNotFound;
        if (configured.sparse) return error.UnsupportedEmbeddingProvider;
        var cancellation = CombinedCancellation.init(configured.cancellation, if (context) |value| value.cancellation else null);
        var entry = configured.requestOverlay(alloc);
        defer entry.auth_header_cache.deinit(alloc);
        if (context) |value| {
            try value.check();
            applyRequestContext(&entry, value, &cancellation);
        }
        entry.planned_embedding_lease = lease;
        return embedWithEntryParts(alloc, &entry, parts, dims);
    }

    fn embedDensePartsWithContext(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        embedding_name: []const u8,
        parts: []const template_mod.ContentPart,
        dims: u32,
        context: RequestContext,
    ) ![]f32 {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const configured = self.findArtifactEntry(embedding_name) orelse return error.EmbeddingIndexNotFound;
        if (configured.sparse) return error.UnsupportedEmbeddingProvider;
        var cancellation = CombinedCancellation.init(configured.cancellation, context.cancellation);
        var entry = configured.requestOverlay(alloc);
        defer entry.auth_header_cache.deinit(alloc);
        applyRequestContext(&entry, context, &cancellation);
        return try embedWithEntryParts(alloc, &entry, parts, dims);
    }

    fn denseMediaPartLimit(ptr: *anyopaque, embedding_name: []const u8) ?usize {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const entry = self.findArtifactEntry(embedding_name) orelse return null;
        // The local multimodal embedding ABI treats every part as one
        // independently addressable input. The limit is a model/task semantic,
        // not a blanket property of the Antfly provider.
        return if (isAntflyProvider(entry.provider) and entry.mayEmbedMedia()) 1 else null;
    }

    fn jsonStringUpperBound(value: []const u8) !usize {
        const escaped = std.math.mul(usize, value.len, 6) catch return error.InferenceEncodedBytesExceeded;
        return std.math.add(usize, escaped, 2) catch return error.InferenceEncodedBytesExceeded;
    }

    fn densePartInvocationMemory(
        ptr: *anyopaque,
        embedding_name: []const u8,
        shape: db_embedder.DensePartInvocationShape,
        dims: u32,
        resolved_capabilities: ?inference_work.InferenceCapabilities,
    ) !db_embedder.DensePartInvocationMemory {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const entry = self.findArtifactEntry(embedding_name) orelse return error.EmbeddingIndexNotFound;
        const local = entry.antfly_provider;
        const attachment_transport: inference_work.AttachmentTransport = if (local != null)
            .borrowed_binary
        else if (entry.provider == .antfly and
            (resolved_capabilities orelse return error.EmbeddingCapabilitiesUnavailable).framed_attachments)
            .segmented_framed_binary
        else
            .base64_payload;
        const vector_values = std.math.mul(usize, shape.item_count, @as(usize, dims)) catch
            return error.InferenceEncodedBytesExceeded;
        const vector_bytes = std.math.mul(usize, vector_values, @sizeOf(f32)) catch
            return error.InferenceEncodedBytesExceeded;
        const vector_bytes_per_item = std.math.mul(usize, @as(usize, dims), @sizeOf(f32)) catch
            return error.InferenceEncodedBytesExceeded;
        const item_control_bytes = std.math.mul(usize, shape.item_count, 256) catch
            return error.InferenceEncodedBytesExceeded;
        const outer = std.math.add(
            usize,
            "{\"model\":".len + ",\"input\":[".len + "],\"encoding_format\":\"float\"}".len,
            try jsonStringUpperBound(entry.model),
        ) catch return error.InferenceEncodedBytesExceeded;
        const item_envelopes = std.math.add(
            usize,
            shape.item_envelope_json_bytes,
            shape.string_json_bytes,
        ) catch
            return error.InferenceEncodedBytesExceeded;
        const commas = if (shape.item_count == 0) 0 else shape.item_count - 1;
        const request_envelope = std.math.add(
            usize,
            outer,
            std.math.add(usize, item_envelopes, commas) catch return error.InferenceEncodedBytesExceeded,
        ) catch return error.InferenceEncodedBytesExceeded;
        // Legacy HTTP responses are capped at 4 MiB. Typed JSON arrays can be
        // denser than their source text and the arena retains geometric-growth
        // allocations until parsing finishes. Reserve a conservative complete
        // response/parser peak in addition to the expected parsed/final vector
        // copies. A bounded allowance covers URL/header/TLS/client control.
        // Numeric plans require a matching bound lease at execution and cannot
        // discover or parse JSON within this smaller, shape-bound allowance.
        const numeric_response = local == null and entry.provider == .antfly and entry.model_identity.len == 0 and dims != 0 and resolved_capabilities.?.numeric_responses_v1;
        const response_bytes = if (numeric_response)
            try numericDenseResponseLimit(shape.item_count, dims)
        else
            remote_embedding_max_response_bytes;
        const response_and_parser = if (local != null and local.?.typed_dense_results) 0 else std.math.mul(
            usize,
            response_bytes,
            if (numeric_response) remote_numeric_response_resident_multiplier else remote_embedding_response_resident_multiplier,
        ) catch return error.InferenceEncodedBytesExceeded;
        const vector_copies = std.math.mul(usize, vector_bytes, 2) catch
            return error.InferenceEncodedBytesExceeded;
        var fixed = std.math.add(usize, request_envelope, response_and_parser) catch
            return error.InferenceEncodedBytesExceeded;
        // Segmented framing owns metadata, prefix and segment descriptors, but
        // borrows all page payloads. Keep framing overhead in the fixed plan.
        if (attachment_transport == .segmented_framed_binary) fixed = std.math.add(
            usize,
            fixed,
            request_envelope,
        ) catch return error.InferenceEncodedBytesExceeded;
        fixed = std.math.add(usize, fixed, vector_copies) catch
            return error.InferenceEncodedBytesExceeded;
        fixed = std.math.add(usize, fixed, item_control_bytes) catch
            return error.InferenceEncodedBytesExceeded;
        fixed = std.math.add(usize, fixed, shape.preparation_bytes) catch
            return error.InferenceEncodedBytesExceeded;
        if (local) |provider| {
            if (!provider.owns_invocation_admission)
                return error.InferenceInvocationMemoryUnavailable;
        } else {
            fixed = std.math.add(usize, fixed, remote_embedding_transport_control_bytes) catch
                return error.InferenceEncodedBytesExceeded;
        }
        return .{
            .attachment_transport = attachment_transport,
            .fixed_bytes = fixed,
            .allocator_limit_bytes = fixed,
            .allocator_owner = if (local != null) .executor else .caller,
            .max_result_bytes_per_item = vector_bytes_per_item,
            .max_result_bytes = vector_bytes,
        };
    }

    fn denseCapabilities(ptr: *anyopaque, alloc: std.mem.Allocator, embedding_name: []const u8) !inference_work.InferenceCapabilities {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const entry = self.findArtifactEntry(embedding_name) orelse return error.EmbeddingIndexNotFound;
        return denseCapabilitiesForEntry(entry, alloc);
    }

    fn denseCapabilitiesWithContext(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, context: RequestContext) !inference_work.InferenceCapabilities {
        try context.check();
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const configured = self.findArtifactEntry(name) orelse return error.EmbeddingIndexNotFound;
        var entry = configured.requestOverlay(alloc);
        defer entry.auth_header_cache.deinit(alloc);
        var cancellation = CombinedCancellation.init(configured.cancellation, context.cancellation);
        applyRequestContext(&entry, context, &cancellation);
        return denseCapabilitiesForEntry(&entry, alloc);
    }

    fn denseCapabilitiesForEntry(entry: *const ManagedEmbeddingEntry, alloc: std.mem.Allocator) !inference_work.InferenceCapabilities {
        return (try densePartLeaseForEntry(entry, alloc)).capabilities orelse error.EmbeddingCapabilitiesUnavailable;
    }

    fn densePartBatchLimit(ptr: *anyopaque, name: []const u8, dims: u32, lease: inference_work.CapabilityLease, requested: usize) !usize {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const entry = self.findArtifactEntry(name) orelse return error.EmbeddingIndexNotFound;
        const caps = lease.capabilities orelse return error.EmbeddingCapabilitiesUnavailable;
        if (entry.antfly_provider == null and entry.provider == .antfly and entry.model_identity.len == 0 and dims != 0 and caps.numeric_responses_v1)
            return @min(requested, try httpx.numeric_response.maxRows(dims));
        if (openAiCompatiblePacedBatchLimit(entry)) |limit| return @min(requested, limit);
        return requested;
    }

    fn resolveDensePartLease(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, context: ?RequestContext) !inference_work.CapabilityLease {
        return resolveDensePartLeaseForShape(ptr, alloc, name, context, null);
    }

    fn resolveDenseMediaPartLease(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, context: ?RequestContext, items: usize) !inference_work.CapabilityLease {
        var count = @max(items, 1);
        while (true) {
            return resolveDensePartLeaseForShape(ptr, alloc, name, context, count) catch |err| {
                if (err != error.InferenceDiscoveryTooManyItems or count == 1) return err;
                count /= 2;
                continue;
            };
        }
    }

    fn resolveDensePartLeaseForShape(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, context: ?RequestContext, media_items: ?usize) !inference_work.CapabilityLease {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const configured = self.findArtifactEntry(name) orelse return error.EmbeddingIndexNotFound;
        var entry = configured.requestOverlay(alloc);
        defer entry.auth_header_cache.deinit(alloc);
        var cancellation = CombinedCancellation.init(configured.cancellation, if (context) |value| value.cancellation else null);
        if (context) |value| {
            try value.check();
            applyRequestContext(&entry, value, &cancellation);
        }
        if (media_items == null) return densePartLeaseForEntry(&entry, alloc);
        var lease = try discoveredEmbeddingLeaseForShape(&entry, alloc, media_items);
        if (entry.declared_inputs) |inputs| if (lease.capabilities) |*caps| applyDeclaredInputs(caps, inputs);
        return lease;
    }

    fn densePartLeaseForEntry(entry: *const ManagedEmbeddingEntry, alloc: std.mem.Allocator) !inference_work.CapabilityLease {
        if (entry.sparse) return error.UnsupportedEmbeddingProvider;
        var lease = try discoveredEmbeddingLeaseForEntry(entry, alloc);
        if (entry.declared_inputs) |inputs| if (lease.capabilities) |*capabilities| applyDeclaredInputs(capabilities, inputs);
        return lease;
    }

    fn discoveredEmbeddingLeaseForEntry(entry: *const ManagedEmbeddingEntry, alloc: std.mem.Allocator) !inference_work.CapabilityLease {
        return discoveredEmbeddingLeaseForShape(entry, alloc, null);
    }

    fn discoveredEmbeddingLeaseForShape(entry: *const ManagedEmbeddingEntry, alloc: std.mem.Allocator, media_items: ?usize) !inference_work.CapabilityLease {
        if (entry.antfly_provider) |local| {
            if (entry.discovery_context) |context| {
                try context.check();
                const resolve = local.model_capabilities_with_context orelse {
                    // Background workers also supply request controls. If
                    // there is no discovery step, keep the serial plan and
                    // let execution enforce its own cancellation contract.
                    if (local.model_capabilities != null) return error.UncancellableInferenceProvider;
                    return serialEmbeddingPlan();
                };
                const result = try entry.callLocalEmbedding("model_capabilities_with_context", local.boundary_dispatch, resolve, .{ local.ptr, alloc, entry.model, inference_work.Task.embed, context });
                try context.check();
                try result.validate();
                if (result.task != .embed) return error.InvalidInferenceCapabilities;
                return .{ .capabilities = result };
            }
            if (local.model_capabilities) |resolve| {
                const result = try entry.callLocalEmbedding(
                    "model_capabilities",
                    local.boundary_dispatch,
                    resolve,
                    .{ local.ptr, alloc, entry.model, inference_work.Task.embed },
                );
                try result.validate();
                if (result.task != .embed) return error.InvalidInferenceCapabilities;
                return .{ .capabilities = result };
            }
        }
        if (entry.provider == .antfly and entry.base_url.len > 0) {
            var fallback_http: ?httpx.Client = null;
            defer if (fallback_http) |*client| client.deinit();
            const http = try entry.httpClient(alloc, &fallback_http);
            var auth_header: ?[]u8 = null;
            defer if (auth_header) |value| alloc.free(value);
            if (entry.api_key) |*api_key_ref|
                auth_header = try optionalBearerAuthHeaderOwned(@constCast(entry), alloc, api_key_ref);
            var storage: [4][2][]const u8 = undefined;
            const headers = remoteEmbeddingHeaders(entry, auth_header, &storage);
            var placement: remote_capabilities.DiscoveryHeaders = .{};
            var selected_items = media_items;
            var lease = while (true) {
                const discovery_headers = if (selected_items) |count| try placement.withShape(headers, .{ .items = count, .modalities = .{ .image = true }, .output_tokens = 0 }) else headers;
                break discoverRemoteEmbeddingLease(entry, http, discovery_headers) catch |err| switch (err) {
                    error.QueryEmbeddingOverloaded => return error.QueueFull,
                    error.RemoteCapabilityDiscoveryTransient, error.RemoteCapabilitySelectorAbsent, error.InferenceCapabilitiesStale => return error.InferenceCapacityUnavailable,
                    error.InferenceDiscoveryTooManyItems => {
                        const count = selected_items orelse return err;
                        if (count <= 1) return err;
                        selected_items = count / 2;
                        continue;
                    },
                    else => return err,
                };
            };
            if (lease.capabilities != null) {
                if (selected_items) |count| {
                    lease.media_placement_items = count;
                    const caps = &lease.capabilities.?;
                    caps.batch.max_items = @min(caps.batch.max_items, count);
                    caps.batch.preferred_items = @min(caps.batch.preferred_items, caps.batch.max_items);
                }
                lease.scope_digest = try remote_capabilities.scopeDigest(alloc, entry.base_url, entry.model, .embed, headers);
                return lease;
            }
        }
        if (entry.provider != .antfly and !entry.declaresMedia()) {
            // These are adapter contracts, not remote capability guesses.
            // Reuse model/format ceilings from the actual request executors.
            const max_items: usize = switch (entry.provider) {
                .cloudflare => 100,
                .openai, .openrouter, .ollama => 2048, // client invocation ceiling
                .cohere => provider_defaults.cohere_max_embedding_batch_size,
                .bedrock => bedrock_provider.maxBatchSizeForFormat(entry.bedrock_request_format),
                .gemini, .vertex => vertex_provider.maxEmbeddingBatchSize(entry.google_request_format, entry.model, entry.google_batch_size),
                .antfly => unreachable,
            };
            return .{ .capabilities = .{
                .task = .embed,
                .input_modalities = .{ .text = true },
                .accepted_mime_types = .{ .text_plain = true },
                .input_granularity = .chunk,
                .batch = .{ .mode = if (max_items > 1) .native else .serial_compatibility, .preferred_items = @min(32, max_items), .max_items = max_items },
                .output = .embedding,
            } };
        }
        return serialEmbeddingPlan();
    }

    // Without a descriptor the planner cannot assume fused batching or
    // a provider-specific memory ceiling. Media needs declared inputs.
    fn serialEmbeddingPlan() inference_work.CapabilityLease {
        return .{ .planning_only = true, .capabilities = .{
            .task = .embed,
            .input_modalities = .{ .text = true },
            .accepted_mime_types = .{ .text_plain = true },
            .input_granularity = .chunk,
            .batch = .{ .mode = .serial_compatibility, .preferred_items = 1, .max_items = 1, .max_media_parts_per_item = 1 },
            .output = .embedding,
            .borrowed_attachments = false,
        } };
    }

    fn setEmbedderCancellation(ptr: *anyopaque, cancellation: CancellationToken) void {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        for (self.entries) |*entry| entry.cancellation = cancellation;
    }

    fn setEmbedderProgress(ptr: *anyopaque, progress: request_context.ProgressSink) void {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        for (self.entries) |*entry| entry.progress = progress;
    }

    fn deinitDenseEmbedder(ptr: *anyopaque, alloc: std.mem.Allocator) void {
        _ = alloc;
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const owner_alloc = self.alloc;
        self.deinit();
        owner_alloc.destroy(self);
    }

    fn resolveSparseGeneration(ptr: *anyopaque, a: std.mem.Allocator, name: []const u8, context: ?RequestContext) !db_embedder.SparseEmbedder.Generation {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const configured = self.findArtifactEntry(name) orelse return error.EmbeddingIndexNotFound;
        if (!configured.sparse) return error.UnsupportedEmbeddingProvider;
        if (configured.antfly_provider) |local| if (local.model_capabilities == null and local.model_capabilities_with_context == null) return .{};
        var entry = configured.requestOverlay(a);
        defer entry.auth_header_cache.deinit(a);
        var cancellation = CombinedCancellation.init(configured.cancellation, if (context) |value| value.cancellation else null);
        if (context) |value| {
            try value.check();
            applyRequestContext(&entry, value, &cancellation);
        }
        const lease = try discoveredEmbeddingLeaseForEntry(&entry, a);
        return .{ .revision = if (lease.capabilities) |caps| caps.model_revision else null, .lease = lease };
    }

    fn embedSparseBatchPlanned(ptr: *anyopaque, a: std.mem.Allocator, name: []const u8, texts: []const []const u8, context: ?RequestContext, generation: db_embedder.SparseEmbedder.Generation) ![]db_embedder.SparseEmbedding {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const configured = self.findArtifactEntry(name) orelse return error.EmbeddingIndexNotFound;
        if (!configured.sparse) return error.UnsupportedEmbeddingProvider;
        var entry = configured.requestOverlay(a);
        defer entry.auth_header_cache.deinit(a);
        var cancellation = CombinedCancellation.init(configured.cancellation, if (context) |value| value.cancellation else null);
        if (context) |value| {
            try value.check();
            applyRequestContext(&entry, value, &cancellation);
        }
        entry.planned_embedding_lease = generation.lease;
        return embedSparseBatchWithEntry(a, &entry, texts);
    }

    fn embedSparse(ptr: *anyopaque, alloc: std.mem.Allocator, embedding_name: []const u8, text: []const u8) !db_embedder.SparseEmbedding {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const entry = self.findArtifactEntry(embedding_name) orelse return error.EmbeddingIndexNotFound;
        if (!entry.sparse) return error.UnsupportedEmbeddingProvider;
        return try embedSparseWithEntry(alloc, entry, text);
    }

    fn embedSparseWithContext(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        embedding_name: []const u8,
        text: []const u8,
        context: RequestContext,
    ) !db_embedder.SparseEmbedding {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const configured = self.findArtifactEntry(embedding_name) orelse return error.EmbeddingIndexNotFound;
        if (!configured.sparse) return error.UnsupportedEmbeddingProvider;
        var cancellation = CombinedCancellation.init(configured.cancellation, context.cancellation);
        var entry = configured.requestOverlay(alloc);
        defer entry.auth_header_cache.deinit(alloc);
        applyRequestContext(&entry, context, &cancellation);
        return try embedSparseWithEntry(alloc, &entry, text);
    }

    fn embedSparseBatch(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        embedding_name: []const u8,
        texts: []const []const u8,
    ) ![]db_embedder.SparseEmbedding {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const entry = self.findArtifactEntry(embedding_name) orelse return error.EmbeddingIndexNotFound;
        if (!entry.sparse) return error.UnsupportedEmbeddingProvider;
        return try embedSparseBatchWithEntry(alloc, entry, texts);
    }

    fn embedSparseBatchWithContext(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        embedding_name: []const u8,
        texts: []const []const u8,
        context: RequestContext,
    ) ![]db_embedder.SparseEmbedding {
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const configured = self.findArtifactEntry(embedding_name) orelse return error.EmbeddingIndexNotFound;
        if (!configured.sparse) return error.UnsupportedEmbeddingProvider;
        var cancellation = CombinedCancellation.init(configured.cancellation, context.cancellation);
        var entry = configured.requestOverlay(alloc);
        defer entry.auth_header_cache.deinit(alloc);
        applyRequestContext(&entry, context, &cancellation);
        return try embedSparseBatchWithEntry(alloc, &entry, texts);
    }

    fn deinitSparseEmbedder(ptr: *anyopaque, alloc: std.mem.Allocator) void {
        _ = alloc;
        const self: *ManagedEmbedder = @ptrCast(@alignCast(ptr));
        const owner_alloc = self.alloc;
        self.deinit();
        owner_alloc.destroy(self);
    }
};

/// A request-scoped entry preserves the runtime shutdown token while adding
/// the caller's independent cancellation source. The adapter is stack-owned
/// for exactly the synchronous provider invocation that borrows it.
const CombinedCancellation = struct {
    configured: ?CancellationToken,
    request: ?CancellationToken,

    fn init(configured: ?CancellationToken, request: ?CancellationToken) @This() {
        return .{ .configured = configured, .request = request };
    }

    fn isCancelled(raw: *const anyopaque) bool {
        const self: *const @This() = @ptrCast(@alignCast(raw));
        if (self.configured) |source| if (source.isCancelled()) return true;
        if (self.request) |source| if (source.isCancelled()) return true;
        return false;
    }

    fn token(self: *const @This()) ?CancellationToken {
        if (self.configured == null and self.request == null) return null;
        return .{ .ptr = self, .is_cancelled_fn = isCancelled };
    }
};

fn applyRequestContext(
    entry: *ManagedEmbeddingEntry,
    context: RequestContext,
    cancellation: *const CombinedCancellation,
) void {
    entry.io = context.io;
    entry.deadline_ns = if (entry.deadline_ns) |configured|
        if (context.deadline_ns) |request| @min(configured, request) else configured
    else
        context.deadline_ns;
    entry.cancellation = cancellation.token();
    if (context.progress) |progress| entry.progress = progress;
    var discovery = context;
    discovery.deadline_ns = entry.deadline_ns;
    discovery.cancellation = entry.cancellation;
    discovery.progress = entry.progress;
    entry.discovery_context = discovery;
}

pub const QueryCacheSecurityDomain = enum {
    anonymous,
    principal,
    internal,
};

fn hashQueryCacheField(hasher: *std.crypto.hash.sha2.Sha256, value: []const u8) void {
    hashQueryCacheU64(hasher, value.len);
    hasher.update(value);
}

fn hashQueryCacheU64(hasher: *std.crypto.hash.sha2.Sha256, value: anytype) void {
    var encoded = std.mem.nativeToLittle(u64, @intCast(value));
    hasher.update(std.mem.asBytes(&encoded));
}

fn checkEntryDispatchDeadline(entry: *const ManagedEmbeddingEntry) !void {
    try ensureEntryDeadline(entry);
    // Remote attempts acquire at the transport boundary; local execution has
    // no HTTP quota. Keep this checkpoint for the existing cancellation contract.
}

fn embeddingIo(entry: *const ManagedEmbeddingEntry) std.Io {
    return entry.io orelse std.Io.Threaded.global_single_threaded.io();
}

/// Managed constructors always bind remote transports to either the caller's
/// runtime executor or the embedder's lifetime-owned standalone executor.
/// Failing closed here prevents an accidental return to per-request thread
/// pools or the non-concurrent process singleton.
fn embeddingHttpIo(entry: *const ManagedEmbeddingEntry) !std.Io {
    return entry.io orelse error.MissingEmbeddingHttpIo;
}

fn embeddingRequestContext(entry: *const ManagedEmbeddingEntry, task_type: EmbeddingTaskType) EmbeddingRequestContext {
    return .{
        .request = .{
            .io = embeddingIo(entry),
            .deadline_ns = embeddingOperationDeadline(entry),
            .cancellation = entry.cancellation,
            .progress = entry.progress,
        },
        .task_type = task_type,
        .model_identity = if (entry.model_identity.len > 0) entry.model_identity else null,
        .model_revision = if (entry.planned_embedding_lease) |lease| if (lease.capabilities) |caps| caps.model_revision else null else null,
        .dimensions = if (entry.dimensions > 0) entry.dimensions else null,
        .instruction = if (task_type == .retrieval_query and entry.query_instruction.len > 0) entry.query_instruction else null,
    };
}

fn embeddingOperationDeadline(entry: *const ManagedEmbeddingEntry) u64 {
    return entry.deadline_ns orelse monotonicNowNs() +| max_embedding_request_timeout_ns;
}

pub const remote_embedding_max_response_bytes: usize = 4 << 20;
const remote_embedding_response_resident_multiplier: usize = 8;
// No JSON tree/arena exists on the numeric-only path. Four payload ceilings
// cover HTTP buffer growth, retained compressed input and growing decoded
// output; framing slack lives in transport control. Typed rows are separate.
const remote_numeric_response_resident_multiplier: usize = 4;
const remote_embedding_transport_control_bytes: usize = 256 << 10;

fn numericDenseResponseLimit(items: usize, dims: usize) !usize {
    // Leave room for bounded admission/stale-route error envelopes without
    // allocating a catalog or a success-response JSON parser in this grant.
    return @max(4096, try httpx.numeric_response.frameSize(items, dims));
}

fn ensureEntryDeadline(entry: *const ManagedEmbeddingEntry) !void {
    if (entry.cancellation) |value| if (value.isCancelled()) return error.Cancelled;
    const deadline = entry.deadline_ns orelse return;
    if (monotonicNowNs() >= deadline) return error.Timeout;
}

fn embeddingAttemptObserver(entry: *const ManagedEmbeddingEntry) ?httpx.AttemptObserver {
    if (entry.guarded_attempt) |*attempt| return attempt.observer();
    return if (entry.quota) |quota| quota.limiter().observer(0) else null;
}

test "decision functions embedding retry rechecks grants and releases admission" {
    const Gate = struct {
        checks: usize = 0,
        revoked: bool = false,
        fn check(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.checks += 1;
            if (self.revoked) return error.Forbidden;
        }
        fn no(_: *const anyopaque) bool {
            return false;
        }
    };
    const a = std.testing.allocator;
    var registry = provider_limits.Registry.init(a);
    defer registry.deinit();
    var quota = try registry.acquire(.{ .operation = .embedding, .endpoint = .{
        .provider = .openai,
        .endpoint = "https://example.invalid",
        .model = "remote",
        .credentials = .none(),
    } }, .{ .max_concurrency = 1 });
    defer quota.release();
    var gate = Gate{};
    const entry = ManagedEmbeddingEntry{
        .alloc = a,
        .index_name = @constCast("semantic"),
        .provider = .openai,
        .model = @constCast("remote"),
        .base_url = @constCast("https://example.invalid"),
        .dimensions = 3,
        .quota = quota,
        .guarded_attempt = .{ .guard = .{ .ptr = &gate, .check = Gate.check }, .quota = quota.limiter() },
    };
    const observer = embeddingAttemptObserver(&entry).?;
    const context = httpx.AttemptObserver.Context{ .io = std.testing.io, .deadline_ms = null, .cancellation_ptr = &gate, .is_cancelled = Gate.no, .body_bytes = 1, .output_tokens = 0 };
    try observer.before(observer.ptr, context);
    try std.testing.expectEqual(@as(u32, 1), quota.limiter().in_flight);
    observer.after(observer.ptr, null);
    try std.testing.expectEqual(@as(usize, 2), gate.checks);
    gate.revoked = true;
    try std.testing.expectError(error.Forbidden, observer.before(observer.ptr, context));
    try std.testing.expectEqual(@as(u32, 0), quota.limiter().in_flight);
    try std.testing.expectEqual(@as(usize, 3), gate.checks);

    var http = httpx.Client.init(a, std.testing.io);
    defer http.deinit();
    var cache = remote_capabilities.Cache.init(a, std.testing.io);
    defer cache.deinit();
    var scoped = entry;
    scoped.shared_remote_capability_cache = &cache;
    scoped.provider = .antfly;
    scoped.base_url = @constCast("http://127.0.0.1:1");
    try std.testing.expectError(error.Forbidden, discoverRemoteEmbeddingLease(&scoped, &http, &.{}));
    try std.testing.expectEqual(@as(usize, 4), gate.checks);
    try std.testing.expectEqual(@as(u32, 0), quota.limiter().in_flight);
}

fn embeddingHttpClientConfig(entry: *const ManagedEmbeddingEntry) !httpx.ClientConfig {
    return embeddingHttpClientConfigForDeadline(entry, embeddingOperationDeadline(entry));
}

fn embeddingHttpClientConfigForDeadline(
    entry: *const ManagedEmbeddingEntry,
    deadline: u64,
) !httpx.ClientConfig {
    var config = httpx.ClientConfig{
        .equivalent_route = try @import("../common/provider_transport_route.zig").configured(),
        .keep_alive = false,
        // Embedding APIs authenticate explicitly. Ambient cookies must never
        // cross provider origins when the lifetime client is shared.
        .cookies_enabled = false,
        .max_response_size = remote_embedding_max_response_bytes,
    };
    const timeout_ms = try embeddingRemainingTimeoutMs(deadline);
    config.timeouts = httpx.Timeouts.uniform(timeout_ms);
    // Both the whole-request and connect watchdogs need an owner-scoped
    // concurrent executor. Managed embedders bind one for their lifetime;
    // catalog validation binds one for the duration of the probe.
    if (entry.bounded_http_request) {
        config.timeouts.request_ms = timeout_ms;
    } else {
        config.timeouts.connect_ms = 0;
    }
    return config;
}

fn embeddingRemainingTimeoutMs(deadline: u64) !u64 {
    const now_ns = monotonicNowNs();
    if (now_ns >= deadline) return error.Timeout;
    const remaining_ns = deadline - now_ns;
    return @min(
        max_embedding_request_timeout_ms,
        @max(@as(u64, 1), (remaining_ns +| std.time.ns_per_ms - 1) / std.time.ns_per_ms),
    );
}

fn createManagedEmbeddingHttpClient(
    alloc: std.mem.Allocator,
    entries: []const ManagedEmbeddingEntry,
) !?*httpx.Client {
    for (entries) |*entry| {
        if (entry.antfly_provider != null or entry.base_url.len == 0 or entry.shared_http_client != null or entry.attribution_denied) continue;
        var config = try embeddingHttpClientConfigForDeadline(
            entry,
            monotonicNowNs() +| max_embedding_request_timeout_ns,
        );
        config.keep_alive = true;
        const client = try alloc.create(httpx.Client);
        // httpx uses its client allocator for request-local headers, URLs, and
        // responses as well as persistent pool state. Managed embedders are
        // callable concurrently and accept arbitrary owner allocators, so keep
        // all shared-client allocation on the process thread-safe allocator.
        client.* = httpx.Client.initWithConfig(std.heap.smp_allocator, try embeddingHttpIo(entry), config);
        return client;
    }
    return null;
}

fn deinitManagedEmbeddingHttpClient(alloc: std.mem.Allocator, client: ?*httpx.Client) void {
    const owned = client orelse return;
    owned.deinit();
    alloc.destroy(owned);
}

pub fn testManagedEmbedderConstructorAllocationFailureCleanup() !void {
    const Runner = struct {
        fn run(alloc: std.mem.Allocator) !void {
            const initialized = ManagedEmbedder.initFromIndexesJsonWithOptions(alloc,
                \\{"semantic_idx":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"openai","model":"text-embedding-3-small"}}}
            , .{ .io = std.Io.Threaded.global_single_threaded.io() });
            var managed = try initialized;
            managed.deinit();
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

fn applyAntflyEmbeddingRequestControls(
    entry: *const ManagedEmbeddingEntry,
    provider: *antfly_provider_mod.Provider,
    operation_deadline_ns: u64,
) !void {
    try ensureEntryDeadline(entry);
    const now_ns = monotonicNowNs();
    if (now_ns >= operation_deadline_ns) return error.Timeout;
    const remaining_ns = operation_deadline_ns - now_ns;
    const timeout_ms = @min(
        max_embedding_request_timeout_ms,
        @max(@as(u64, 1), (remaining_ns +| std.time.ns_per_ms - 1) / std.time.ns_per_ms),
    );
    provider.model_identity = if (entry.model_identity.len > 0) entry.model_identity else null;
    provider.model_revision = if (entry.planned_embedding_lease) |lease| if (lease.capabilities) |caps| caps.model_revision else null else provider.model_revision;
    provider.requested_dense_dimensions = if (entry.dimensions > 0) entry.dimensions else null;
    if (provider.model_identity != null) provider.numeric_dense_dimensions = null;
    provider.setRequestCancellation(entry.cancellation);
    provider.setRequestTimeoutMs(timeout_ms);
    provider.request_id = entry.request_id;
    provider.embedding_workload = remoteEmbeddingWorkload(entry);
    provider.retry_after_ms = entry.retry_after_ms;
    provider.setMaxResponseBytes(remote_embedding_max_response_bytes);
}
/// Replace discovered input types with configured `inputs`. Transport and
/// batch facts stay as discovered; only what the model accepts changes.
fn applyDeclaredInputs(capabilities: *inference_work.InferenceCapabilities, inputs: embeddings_types.Inputs) void {
    capabilities.input_modalities = .{ .text = inputs.text, .image = inputs.image, .audio = inputs.audio };
    var mime_types = capabilities.accepted_mime_types;
    mime_types.text_plain = inputs.text;
    mime_types.image_png = inputs.image;
    mime_types.image_jpeg = inputs.image;
    mime_types.image_webp = inputs.image;
    if (!inputs.image) {
        mime_types.image_bmp = false;
        mime_types.image_gif = false;
        mime_types.image_tiff = false;
    }
    mime_types.audio_wav = inputs.audio;
    mime_types.audio_mpeg = inputs.audio;
    capabilities.accepted_mime_types = mime_types;
    if (!inputs.image) {
        capabilities.borrowed_rasters = false;
        capabilities.image_transform = null;
    }
    if (inputs.hasMedia()) {
        if (capabilities.input_granularity == .chunk) capabilities.input_granularity = .page;
        if (capabilities.batch.max_media_parts_per_item == 0) capabilities.batch.max_media_parts_per_item = 1;
    } else if (capabilities.input_granularity == .page) {
        capabilities.input_granularity = .chunk;
    }
}

test "managed embedder plans background text for a local provider without capability discovery" {
    const Stub = struct {
        fn dense(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }
        fn sparse(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) ![]db_embedder.SparseEmbedding {
            return error.TestUnexpectedResult;
        }
        fn capabilities(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: inference_work.Task) !inference_work.InferenceCapabilities {
            return error.TestUnexpectedResult;
        }
    };
    const a = std.testing.allocator;
    var stub: Stub = .{};
    var managed = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(a,
        \\{"semantic_idx":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"antfly","model":"local-model"}}}
    , .{ .ptr = &stub, .embed_dense_texts = Stub.dense, .embed_sparse_texts = Stub.sparse });
    defer managed.deinit();
    const provider = managed.denseInterface();
    try std.testing.expect(!provider.foreground_bounded);
    const control = RequestContext{ .io = std.testing.io, .deadline_ns = std.math.maxInt(u64) };
    const generation = try provider.captureTextGenerationWithContext(a, "semantic_idx", control);
    try std.testing.expect(generation.revision == null and generation.lease.?.planning_only);
    try std.testing.expectEqual(@as(usize, 1), try provider.withTextGeneration(generation).partBatchLimit("semantic_idx", 3, 16));
    try std.testing.expectError(error.Timeout, provider.captureTextGenerationWithContext(a, "semantic_idx", .{ .io = std.testing.io, .deadline_ns = 0 }));
    // An actual discovery callback must still honor request controls.
    managed.entries[0].antfly_provider.?.model_capabilities = Stub.capabilities;
    try std.testing.expectError(error.UncancellableInferenceProvider, provider.captureTextGenerationWithContext(a, "semantic_idx", control));
}

test "managed embedder declared text-only inputs retain a valid descriptor" {
    var caps = inference_work.InferenceCapabilities{
        .task = .embed,
        .input_modalities = .{ .text = true, .image = true },
        .accepted_mime_types = .{ .text_plain = true, .image_tiff = true, .image_gif = true, .image_bmp = true },
        .input_granularity = .page,
        .image_transform = .{ .target_width = 224, .target_height = 224, .resize_mode = .stretch, .resample = .bilinear },
        .output = .embedding,
    };
    applyDeclaredInputs(&caps, .{ .text = true, .image = false, .audio = false });
    try caps.validate();
    try std.testing.expectEqual(@as(usize, 1), caps.accepted_mime_types.count());
}

fn entryForegroundBounded(entry: *const ManagedEmbeddingEntry, sparse: bool) bool {
    if (isAntflyProvider(entry.provider)) {
        if (entry.antfly_provider) |local| {
            if (sparse) return local.embed_sparse_texts_with_context != null;
            if (local.embed_dense_texts_with_context == null) return false;
            if (entry.declaresMedia() and local.embed_dense_parts_with_context == null)
                return false;
            return true;
        }
    }
    // Remote providers enforce a whole-request deadline only when the owner
    // supplied an executor capable of running the request and watchdog
    // concurrently.
    return entry.bounded_http_request;
}

pub fn testLocalForegroundEmbeddingAdmissionCapabilities() !void {
    const Stub = struct {
        fn dense(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn sparse(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) ![]db_embedder.SparseEmbedding {
            return error.TestUnexpectedResult;
        }

        fn sparseWithContext(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const []const u8,
            _: EmbeddingRequestContext,
        ) ![]db_embedder.SparseEmbedding {
            return error.TestUnexpectedResult;
        }
    };

    var provider_context: u8 = 0;
    var entry = ManagedEmbeddingEntry{
        .alloc = std.testing.allocator,
        .index_name = @constCast("sparse_idx"),
        .provider = .antfly,
        .model = @constCast("bge-m3"),
        .base_url = @constCast(""),
        .dimensions = 1,
        .sparse = true,
        .antfly_provider = .{
            .ptr = &provider_context,
            .embed_dense_texts = Stub.dense,
            .embed_sparse_texts = Stub.sparse,
        },
    };
    try std.testing.expect(!entryForegroundBounded(&entry, true));

    entry.antfly_provider = .{
        .ptr = &provider_context,
        .embed_dense_texts = Stub.dense,
        .embed_sparse_texts = Stub.sparse,
        .embed_sparse_texts_with_context = Stub.sparseWithContext,
    };
    try std.testing.expect(entryForegroundBounded(&entry, true));
}

pub fn testManagedEmbeddingRequestContextProgress() !void {
    const Capture = struct {
        last: ?request_context.Progress = null,

        fn update(raw: ?*anyopaque, progress: request_context.Progress) void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.last = progress;
        }
    };

    var capture = Capture{};
    const entry = ManagedEmbeddingEntry{
        .alloc = std.testing.allocator,
        .deadline_ns = std.math.maxInt(u64),
        .progress = .{ .ptr = &capture, .update_fn = Capture.update },
        .index_name = @constCast("semantic_idx"),
        .provider = .antfly,
        .model = @constCast("bge-m3"),
        .base_url = @constCast(""),
        .dimensions = 1,
    };

    const context = embeddingRequestContext(&entry, .retrieval_document);
    try std.testing.expect(context.request.progress != null);
    try context.request.updateDetail(.executing, 2, 3, entry.model, "metal");
    const progress = capture.last.?;
    try std.testing.expectEqual(request_context.Phase.executing, progress.phase);
    try std.testing.expectEqual(@as(u64, 2), progress.completed);
    try std.testing.expectEqual(@as(u64, 3), progress.total);
    try std.testing.expectEqualStrings("bge-m3", progress.model);
    try std.testing.expectEqualStrings("metal", progress.backend);
    try std.testing.expectEqual(entry.deadline_ns, progress.deadline_ns);
}

pub fn testEmbeddingProviderDeadlines() !void {
    const io = std.Io.Threaded.global_single_threaded.io();
    try provider_limits.testCancellationAndDeadline();

    const indexes_json =
        \\{"semantic_idx":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"openai","model":"text-embedding-3-small"}}}
    ;
    const expired_deadline = monotonicNowNs();
    var managed = try ManagedEmbedder.initFromIndexesJsonWithOptions(std.testing.allocator, indexes_json, .{
        .io = io,
        .bounded_http_request = true,
        .deadline_ns = expired_deadline,
    });
    defer managed.deinit();
    try std.testing.expectEqual(expired_deadline, managed.entries[0].deadline_ns.?);
    try std.testing.expectError(error.Timeout, embeddingHttpClientConfig(&managed.entries[0]));
    const render_config = queryTemplateRenderConfig(&managed.entries[0]);
    if (comptime @hasField(template_remote.RenderConfig, "io")) {
        try std.testing.expect(render_config.io != null);
    }
    if (comptime @hasField(template_remote.RenderConfig, "deadline_ns")) {
        try std.testing.expectEqual(expired_deadline, render_config.deadline_ns.?);
    }
    try std.testing.expectError(
        error.Timeout,
        renderQueryTemplateWithEntry(std.testing.allocator, "{{this}}", "query", &managed.entries[0]),
    );

    managed.entries[0].deadline_ns = monotonicNowNs() + 5 * std.time.ns_per_s;
    const config = try embeddingHttpClientConfig(&managed.entries[0]);
    try std.testing.expectEqual(@as(usize, 4 << 20), config.max_response_size);
    try std.testing.expect(!config.cookies_enabled);
    try std.testing.expect(config.timeouts.request_ms > 0);
    try std.testing.expect(config.timeouts.request_ms <= 5_000);

    var manual = try ManagedEmbedder.initFromIndexesJson(std.testing.allocator, indexes_json);
    defer manual.deinit();
    try std.testing.expect(manual.owned_http_io != null);
    try std.testing.expect(manual.entries[0].io != null);
    try std.testing.expect(manual.entries[0].bounded_http_request);
    try std.testing.expect(manual.owned_http_client != null);
    try std.testing.expect(manual.owned_http_io.?.allocator.vtable == std.heap.smp_allocator.vtable);
    try std.testing.expect(manual.owned_http_client.?.allocator.vtable == std.heap.smp_allocator.vtable);
    try std.testing.expect(!manual.owned_http_client.?.config.cookies_enabled);
    const manual_config = try embeddingHttpClientConfig(&manual.entries[0]);
    try std.testing.expect(manual_config.timeouts.request_ms > 0);
    try std.testing.expect(manual_config.timeouts.connect_ms > 0);
    try std.testing.expect(manual_config.timeouts.read_ms > 0);
    try std.testing.expect(manual_config.timeouts.write_ms > 0);
    try std.testing.expect(manual.denseInterface().foreground_bounded);

    // The default constructor must remain safe when its owner uses a local,
    // non-thread-safe allocator. The owner allocator owns the stable Threaded
    // shell, while the runtime's concurrent bookkeeping uses smp_allocator.
    var owner_arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer owner_arena.deinit();
    var arena_owned = try ManagedEmbedder.initFromIndexesJson(owner_arena.allocator(), indexes_json);
    defer arena_owned.deinit();
    const threaded = arena_owned.owned_http_io orelse return error.TestUnexpectedResult;
    try std.testing.expect(threaded.allocator.vtable == std.heap.smp_allocator.vtable);

    const Worker = struct {
        fn run(completed: *std.atomic.Value(usize)) std.Io.Cancelable!void {
            _ = completed.fetchAdd(1, .acq_rel);
        }
    };
    const worker_count = 16;
    var completed = std.atomic.Value(usize).init(0);
    var group: std.Io.Group = .init;
    for (0..worker_count) |_| group.async(threaded.io(), Worker.run, .{&completed});
    try group.await(threaded.io());
    try std.testing.expectEqual(@as(usize, worker_count), completed.load(.acquire));

    const Local = struct {
        context_calls: usize = 0,

        fn dense(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn denseWithContext(ptr: *anyopaque, alloc: std.mem.Allocator, _: []const u8, texts: []const []const u8, context: EmbeddingRequestContext) ![][]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try context.check();
            try std.testing.expect(context.request.deadline_ns != null);
            try std.testing.expectEqual(@as(?u32, 3), context.dimensions);
            self.context_calls += 1;
            const vectors = try alloc.alloc([]f32, texts.len);
            errdefer alloc.free(vectors);
            var initialized: usize = 0;
            errdefer for (vectors[0..initialized]) |vector| alloc.free(vector);
            for (vectors) |*vector| {
                vector.* = try alloc.dupe(f32, &.{ 1, 2, 3 });
                initialized += 1;
            }
            return vectors;
        }

        fn sparse(_: *anyopaque, alloc: std.mem.Allocator, _: []const u8, _: []const []const u8) ![]db_embedder.SparseEmbedding {
            return try alloc.alloc(db_embedder.SparseEmbedding, 0);
        }
    };
    var local = Local{};
    var deadline_aware = try ManagedEmbedder.initFromIndexesJsonWithOptions(std.testing.allocator,
        \\{"semantic_idx":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/test"}}}
    , .{
        .antfly_provider = .{
            .ptr = &local,
            .embed_dense_texts = Local.dense,
            .embed_dense_texts_with_context = Local.denseWithContext,
            .embed_sparse_texts = Local.sparse,
        },
        .deadline_ns = monotonicNowNs() + std.time.ns_per_s,
    });
    defer deadline_aware.deinit();
    const local_vector = try deadline_aware.embedQuery(std.testing.allocator, "semantic_idx", "deadline aware");
    defer std.testing.allocator.free(local_vector);
    try std.testing.expectEqual(@as(usize, 1), local.context_calls);
}

pub fn testEmbeddingProviderResultValidation() !void {
    const valid_vector = [_]f32{ 0.25, -0.5 };
    const valid_batch = [_][]const f32{&valid_vector};
    try validateDenseBatch(&valid_batch, 1, 2);
    try std.testing.expectError(error.InvalidEmbeddingResponse, validateDenseBatch(&valid_batch, 2, 2));
    try std.testing.expectError(error.InvalidEmbeddingDimensions, validateDenseBatch(&valid_batch, 1, 3));

    const invalid_vector = [_]f32{ std.math.nan(f32), std.math.inf(f32) };
    try std.testing.expectError(error.InvalidEmbeddingResponse, validateDenseVector(&invalid_vector, 2));

    var sparse_indices = [_]u32{ 1, 3 };
    var sparse_values = [_]f32{ 0.5, std.math.inf(f32) };
    const sparse_batch = [_]db_embedder.SparseEmbedding{.{
        .indices = &sparse_indices,
        .values = &sparse_values,
    }};
    try std.testing.expectError(error.InvalidEmbeddingResponse, validateSparseBatch(&sparse_batch, 1));
    try std.testing.expectError(error.InvalidEmbeddingResponse, validateSparseBatch(&sparse_batch, 2));
    sparse_values[1] = 0.25;
    sparse_indices[1] = 1;
    try std.testing.expectError(error.InvalidEmbeddingResponse, validateSparseBatch(&sparse_batch, 1));
}

pub fn translateEmbeddingsIndexConfigJson(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    value: std.json.Value,
) ![]u8 {
    return try translateEmbeddingsIndexConfigJsonWithOptions(alloc, index_name, value, .{});
}

fn validateEmbeddingIndexSources(sources: []const indexes_openapi.ArtifactIndexSource) !void {
    if (sources.len > max_embedding_index_sources) return error.InvalidCreateTableRequest;
    for (sources, 0..) |source, i| {
        if (source.artifact.len == 0) return error.InvalidCreateTableRequest;
        for (sources[0..i]) |previous| {
            if (std.mem.eql(u8, previous.artifact, source.artifact)) return error.InvalidCreateTableRequest;
        }
    }
}

fn appendArtifactIndexSources(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    sources: []const indexes_openapi.ArtifactIndexSource,
) !void {
    try out.appendSlice(alloc, ",\"sources\":[");
    for (sources, 0..) |source, i| {
        if (i > 0) try out.append(alloc, ',');
        try out.appendSlice(alloc, "{\"artifact\":");
        try appendJsonString(alloc, out, source.artifact);
        try out.append(alloc, '}');
    }
    try out.append(alloc, ']');
}

pub fn embeddingSemanticProducerJsonAllocWithOptions(
    alloc: std.mem.Allocator,
    value: std.json.Value,
    options: InitOptions,
) ![]u8 {
    var parsed_cfg = try parseEmbeddingsIndexConfigFromValue(alloc, value);
    defer parsed_cfg.deinit();
    const cfg = parsed_cfg.value;
    const embedder_value = switch (value) {
        .object => |object| object.get("embedder") orelse return error.InvalidCreateTableRequest,
        else => return error.InvalidCreateTableRequest,
    };
    var original_cfg = parseEmbedderConfigFromValue(alloc, embedder_value) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidCreateTableRequest,
    };
    defer original_cfg.deinit(alloc);
    const provider = try parseEmbedderProvider(original_cfg);
    const connection = try EmbeddingConnection.resolve(original_cfg, provider, options);
    const embedder_cfg = if (connection) |selected| selected.effective(original_cfg) else original_cfg;
    if (embedder_cfg.model.len == 0 and provider != .antfly) return error.InvalidCreateTableRequest;
    const region = if (provider == .bedrock)
        try resolveBedrockRegion(alloc, embedder_cfg)
    else if (provider == .vertex)
        try resolveVertexLocation(alloc, embedder_cfg)
    else
        try alloc.dupe(u8, "");
    defer alloc.free(region);
    const project_id = if (provider == .vertex)
        if (embedder_cfg.project_id.len > 0)
            try alloc.dupe(u8, embedder_cfg.project_id)
        else
            (try vertex_provider.vertexProjectIdFromConfigAlloc(
                alloc,
                if (embedder_cfg.credentials_path.len > 0) embedder_cfg.credentials_path else null,
            )) orelse return error.InvalidCreateTableRequest
    else
        try alloc.dupe(u8, "");
    defer alloc.free(project_id);
    const endpoint = if (connection) |selected| try selected.endpoint(alloc, provider, embedder_cfg, region) else switch (provider) {
        .cloudflare => try embeddings_types.cloudflare.baseUrl(alloc, embedder_cfg.account_id, if (embedder_cfg.url.len > 0) embedder_cfg.url else null),
        .openai => try resolveOpenAiBaseUrl(alloc, embedder_cfg),
        .openrouter => try resolveOpenRouterBaseUrl(alloc, embedder_cfg),
        .ollama => try resolveOllamaBaseUrl(alloc, embedder_cfg),
        .bedrock => try resolveBedrockEndpoint(alloc, embedder_cfg, region),
        .cohere => try resolveCohereBaseUrl(alloc, embedder_cfg),
        .gemini => try resolveGeminiBaseUrl(alloc, embedder_cfg),
        .vertex => try resolveVertexBaseUrl(alloc, embedder_cfg, region),
        .antfly => if (shouldUseAntflyProvider(embedder_cfg, options))
            try alloc.dupe(u8, "antfly:embedded")
        else
            try resolveAntflyInferenceBaseUrl(alloc, embedder_cfg, options),
    };
    defer alloc.free(endpoint);
    if (credential_safety.containsSecretReference(endpoint) or credential_safety.urlContainsCredentials(endpoint))
        return error.InvalidCreateTableRequest;
    const SemanticProducer = struct {
        version: u8 = 2,
        provider: []const u8,
        model: []const u8,
        endpoint: []const u8,
        region: []const u8,
        project_id: ?[]const u8 = null,
        request_format: []const u8,
        task_encoding: ?[]const u8 = null,
        sparse: bool,
        input_type: []const u8,
        truncate: []const u8,
        query_input_type: ?[]const u8 = null,
        document_input_type: ?[]const u8 = null,
        query_instruction: ?[]const u8 = null,
        model_identity: ?[]const u8 = null,
    };
    return try std.json.Stringify.valueAlloc(alloc, SemanticProducer{
        .provider = @tagName(provider),
        .model = original_cfg.model,
        .endpoint = endpoint,
        .region = region,
        .project_id = if (project_id.len > 0) project_id else null,
        .request_format = embedder_cfg.request_format,
        .task_encoding = if (embedder_cfg.task_encoding.len > 0) embedder_cfg.task_encoding else null,
        .sparse = cfg.sparse orelse false,
        .input_type = embedder_cfg.input_type,
        .truncate = embedder_cfg.truncate,
        .query_input_type = if (embedder_cfg.query_input_type.len > 0) embedder_cfg.query_input_type else null,
        .document_input_type = if (embedder_cfg.document_input_type.len > 0) embedder_cfg.document_input_type else null,
        .query_instruction = if (embedder_cfg.query_instruction.len > 0) embedder_cfg.query_instruction else null,
        .model_identity = if (embedder_cfg.model_identity.len > 0) embedder_cfg.model_identity else null,
    }, .{ .emit_null_optional_fields = false });
}

/// Returns the durable, credential-free identity of the producer configured
/// for an embeddings index. Execution policy and declared dimensions are not
/// semantic producer properties and are validated independently.
pub fn embeddingSemanticProducerJsonAlloc(
    alloc: std.mem.Allocator,
    value: std.json.Value,
) ![]u8 {
    return try embeddingSemanticProducerJsonAllocWithOptions(alloc, value, .{});
}

/// Returns the admitted catalog identity when present, otherwise resolves the
/// effective identity for a new owner. Runtime translation and enrichment
/// collection must use this form so a storage node never reinterprets an
/// implicit endpoint using its own process environment.
pub fn embeddingCatalogSemanticProducerJsonAllocWithOptions(
    alloc: std.mem.Allocator,
    value: std.json.Value,
    options: InitOptions,
) ![]u8 {
    const root = switch (value) {
        .object => |object| object,
        else => return error.InvalidEmbeddingArtifactProducer,
    };
    const existing = root.get("semantic_producer") orelse
        return try embeddingSemanticProducerJsonAllocWithOptions(alloc, value, options);
    if (existing != .string or existing.string.len == 0)
        return error.InvalidEmbeddingArtifactProducer;

    var parsed_cfg = try parseEmbeddingsIndexConfigFromValue(alloc, value);
    defer parsed_cfg.deinit();
    const sparse = parsed_cfg.value.sparse orelse false;
    try validateCatalogOwnerSemanticIdentity(alloc, .{
        .sparse = sparse,
        .dimensions = null,
        .semantic_producer_json = existing.string,
        .index_value = value,
    });
    return try alloc.dupe(u8, existing.string);
}

fn normalizeEmbeddingCatalogSemanticProducerJsonWithOptions(
    alloc: std.mem.Allocator,
    value: std.json.Value,
    options: InitOptions,
) !?[]u8 {
    const root = switch (value) {
        .object => |object| object,
        else => return null,
    };
    const type_value = root.get("type") orelse return null;
    if (type_value != .string or !std.mem.eql(u8, type_value.string, "embeddings")) return null;
    var parsed_cfg = try parseEmbeddingsIndexConfigFromValue(alloc, value);
    defer parsed_cfg.deinit();
    if ((parsed_cfg.value.external orelse false) or root.get("embedder") == null) return null;

    // Once admitted, this is the stable credential-free identity used by
    // context-free metadata validation. Never regenerate an existing identity
    // from a different process's environment or deployment mode.
    if (root.get("semantic_producer") != null) {
        const existing = try embeddingCatalogSemanticProducerJsonAllocWithOptions(alloc, value, options);
        alloc.free(existing);
        return null;
    }

    const semantic_producer = try embeddingCatalogSemanticProducerJsonAllocWithOptions(alloc, value, options);
    defer alloc.free(semantic_producer);
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.append(alloc, '{');
    var first = true;
    var it = root.iterator();
    while (it.next()) |entry| {
        if (!first) try out.append(alloc, ',');
        first = false;
        try appendJsonString(alloc, &out, entry.key_ptr.*);
        try out.append(alloc, ':');
        const encoded = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(entry.value_ptr.*, .{})});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    if (!first) try out.append(alloc, ',');
    try out.appendSlice(alloc, "\"semantic_producer\":");
    try appendJsonString(alloc, &out, semantic_producer);
    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

pub fn translateEmbeddingsIndexConfigJsonWithOptions(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    value: std.json.Value,
    options: InitOptions,
) ![]u8 {
    var parsed_cfg = try parseEmbeddingsIndexConfigFromValue(alloc, value);
    defer parsed_cfg.deinit();
    const cfg = parsed_cfg.value;

    const root = switch (value) {
        .object => |object| object,
        else => return error.InvalidCreateTableRequest,
    };

    const sparse = cfg.sparse orelse false;
    const external = cfg.external orelse false;
    if (cfg.external_vector_space) |space| {
        if (!external or sparse or space.len == 0 or space.len > 4096) return error.InvalidCreateTableRequest;
    }
    const publication_policy = cfg.publication_policy orelse .progressive;
    if (external and cfg.coverage_policy != null) return error.InvalidCreateTableRequest;
    if (external and cfg.publication_policy != null) return error.InvalidCreateTableRequest;
    const semantic_producer_json = if (!external and root.get("embedder") != null)
        try embeddingCatalogSemanticProducerJsonAllocWithOptions(alloc, value, options)
    else
        null;
    defer if (semantic_producer_json) |raw| alloc.free(raw);

    if (root.get("summarizer") != null) return error.UnsupportedCreateTableRequest;
    const leann_algorithm = try denseAlgorithmIsLeann(root);
    if (sparse and leann_algorithm) return error.InvalidCreateTableRequest;
    if (root.get("lake_bulk_build")) |algorithm| {
        if (algorithm != .null) {
            if (sparse or leann_algorithm or algorithm != .string) return error.InvalidCreateTableRequest;
            const lloyd = std.mem.eql(u8, algorithm.string, "lloyd");
            const emeans = std.mem.eql(u8, algorithm.string, "emeans");
            if (!lloyd and !emeans) return error.InvalidCreateTableRequest;
            if (emeans and !std.mem.eql(u8, if (cfg.distance_metric) |metric| @tagName(metric) else @tagName(shared_vector.default_distance_metric), "l2_squared")) {
                return error.InvalidCreateTableRequest;
            }
        }
    }

    if (root.get("lake_bulk_build_max_input_bytes")) |limit| {
        if (limit != .integer or limit.integer <= 0) return error.InvalidCreateTableRequest;
        const algorithm = root.get("lake_bulk_build") orelse return error.InvalidCreateTableRequest;
        if (algorithm == .null) return error.InvalidCreateTableRequest;
    }

    const field_name = cfg.field;
    const template_value = cfg.template;
    const artifact_sources = cfg.sources orelse &.{};
    try validateEmbeddingIndexSources(artifact_sources);
    if (artifact_sources.len > 0 and
        (external or field_name != null or template_value != null or root.get("chunker") != null or
            root.get("embedding_name") != null or root.get("source_artifact_name") != null))
    {
        return error.InvalidCreateTableRequest;
    }

    const artifact_embedding_name = if (root.get("embedding_name")) |json_value| blk: {
        if (json_value != .string or json_value.string.len == 0) return error.InvalidCreateTableRequest;
        break :blk json_value.string;
    } else null;
    const artifact_source_name = if (root.get("source_artifact_name")) |json_value| blk: {
        if (json_value != .string or json_value.string.len == 0) return error.InvalidCreateTableRequest;
        break :blk json_value.string;
    } else null;
    if (artifact_embedding_name != null and external) return error.InvalidCreateTableRequest;
    if (artifact_source_name != null and artifact_embedding_name == null) return error.InvalidCreateTableRequest;
    if (artifact_embedding_name != null and (template_value != null or root.get("chunker") != null)) {
        return error.InvalidCreateTableRequest;
    }
    // Artifact-backed indexes consume vectors produced by the authoritative
    // enrichment; that enrichment, rather than the index, owns execution.
    const artifact_backed = artifact_sources.len > 0 or artifact_embedding_name != null;

    if (external) {
        if (field_name != null or template_value != null or root.get("embedder") != null) {
            return error.UnsupportedCreateTableRequest;
        }
    } else if (field_name == null and template_value == null and !artifact_backed) {
        return error.InvalidCreateTableRequest;
    }

    const source_field = if (artifact_sources.len > 0)
        "embedding"
    else if (field_name) |field|
        field
    else if (template_value != null)
        "body"
    else
        "embedding";

    const chunker_json = if (root.get("chunker")) |chunker_value| blk: {
        var chunker_cfg = try chunking_types.parseConfigFromValue(alloc, chunker_value);
        defer chunker_cfg.deinit(alloc);
        break :blk try chunking_types.stringifyAlloc(alloc, chunker_cfg);
    } else null;
    defer if (chunker_json) |raw| alloc.free(raw);

    if (sparse) {
        if (external) {
            var out = std.ArrayListUnmanaged(u8).empty;
            defer out.deinit(alloc);
            try out.appendSlice(alloc, "{\"field\":");
            try appendJsonString(alloc, &out, source_field);
            try out.appendSlice(alloc, ",\"external\":true");
            try appendCoveragePolicyIfPresent(alloc, &out, cfg.coverage_policy);
            try appendExecutionObjectIfPresent(alloc, &out, root);
            try out.append(alloc, '}');
            return try out.toOwnedSlice(alloc);
        }

        const embedder_value = root.get("embedder");
        const embedder_json = if (embedder_value) |embedder| blk: {
            var embedder_cfg = try parseEmbedderConfigFromValue(alloc, embedder);
            defer embedder_cfg.deinit(alloc);
            if (embedder_cfg.model.len == 0) return error.InvalidCreateTableRequest;
            _ = parseEmbedderProvider(embedder_cfg) catch return error.UnsupportedCreateTableRequest;
            break :blk try stringifyManagedEmbedderConfigAlloc(alloc, embedder_cfg, embedder, semantic_producer_json, options.inference_api_url, options.inference_api_key);
        } else null;
        defer if (embedder_json) |raw| alloc.free(raw);
        if (embedder_json == null and !artifact_backed) return error.InvalidCreateTableRequest;

        var out = std.ArrayListUnmanaged(u8).empty;
        defer out.deinit(alloc);

        try out.appendSlice(alloc, "{\"field\":");
        try appendJsonString(alloc, &out, source_field);
        try appendPublicationPolicy(alloc, &out, publication_policy);
        try appendCoveragePolicyIfPresent(alloc, &out, cfg.coverage_policy);
        if (cfg.top_k) |top_k| {
            try out.appendSlice(alloc, ",\"top_k\":");
            const top_k_json = try std.fmt.allocPrint(alloc, "{d}", .{top_k});
            defer alloc.free(top_k_json);
            try out.appendSlice(alloc, top_k_json);
        }
        if (cfg.min_weight) |min_weight| {
            try out.appendSlice(alloc, ",\"min_weight\":");
            const min_weight_json = try std.fmt.allocPrint(alloc, "{d}", .{min_weight});
            defer alloc.free(min_weight_json);
            try out.appendSlice(alloc, min_weight_json);
        }
        if (cfg.chunk_size) |chunk_size| {
            try out.appendSlice(alloc, ",\"chunk_size\":");
            const chunk_size_json = try std.fmt.allocPrint(alloc, "{d}", .{chunk_size});
            defer alloc.free(chunk_size_json);
            try out.appendSlice(alloc, chunk_size_json);
        }
        if (artifact_sources.len > 0) {
            try appendArtifactIndexSources(alloc, &out, artifact_sources);
        } else if (artifact_embedding_name) |embedding_name| {
            try out.appendSlice(alloc, ",\"embedding_name\":");
            try appendJsonString(alloc, &out, embedding_name);
        } else {
            try out.appendSlice(alloc, ",\"generator\":{\"kind\":\"sparse_embedding\",\"source_field\":");
            try appendJsonString(alloc, &out, source_field);
            if (template_value) |source_template| {
                try out.appendSlice(alloc, ",\"source_template\":");
                try appendJsonString(alloc, &out, source_template);
            }
            try out.appendSlice(alloc, ",\"artifact_name\":");
            const artifact_name = try index_metadata.embeddingChunkNameAlloc(alloc, index_name);
            defer alloc.free(artifact_name);
            try appendJsonString(alloc, &out, artifact_name);
            try out.appendSlice(alloc, ",\"embedding_name\":");
            try appendJsonString(alloc, &out, index_name);
            if (chunker_json) |chunker| {
                try out.appendSlice(alloc, ",\"chunker\":");
                try out.appendSlice(alloc, chunker);
            }
            try out.append(alloc, '}');
        }
        if (embedder_json) |embedder| {
            try out.appendSlice(alloc, ",\"embedder\":");
            try out.appendSlice(alloc, embedder);
        }
        if (semantic_producer_json) |producer| {
            try out.appendSlice(alloc, ",\"semantic_producer\":");
            try appendJsonString(alloc, &out, producer);
        }
        try appendExecutionObjectIfPresent(alloc, &out, root);
        try out.append(alloc, '}');
        return try out.toOwnedSlice(alloc);
    }

    const metric = if (cfg.distance_metric) |distance_metric| @tagName(distance_metric) else @tagName(shared_vector.default_distance_metric);

    const embedder_value = root.get("embedder");
    const embedder_json = if (embedder_value) |embedder| blk: {
        var embedder_cfg = try parseEmbedderConfigFromValue(alloc, embedder);
        defer embedder_cfg.deinit(alloc);
        _ = try parseEmbedderProvider(embedder_cfg);
        if (embedder_cfg.model.len == 0) return error.InvalidCreateTableRequest;
        break :blk try stringifyManagedEmbedderConfigAlloc(alloc, embedder_cfg, embedder, semantic_producer_json, options.inference_api_url, options.inference_api_key);
    } else null;
    defer if (embedder_json) |raw| alloc.free(raw);
    // A strict, explicitly dimensioned array of primary values needs no
    // producer. Keep external submissions and generated artifacts on their
    // original paths. Never synthesize an embedding name for direct fields.
    const direct = !external and embedder_json == null and chunker_json == null and !artifact_backed;
    if (direct and (field_name == null or field_name.?.len == 0 or template_value != null or
        cfg.coverage_policy != .strict or leann_algorithm or root.get("generator") != null or cfg.publication_policy != null))
        return error.InvalidCreateTableRequest;

    const dims = if (embedder_value) |embedder|
        try resolveEmbeddingDimensionsForManagedConfig(alloc, index_name, cfg, embedder, options)
    else
        try resolveDeclaredEmbeddingDimensionsRequired(cfg);
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);

    try out.appendSlice(alloc, "{\"field\":");
    try appendJsonString(alloc, &out, source_field);
    try out.appendSlice(alloc, ",\"dims\":");
    const dims_json = try std.fmt.allocPrint(alloc, "{d}", .{dims});
    defer alloc.free(dims_json);
    try out.appendSlice(alloc, dims_json);
    try out.appendSlice(alloc, ",\"metric\":");
    try appendJsonString(alloc, &out, metric);
    // Dropping stored vectors relies on re-embedding candidates from the
    // document's own field or template (re-chunked the way the producer
    // chunks it), so it needs the index's embedder: no external vectors or
    // artifacts from other enrichments. `auto` keeps media-derived vectors
    // itself; `transient` drops everything, so its chunker must be text-only.
    const owns_input = !external and !artifact_backed and embedder_json != null;
    const text_only_chunks = if (root.get("chunker")) |chunker| textOnlyChunker(chunker) else true;
    if (leann_algorithm) try appendLeannIndexConfig(alloc, &out, root, .{
        .auto = owns_input,
        .transient = owns_input and text_only_chunks,
    });
    if (direct) {
        // SQL preimages, change replay and exact tenant reranking read
        // the authored array independently of the HBC generation.
        try out.appendSlice(alloc, ",\"retain_primary_field\":true");
    } else if (artifact_sources.len > 0) {
        try appendArtifactIndexSources(alloc, &out, artifact_sources);
    } else {
        try out.appendSlice(alloc, ",\"embedding_name\":");
        try appendJsonString(alloc, &out, artifact_embedding_name orelse index_name);
    }
    if (!external and !direct) try appendPublicationPolicy(alloc, &out, publication_policy);
    try appendCoveragePolicyIfPresent(alloc, &out, cfg.coverage_policy);

    if (direct or artifact_backed) {
        // Direct fields and explicit artifact outputs have no index-owned producer.
    } else if (!external) {
        try out.appendSlice(alloc, ",\"generator\":{\"kind\":\"dense_embedding\",\"source_field\":");
        try appendJsonString(alloc, &out, source_field);
        if (template_value) |source_template| {
            try out.appendSlice(alloc, ",\"source_template\":");
            try appendJsonString(alloc, &out, source_template);
        }
        try out.appendSlice(alloc, ",\"artifact_name\":");
        const artifact_name = try index_metadata.embeddingChunkNameAlloc(alloc, index_name);
        defer alloc.free(artifact_name);
        try appendJsonString(alloc, &out, artifact_name);
        try out.appendSlice(alloc, ",\"embedding_name\":");
        try appendJsonString(alloc, &out, index_name);
        if (chunker_json) |chunker| {
            try out.appendSlice(alloc, ",\"chunker\":");
            try out.appendSlice(alloc, chunker);
        }
        try out.append(alloc, '}');
    } else {
        try out.appendSlice(alloc, ",\"external\":true");
        if (cfg.external_vector_space) |space| {
            try out.appendSlice(alloc, ",\"external_vector_space\":");
            try appendJsonString(alloc, &out, space);
        }
    }

    if (embedder_json) |embedder| {
        try out.appendSlice(alloc, ",\"embedder\":");
        try out.appendSlice(alloc, embedder);
    }
    if (semantic_producer_json) |producer| {
        try out.appendSlice(alloc, ",\"semantic_producer\":");
        try appendJsonString(alloc, &out, producer);
    }

    // LEANN carries its code width inside its own config block.
    if (!leann_algorithm) try appendDenseQuantizationIfPresent(alloc, &out, root, dims);
    try appendExecutionObjectIfPresent(alloc, &out, root);
    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

/// Reads the public `algorithm` / `leann` fields. Returns whether the dense
/// index uses LEANN. A `leann` block requires `algorithm: "leann"`.
fn denseAlgorithmIsLeann(root: std.json.ObjectMap) !bool {
    const leann = if (root.get("algorithm")) |algorithm| blk: {
        if (algorithm != .string) return error.InvalidCreateTableRequest;
        if (std.mem.eql(u8, algorithm.string, "leann")) break :blk true;
        if (std.mem.eql(u8, algorithm.string, "hbc")) break :blk false;
        return error.InvalidCreateTableRequest;
    } else false;
    if (root.get("leann") != null and !leann) return error.InvalidCreateTableRequest;
    return leann;
}

/// Whether a chunker's vectors can be reproduced from chunk text alone:
/// fixed text chunking, with no audio windows, media policy, model outputs
/// or chunk embedding targets (those embed media parts or carry vectors the
/// re-embedder cannot recompute).
fn textOnlyChunker(chunker: std.json.Value) bool {
    if (chunker != .object) return false;
    for ([_][]const u8{ "audio", "policy", "outputs", "embedding" }) |key| {
        if (chunker.object.get(key)) |value| if (value != .null) return false;
    }
    if (chunker.object.get("model")) |model| {
        if (model != .string) return false;
        const fixed = [_][]const u8{ "fixed", "fixed_bert", "fixed_bpe", "fixed-bert-tokenizer" };
        for (fixed) |name| {
            if (std.mem.eql(u8, model.string, name)) return true;
        }
        return false;
    }
    return true;
}

/// Mirrors `leann.Config.default_rabitq_bits` (this module does not depend on
/// the vector index library).
const leann_default_rabitq_bits: i64 = 4;

/// Emits the normalized internal `"algorithm":"leann","leann":{...}` fields,
/// validating the public LeannIndexConfig ranges. Every knob is written so
/// the stored config (and its hash) is explicit. The code width comes from the
/// dense index's top-level `quantization_bits`, shared with HBC; HBC's
/// `quantization_refine` does not apply, since LEANN's error bounds already
/// decide which candidates get exact distances.
/// Which `vector_storage` modes an index's input allows besides `persistent`.
const LeannStorageAllowed = struct { auto: bool, transient: bool };

fn appendLeannIndexConfig(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), root: std.json.ObjectMap, allowed: LeannStorageAllowed) !void {
    var max_degree: i64 = 30;
    var quantizer: []const u8 = "rabitq";
    var search_ef: i64 = 0;
    var bound_scale: f64 = 1.0;
    var batch_size: i64 = 0;
    var reembed_budget_ms: i64 = 0;
    var media_vectors: []const u8 = "full";
    var quantization_bits: i64 = 0;
    var vector_storage: ?[]const u8 = null;
    if (root.get("leann")) |leann| {
        if (leann != .object) return error.InvalidCreateTableRequest;
        var it = leann.object.iterator();
        while (it.next()) |entry| {
            const key = entry.key_ptr.*;
            const value = entry.value_ptr.*;
            if (std.mem.eql(u8, key, "max_degree")) {
                max_degree = try jsonIntegerInRange(value, 4, 128);
            } else if (std.mem.eql(u8, key, "quantizer")) {
                if (value != .string) return error.InvalidCreateTableRequest;
                if (!std.mem.eql(u8, value.string, "rabitq") and !std.mem.eql(u8, value.string, "pq")) return error.InvalidCreateTableRequest;
                quantizer = value.string;
            } else if (std.mem.eql(u8, key, "search_ef")) {
                search_ef = try jsonIntegerInRange(value, 0, 4096);
            } else if (std.mem.eql(u8, key, "bound_scale")) {
                bound_scale = switch (value) {
                    .integer => |v| @floatFromInt(v),
                    .float => |v| v,
                    else => return error.InvalidCreateTableRequest,
                };
                if (!(bound_scale >= 0 and bound_scale <= 8)) return error.InvalidCreateTableRequest;
            } else if (std.mem.eql(u8, key, "batch_size")) {
                batch_size = try jsonIntegerInRange(value, 0, 1024);
            } else if (std.mem.eql(u8, key, "reembed_budget_ms")) {
                reembed_budget_ms = try jsonIntegerInRange(value, 0, 600_000);
            } else if (std.mem.eql(u8, key, "media_vectors")) {
                if (value != .string) return error.InvalidCreateTableRequest;
                if (!std.mem.eql(u8, value.string, "full") and !std.mem.eql(u8, value.string, "int8")) return error.InvalidCreateTableRequest;
                media_vectors = value.string;
            } else if (std.mem.eql(u8, key, "vector_storage")) {
                if (value != .string) return error.InvalidCreateTableRequest;
                if (!std.mem.eql(u8, value.string, "auto") and !std.mem.eql(u8, value.string, "transient") and !std.mem.eql(u8, value.string, "persistent")) return error.InvalidCreateTableRequest;
                vector_storage = value.string;
            } else return error.InvalidCreateTableRequest;
        }
    }
    if (root.get("quantization_bits")) |value| quantization_bits = try jsonIntegerInRange(value, 1, 8);
    if (root.get("quantization_refine") != null) return error.InvalidCreateTableRequest;
    // Unset picks the quantizer's default. PQ codes have no bit width above 1.
    const rabitq = std.mem.eql(u8, quantizer, "rabitq");
    if (!rabitq and quantization_bits > 1) return error.InvalidCreateTableRequest;
    if (quantization_bits == 0) quantization_bits = if (rabitq) leann_default_rabitq_bits else 1;
    // Dropping vectors rebuilds graphs from RaBitQ codes, so PQ keeps them.
    // `auto` is the default wherever the index owns its input: it drops the
    // vectors re-embedding can reproduce from text and keeps the rest.
    const auto_allowed = allowed.auto and rabitq;
    const transient_allowed = allowed.transient and rabitq;
    if (vector_storage) |requested| {
        if (std.mem.eql(u8, requested, "transient") and !transient_allowed) return error.InvalidCreateTableRequest;
        if (std.mem.eql(u8, requested, "auto") and !auto_allowed) return error.InvalidCreateTableRequest;
    }
    const resolved_storage = vector_storage orelse if (auto_allowed) "auto" else "persistent";
    // int8 copies replace vectors only where vectors are dropped at all.
    if (std.mem.eql(u8, media_vectors, "int8") and std.mem.eql(u8, resolved_storage, "persistent")) return error.InvalidCreateTableRequest;
    const json = try std.fmt.allocPrint(
        alloc,
        ",\"algorithm\":\"leann\",\"leann\":{{\"max_degree\":{d},\"quantizer\":\"{s}\",\"quantization_bits\":{d},\"vector_storage\":\"{s}\",\"search_ef\":{d},\"bound_scale\":{d},\"batch_size\":{d},\"reembed_budget_ms\":{d},\"media_vectors\":\"{s}\"}}",
        .{ max_degree, quantizer, quantization_bits, resolved_storage, search_ef, bound_scale, batch_size, reembed_budget_ms, media_vectors },
    );
    defer alloc.free(json);
    try out.appendSlice(alloc, json);
}

fn jsonIntegerInRange(value: std.json.Value, min: i64, max: i64) !i64 {
    if (value != .integer or value.integer < min or value.integer > max) return error.InvalidCreateTableRequest;
    return value.integer;
}

test "managed embedder translates leann algorithm into dense config" {
    const alloc = std.testing.allocator;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"external":true,"dimension":4,"distance_metric":"cosine","algorithm":"leann","leann":{"max_degree":16,"bound_scale":1.5}}
    , .{});
    defer parsed.deinit();
    const out = try translateEmbeddingsIndexConfigJsonWithOptions(alloc, "docs", parsed.value, .{});
    defer alloc.free(out);
    try std.testing.expect(std.mem.indexOf(u8, out, "\"algorithm\":\"leann\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "\"max_degree\":16") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "\"quantizer\":\"rabitq\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "\"quantization_bits\":4") != null);
    // External vectors cannot be re-embedded, so they stay persistent.
    try std.testing.expect(std.mem.indexOf(u8, out, "\"vector_storage\":\"persistent\"") != null);

    for ([_][2][]const u8{
        // An embedder-backed field index defaults to auto storage.
        .{
            \\{"field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/test"},"algorithm":"leann"}
            ,
            "\"vector_storage\":\"auto\"",
        },
        .{
            \\{"field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/test"},"algorithm":"leann","leann":{"vector_storage":"persistent"}}
            ,
            "\"vector_storage\":\"persistent\"",
        },
        .{
            \\{"field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/test"},"algorithm":"leann","leann":{"reembed_budget_ms":250}}
            ,
            "\"reembed_budget_ms\":250",
        },
        .{
            \\{"template":"{{remoteMedia url=image_url}}","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/test"},"algorithm":"leann","leann":{"media_vectors":"int8"}}
            ,
            "\"media_vectors\":\"int8\"",
        },
        // PQ graphs rebuild from vectors, so they keep them.
        .{
            \\{"field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/test"},"algorithm":"leann","leann":{"quantizer":"pq"}}
            ,
            "\"vector_storage\":\"persistent\"",
        },
        // Text chunks are re-chunked and re-embedded like whole documents.
        .{
            \\{"field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/test"},"chunker":{"provider":"antfly","model":"fixed","text":{"target_tokens":64}},"algorithm":"leann"}
            ,
            "\"vector_storage\":\"auto\"",
        },
        .{
            \\{"field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/test"},"chunker":{"provider":"antfly","model":"fixed","text":{"target_tokens":64}},"algorithm":"leann","leann":{"vector_storage":"transient"}}
            ,
            "\"vector_storage\":\"transient\"",
        },
        // Audio windows and media templates default to auto too: auto keeps
        // the media-derived vectors it cannot re-embed.
        .{
            \\{"field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/test"},"chunker":{"provider":"antfly","audio":{"window_duration_ms":30000}},"algorithm":"leann"}
            ,
            "\"vector_storage\":\"auto\"",
        },
        .{
            \\{"template":"{{#if image_url}}{{remoteMedia url=image_url}}{{/if}}","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/test"},"algorithm":"leann"}
            ,
            "\"vector_storage\":\"auto\"",
        },
    }) |case| {
        var p = try std.json.parseFromSlice(std.json.Value, alloc, case[0], .{});
        defer p.deinit();
        const translated = try translateEmbeddingsIndexConfigJsonWithOptions(alloc, "docs", p.value, .{});
        defer alloc.free(translated);
        try std.testing.expect(std.mem.indexOf(u8, translated, case[1]) != null);
    }

    for ([_][2][]const u8{
        .{
            \\{"external":true,"dimension":4,"algorithm":"leann","quantization_bits":2}
            ,
            "\"quantization_bits\":2",
        },
        .{
            \\{"external":true,"dimension":4,"algorithm":"leann","leann":{"quantizer":"pq"}}
            ,
            "\"quantization_bits\":1",
        },
    }) |case| {
        var p = try std.json.parseFromSlice(std.json.Value, alloc, case[0], .{});
        defer p.deinit();
        const translated = try translateEmbeddingsIndexConfigJsonWithOptions(alloc, "docs", p.value, .{});
        defer alloc.free(translated);
        try std.testing.expect(std.mem.indexOf(u8, translated, case[1]) != null);
    }

    for ([_][]const u8{
        \\{"external":true,"dimension":4,"leann":{"max_degree":16}}
        ,
        \\{"external":true,"dimension":4,"algorithm":"leann","leann":{"max_degree":2}}
        ,
        \\{"external":true,"dimension":4,"algorithm":"faiss"}
        ,
        \\{"external":true,"sparse":true,"algorithm":"leann"}
        ,
        \\{"external":true,"dimension":4,"algorithm":"leann","quantization_bits":9}
        ,
        \\{"external":true,"dimension":4,"algorithm":"leann","quantization_bits":4,"leann":{"quantizer":"pq"}}
        ,
        // The bit width is top-level now, shared with HBC.
        \\{"external":true,"dimension":4,"algorithm":"leann","leann":{"quantization_bits":2}}
        ,
        // quantization_refine is HBC-only.
        \\{"external":true,"dimension":4,"algorithm":"leann","quantization_refine":"all"}
        ,
        \\{"external":true,"dimension":4,"algorithm":"leann","leann":{"vector_storage":"transient"}}
        ,
        // External vectors cannot be re-embedded at all.
        \\{"external":true,"dimension":4,"algorithm":"leann","leann":{"vector_storage":"auto"}}
        ,
        // int8 copies need dropped vectors to replace.
        \\{"field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/test"},"algorithm":"leann","leann":{"vector_storage":"persistent","media_vectors":"int8"}}
        ,
        \\{"field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/test"},"algorithm":"leann","leann":{"quantizer":"pq","vector_storage":"auto"}}
        ,
        \\{"field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/test"},"algorithm":"leann","leann":{"quantizer":"pq","vector_storage":"transient"}}
        ,
        \\{"field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/test"},"algorithm":"leann","leann":{"vector_storage":"sometimes"}}
        ,
        \\{"field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/test"},"chunker":{"provider":"antfly","audio":{"window_duration_ms":30000}},"algorithm":"leann","leann":{"vector_storage":"transient"}}
        ,
    }) |bad| {
        var p = try std.json.parseFromSlice(std.json.Value, alloc, bad, .{});
        defer p.deinit();
        // Unknown enum values fail typed parsing (InvalidEnumTag) before the
        // LEANN checks run; either rejection is fine.
        if (translateEmbeddingsIndexConfigJsonWithOptions(alloc, "docs", p.value, .{})) |translated| {
            alloc.free(translated);
            return error.TestExpectedError;
        } else |_| {}
    }
}

/// Copies the public dense `quantization_bits` (1..8) and
/// `quantization_refine` into the internal HBC config, validating them.
fn appendDenseQuantizationIfPresent(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    root: std.json.ObjectMap,
    dims: anytype,
) !void {
    if (root.get("quantization_bits")) |value| {
        if (value != .integer or value.integer < 1 or value.integer > 8) return error.InvalidCreateTableRequest;
        // Extended codes need at least two dimensions.
        if (value.integer > 1 and dims < 2) return error.InvalidCreateTableRequest;
        const encoded = try std.fmt.allocPrint(alloc, ",\"quantization_bits\":{d}", .{value.integer});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    if (root.get("quantization_refine")) |value| {
        if (value != .string or std.meta.stringToEnum(indexes_openapi.QuantizationRefine, value.string) == null)
            return error.InvalidCreateTableRequest;
        try out.appendSlice(alloc, ",\"quantization_refine\":");
        try appendJsonString(alloc, out, value.string);
    }
}

fn normalizeAntflyChunkerDefaultModelJson(
    alloc: std.mem.Allocator,
    value: std.json.Value,
) !?[]u8 {
    const root = switch (value) {
        .object => |object| object,
        else => return null,
    };
    const type_value = root.get("type") orelse return null;
    if (type_value != .string or !std.mem.eql(u8, type_value.string, "embeddings")) return null;

    const chunker = switch (root.get("chunker") orelse return null) {
        .object => |object| object,
        else => return null,
    };
    const provider = chunker.get("provider") orelse return null;
    if (provider != .string or !std.mem.eql(u8, provider.string, "antfly")) return null;
    // Preserve explicit values, including null, so validation can reject them
    // instead of silently changing caller intent.
    if (chunker.get("model") != null) return null;

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.append(alloc, '{');
    var first_root_field = true;
    var root_it = root.iterator();
    while (root_it.next()) |entry| {
        if (!first_root_field) try out.append(alloc, ',');
        first_root_field = false;
        try appendJsonString(alloc, &out, entry.key_ptr.*);
        try out.append(alloc, ':');
        if (!std.mem.eql(u8, entry.key_ptr.*, "chunker")) {
            const encoded = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(entry.value_ptr.*, .{})});
            defer alloc.free(encoded);
            try out.appendSlice(alloc, encoded);
            continue;
        }

        try out.append(alloc, '{');
        var first_chunker_field = true;
        var chunker_it = chunker.iterator();
        while (chunker_it.next()) |chunker_entry| {
            if (!first_chunker_field) try out.append(alloc, ',');
            first_chunker_field = false;
            try appendJsonString(alloc, &out, chunker_entry.key_ptr.*);
            try out.append(alloc, ':');
            const encoded = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(chunker_entry.value_ptr.*, .{})});
            defer alloc.free(encoded);
            try out.appendSlice(alloc, encoded);
        }
        if (!first_chunker_field) try out.append(alloc, ',');
        try out.appendSlice(alloc, "\"model\":\"fixed\"}");
    }
    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

fn normalizeEmbeddingsIndexDimensionOnlyJsonWithOptions(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    value: std.json.Value,
    catalog_root: std.json.Value,
    options: InitOptions,
    owner_already_admitted: bool,
) !?[]u8 {
    const root = switch (value) {
        .object => |object| object,
        else => return null,
    };
    const type_value = root.get("type") orelse return null;
    if (type_value != .string or !std.mem.eql(u8, type_value.string, "embeddings")) return null;

    var parsed_cfg = try parseEmbeddingsIndexConfigFromValue(alloc, value);
    defer parsed_cfg.deinit();
    const cfg = parsed_cfg.value;
    const sparse = cfg.sparse orelse false;
    const validation_value = root.get("validation");
    const validation = try parseDimensionProbeValidation(root);
    const declared_dims = try resolveDeclaredEmbeddingDimensions(cfg);

    // Revalidating an already-admitted catalog must not turn an unrelated
    // mutation into a provider health check. Dense owners with a durable
    // dimension and sparse owners have no missing shape to discover; the
    // semantic-producer pass below can stamp or validate their identity
    // without invoking the provider. New public owners still take the strict
    // path before they are merged into an admitted catalog.
    if (validation_value == null and root.get("embedder") != null and
        (root.get("semantic_producer") != null or owner_already_admitted) and
        (sparse or declared_dims != null))
    {
        return null;
    }

    const external = cfg.external orelse false;
    const embedder_value = root.get("embedder");
    if (external) {
        if (validation_value != null) return error.InvalidCreateTableRequest;
        if (!sparse) _ = try resolveDeclaredEmbeddingDimensionsRequired(cfg);
        return null;
    }
    if (sparse) {
        if (validation_value != null) return error.InvalidCreateTableRequest;
        const has_artifact_sources = if (cfg.sources) |sources|
            sources.len > 0
        else
            false;
        const artifact_backed = has_artifact_sources or cfg.embedding_name != null;
        const embedder = embedder_value orelse {
            if (artifact_backed) return null;
            return error.InvalidCreateTableRequest;
        };
        try validateSparseEmbeddingForManagedConfig(alloc, index_name, cfg, embedder, options);
        return null;
    }

    if (validation == .defer_probe and declared_dims == null) return error.InvalidCreateTableRequest;
    // Chunker-only dense indexes consume caller-supplied chunk embeddings and
    // have no embedding provider to probe. Their declared dimension remains
    // authoritative; the subsequent config translation validates that a
    // chunker is actually present.
    const dims = if (embedder_value) |embedder|
        try resolveEmbeddingDimensionsForManagedConfigWithValidation(alloc, index_name, cfg, embedder, options, validation)
    else blk: {
        if (validation_value != null) return error.InvalidCreateTableRequest;
        if (declared_dims) |_| return null;
        break :blk try resolveArtifactBackedEmbeddingDimensions(value, catalog_root, cfg);
    };
    if (cfg.dimension != null and validation_value == null) return null;

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.append(alloc, '{');
    var first = true;
    var it = root.iterator();
    while (it.next()) |entry| {
        if (std.mem.eql(u8, entry.key_ptr.*, "dimension")) continue;
        if (std.mem.eql(u8, entry.key_ptr.*, "validation")) continue;
        if (!first) try out.append(alloc, ',');
        first = false;
        try appendJsonString(alloc, &out, entry.key_ptr.*);
        try out.append(alloc, ':');
        const encoded = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(entry.value_ptr.*, .{})});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    if (!first) try out.append(alloc, ',');
    try out.appendSlice(alloc, "\"dimension\":");
    const dims_json = try std.fmt.allocPrint(alloc, "{d}", .{dims});
    defer alloc.free(dims_json);
    try out.appendSlice(alloc, dims_json);
    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

pub fn normalizeEmbeddingsIndexDimensionJsonWithOptions(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    value: std.json.Value,
    options: InitOptions,
) !?[]u8 {
    return try normalizeEmbeddingsIndexDimensionJsonForCatalogWithOptions(alloc, index_name, value, value, options);
}

pub fn normalizeEmbeddingsIndexDimensionJsonForCatalogWithOptions(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    value: std.json.Value,
    catalog_root: std.json.Value,
    options: InitOptions,
) !?[]u8 {
    return try normalizeEmbeddingsIndexDimensionJsonForCatalogInternal(
        alloc,
        index_name,
        value,
        catalog_root,
        options,
        false,
    );
}

/// Normalize an owner that has already crossed public admission. This mode
/// migrates durable producer identity and resolves artifact-derived dimensions
/// without re-probing providers whose dense/sparse shape is already durable.
pub fn normalizeAdmittedEmbeddingsIndexDimensionJsonForCatalogWithOptions(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    value: std.json.Value,
    catalog_root: std.json.Value,
    options: InitOptions,
) !?[]u8 {
    return try normalizeEmbeddingsIndexDimensionJsonForCatalogInternal(
        alloc,
        index_name,
        value,
        catalog_root,
        options,
        true,
    );
}

/// Resolve defaults only at public admission. Catalog reloads and artifact
/// identities must never inherit new semantic defaults after an upgrade.
fn normalizeGoogleEmbeddingDefaultsJson(alloc: std.mem.Allocator, value: std.json.Value) !?[]u8 {
    if (value != .object or value.object.contains("semantic_producer")) return null;
    const kind = value.object.get("type") orelse return null;
    if (kind != .string or !std.mem.eql(u8, kind.string, "embeddings")) return null;
    const embedder = value.object.get("embedder") orelse return null;
    if (embedder != .object) return null;
    const provider = embedder.object.get("provider") orelse return null;
    if (provider != .string or (!std.mem.eql(u8, provider.string, "vertex") and !std.mem.eql(u8, provider.string, "gemini"))) return null;
    const raw = try std.json.Stringify.valueAlloc(alloc, value, .{});
    defer alloc.free(raw);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{ .allocate = .alloc_always });
    defer parsed.deinit();
    const arena = parsed.arena.allocator();
    const config = &parsed.value.object.getPtr("embedder").?.object;
    var changed = false;
    const setDefault = struct {
        fn put(a: std.mem.Allocator, object: *std.json.ObjectMap, key: []const u8, text: []const u8) !bool {
            if (object.get(key)) |existing| {
                if (existing != .string or existing.string.len > 0) return false;
            }
            try object.put(a, key, .{ .string = text });
            return true;
        }
    }.put;
    changed = try setDefault(arena, config, "model", "gemini-embedding-2") or changed;
    changed = try setDefault(arena, config, "request_format", "embed_content") or changed;
    const format = config.get("request_format").?;
    if (format != .string) return error.InvalidEmbedderConfig;
    changed = try setDefault(arena, config, "task_encoding", if (std.mem.eql(u8, format.string, "embed_content")) "prompt" else "task_type") or changed;
    if (std.mem.eql(u8, provider.string, "vertex") and std.mem.eql(u8, format.string, "embed_content")) {
        const location: []const u8 = if (resolveOptionalEnv(arena, "GOOGLE_CLOUD_LOCATION")) |configured| configured else "global";
        changed = try setDefault(arena, config, "location", location) or changed;
    }
    if (!changed) return null;
    return try std.json.Stringify.valueAlloc(alloc, parsed.value, .{});
}

fn normalizeEmbeddingsIndexDimensionJsonForCatalogInternal(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    value: std.json.Value,
    catalog_root: std.json.Value,
    options: InitOptions,
    owner_already_admitted: bool,
) !?[]u8 {
    if (!owner_already_admitted) {
        if (try normalizeGoogleEmbeddingDefaultsJson(alloc, value)) |raw| {
            errdefer alloc.free(raw);
            var parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{});
            defer parsed.deinit();
            if (try normalizeEmbeddingsIndexDimensionJsonForCatalogInternal(alloc, index_name, parsed.value, catalog_root, options, false)) |normalized| {
                alloc.free(raw);
                return normalized;
            }
            return raw;
        }
    }
    if (try normalizeEmbeddingsIndexDimensionOnlyJsonWithOptions(
        alloc,
        index_name,
        value,
        catalog_root,
        options,
        owner_already_admitted,
    )) |normalized_dimension| {
        errdefer alloc.free(normalized_dimension);
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, normalized_dimension, .{});
        defer parsed.deinit();
        if (try normalizeAntflyChunkerDefaultModelJson(alloc, parsed.value)) |normalized_defaults| {
            alloc.free(normalized_dimension);
            errdefer alloc.free(normalized_defaults);
            var defaults_parsed = try std.json.parseFromSlice(std.json.Value, alloc, normalized_defaults, .{});
            defer defaults_parsed.deinit();
            if (try normalizeEmbeddingCatalogSemanticProducerJsonWithOptions(alloc, defaults_parsed.value, options)) |normalized_semantic| {
                alloc.free(normalized_defaults);
                return normalized_semantic;
            }
            return normalized_defaults;
        }
        if (try normalizeEmbeddingCatalogSemanticProducerJsonWithOptions(alloc, parsed.value, options)) |normalized_semantic| {
            alloc.free(normalized_dimension);
            return normalized_semantic;
        }
        return normalized_dimension;
    }
    if (try normalizeAntflyChunkerDefaultModelJson(alloc, value)) |normalized_defaults| {
        errdefer alloc.free(normalized_defaults);
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, normalized_defaults, .{});
        defer parsed.deinit();
        if (try normalizeEmbeddingCatalogSemanticProducerJsonWithOptions(alloc, parsed.value, options)) |normalized_semantic| {
            alloc.free(normalized_defaults);
            return normalized_semantic;
        }
        return normalized_defaults;
    }
    return try normalizeEmbeddingCatalogSemanticProducerJsonWithOptions(alloc, value, options);
}

fn managedEntryProvidesLookup(entry: *const ManagedEmbeddingEntry, name: []const u8) bool {
    if (std.mem.eql(u8, entry.index_name, name)) return true;
    if (entry.embedding_name.len > 0 and std.mem.eql(u8, entry.embedding_name, name)) return true;
    for (entry.embedding_names) |embedding_name| {
        if (std.mem.eql(u8, embedding_name, name)) return true;
    }
    for (entry.lookup_aliases) |alias| {
        if (std.mem.eql(u8, alias, name)) return true;
    }
    return false;
}

fn managedEntryIndexForArtifact(entries: []const ManagedEmbeddingEntry, name: []const u8) ?usize {
    for (entries, 0..) |*entry, i| {
        if (entry.embedding_name.len > 0 and std.mem.eql(u8, entry.embedding_name, name)) return i;
        for (entry.embedding_names) |embedding_name| {
            if (std.mem.eql(u8, embedding_name, name)) return i;
        }
    }
    return null;
}

fn appendManagedEntryLookupAlias(
    alloc: std.mem.Allocator,
    entry: *ManagedEmbeddingEntry,
    alias: []const u8,
) !void {
    if (managedEntryProvidesLookup(entry, alias)) return;
    const owned = try alloc.dupe(u8, alias);
    errdefer alloc.free(owned);
    if (entry.lookup_aliases.len == 0) {
        const aliases = try alloc.alloc([]u8, 1);
        aliases[0] = owned;
        entry.lookup_aliases = aliases;
        return;
    }
    entry.lookup_aliases = try alloc.realloc(entry.lookup_aliases, entry.lookup_aliases.len + 1);
    entry.lookup_aliases[entry.lookup_aliases.len - 1] = owned;
}

fn findEmbeddingEnrichmentValue(
    value: std.json.Value,
    artifact_name: []const u8,
    found: *?std.json.Value,
) !void {
    switch (value) {
        .object => |object| {
            if (object.get("enrichments")) |enrichments| {
                if (enrichments != .array) return error.InvalidManagedEmbeddingIndex;
                for (enrichments.array.items) |enrichment| {
                    if (enrichment != .object) return error.InvalidManagedEmbeddingIndex;
                    const kind = enrichment.object.get("kind") orelse continue;
                    if (kind != .string or !std.mem.eql(u8, kind.string, "embedding")) continue;
                    const name = enrichment.object.get("name") orelse return error.InvalidManagedEmbeddingIndex;
                    if (name != .string or name.string.len == 0) return error.InvalidManagedEmbeddingIndex;
                    if (std.mem.eql(u8, name.string, artifact_name) and found.* == null) found.* = enrichment;
                }
            }
            var it = object.iterator();
            while (it.next()) |entry| {
                if (std.mem.eql(u8, entry.key_ptr.*, "enrichments") or index_metadata.isOpaqueEntry(entry.key_ptr.*)) continue;
                try findEmbeddingEnrichmentValue(entry.value_ptr.*, artifact_name, found);
            }
        },
        .array => |array| for (array.items) |item| try findEmbeddingEnrichmentValue(item, artifact_name, found),
        else => {},
    }
}

fn embeddingEnrichmentExpectedDimensionsOptional(value: std.json.Value) !?u32 {
    const object = switch (value) {
        .object => |object| object,
        else => return error.InvalidManagedEmbeddingIndex,
    };
    const expected_dims = object.get("expected_dims") orelse return null;
    const raw = switch (expected_dims) {
        .integer => |integer| integer,
        else => return error.EmbeddingArtifactDimensionRequired,
    };
    if (raw <= 0 or raw > std.math.maxInt(u32))
        return error.EmbeddingArtifactDimensionRequired;
    return @intCast(raw);
}

fn embeddingEnrichmentExpectedDimensions(value: std.json.Value) !u32 {
    return (try embeddingEnrichmentExpectedDimensionsOptional(value)) orelse
        error.EmbeddingArtifactDimensionRequired;
}

/// Resolve an omitted dense index dimension from the authoritative embedding
/// enrichment(s). The index may carry its enrichments inline (table create),
/// or they may already live elsewhere in the table catalog (create-index).
fn resolveArtifactBackedEmbeddingDimensions(
    index_value: std.json.Value,
    catalog_root: std.json.Value,
    cfg: EmbeddingRecipe,
) !u32 {
    var resolved: ?u32 = null;
    var source_count: usize = 0;

    if (cfg.embedding_name) |artifact_name| {
        source_count += 1;
        var enrichment: ?std.json.Value = null;
        try findEmbeddingEnrichmentValue(index_value, artifact_name, &enrichment);
        if (enrichment == null) try findEmbeddingEnrichmentValue(catalog_root, artifact_name, &enrichment);
        const dims = try embeddingEnrichmentExpectedDimensions(
            enrichment orelse return error.MissingEmbeddingArtifactEnrichment,
        );
        resolved = dims;
    }

    if (cfg.sources) |sources| {
        for (sources) |source| {
            source_count += 1;
            var enrichment: ?std.json.Value = null;
            try findEmbeddingEnrichmentValue(index_value, source.artifact, &enrichment);
            if (enrichment == null) try findEmbeddingEnrichmentValue(catalog_root, source.artifact, &enrichment);
            const dims = try embeddingEnrichmentExpectedDimensions(
                enrichment orelse return error.MissingEmbeddingArtifactEnrichment,
            );
            if (resolved) |expected| {
                if (expected != dims) return error.ConflictingEmbeddingArtifactDimensions;
            } else {
                resolved = dims;
            }
        }
    }

    if (source_count == 0) return error.InvalidCreateTableRequest;
    return resolved orelse error.EmbeddingArtifactDimensionRequired;
}

fn semanticProducerComparisonConfigJsonAlloc(alloc: std.mem.Allocator, value: std.json.Value) !?[]u8 {
    const comparison = try producer_identity.parse(value) orelse return null;
    return try std.json.Stringify.valueAlloc(alloc, comparison, .{ .emit_null_optional_fields = false });
}

const ArtifactManagedEmbeddingEntry = struct {
    entry: ManagedEmbeddingEntry,
    semantic_identity_only: bool,
};

fn buildArtifactManagedEmbeddingEntryFromProducerValue(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    artifact_name: []const u8,
    cfg: EmbeddingRecipe,
    producer: std.json.Value,
    options: InitOptions,
) !ArtifactManagedEmbeddingEntry {
    var artifact_cfg = cfg;
    artifact_cfg.embedding_name = artifact_name;
    artifact_cfg.sources = null;
    const sparse = artifact_cfg.sparse orelse false;
    if (try producer_identity.sparseFlag(producer)) |producer_sparse| {
        if (producer_sparse != sparse) return error.InvalidEmbeddingArtifactProducer;
    }
    const dims = if (sparse) 0 else try resolveDeclaredEmbeddingDimensionsRequired(artifact_cfg);
    const semantic_comparison_json = try semanticProducerComparisonConfigJsonAlloc(alloc, producer);
    defer if (semantic_comparison_json) |raw| alloc.free(raw);
    var semantic_comparison = if (semantic_comparison_json) |raw|
        try std.json.parseFromSlice(std.json.Value, alloc, raw, .{})
    else
        null;
    defer if (semantic_comparison) |*parsed| parsed.deinit();
    const parser_input = if (semantic_comparison) |parsed| parsed.value else producer;
    const entry = buildManagedEmbeddingEntry(alloc, index_name, artifact_cfg, parser_input, options, dims, null) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidEmbeddingArtifactProducer,
    };
    return .{
        .entry = entry,
        .semantic_identity_only = semantic_comparison_json != null,
    };
}

fn buildArtifactManagedEmbeddingEntry(
    alloc: std.mem.Allocator,
    root: std.json.Value,
    index_name: []const u8,
    artifact_name: []const u8,
    cfg: EmbeddingRecipe,
    options: InitOptions,
) !ArtifactManagedEmbeddingEntry {
    var enrichment: ?std.json.Value = null;
    try findEmbeddingEnrichmentValue(root, artifact_name, &enrichment);
    const enrichment_value = enrichment orelse return error.MissingEmbeddingArtifactEnrichment;
    const sparse = cfg.sparse orelse false;
    const expected_dims = try embeddingEnrichmentExpectedDimensionsOptional(enrichment_value);
    if (sparse) {
        if (expected_dims != null) return error.ConflictingEmbeddingArtifactDimensions;
    } else {
        const declared_dims = try resolveDeclaredEmbeddingDimensionsRequired(cfg);
        if ((expected_dims orelse return error.EmbeddingArtifactDimensionRequired) != declared_dims)
            return error.ConflictingEmbeddingArtifactDimensions;
    }
    const producer_json = switch (enrichment_value) {
        .object => |object| object.get("producer_json") orelse return error.MissingEmbeddingArtifactProducer,
        else => unreachable,
    };
    return switch (producer_json) {
        .string => |raw| blk: {
            if (raw.len == 0) return error.MissingEmbeddingArtifactProducer;
            var parsed = std.json.parseFromSlice(std.json.Value, alloc, raw, .{}) catch return error.InvalidEmbeddingArtifactProducer;
            defer parsed.deinit();
            break :blk try buildArtifactManagedEmbeddingEntryFromProducerValue(
                alloc,
                index_name,
                artifact_name,
                cfg,
                parsed.value,
                options,
            );
        },
        .object => try buildArtifactManagedEmbeddingEntryFromProducerValue(
            alloc,
            index_name,
            artifact_name,
            cfg,
            producer_json,
            options,
        ),
        else => error.InvalidEmbeddingArtifactProducer,
    };
}

fn validateEmbeddingEnrichmentProducerValue(
    alloc: std.mem.Allocator,
    enrichment_name: []const u8,
    enrichment_dims: ?u32,
    producer: std.json.Value,
    options: InitOptions,
    executable_entries: ?[]const ManagedEmbeddingEntry,
    sparse_kind: ?bool,
) !void {
    const producer_sparse = try producer_identity.sparseFlag(producer);
    if (producer_sparse) |sparse| {
        // Stage factories own only one executable registry. Do not mistake
        // the other stage's deliberately omitted owner for an orphan.
        // Unfiltered catalog admission still validates every producer.
        if (sparse_kind) |selected| if (sparse != selected) return;
        if (sparse and enrichment_dims != null) return error.ConflictingEmbeddingArtifactDimensions;
        if (!sparse and enrichment_dims == null) return error.EmbeddingArtifactDimensionRequired;
    }

    // Legacy producer documents are executable configurations and do not
    // encode dense/sparse shape. The complete consumer validation supplies the
    // actual shape later; one dimension is sufficient for parse-only checks.
    const sparse = producer_sparse orelse false;
    const cfg: EmbeddingRecipe = .{
        .dimension = if (sparse) null else enrichment_dims orelse 1,
        .sparse = sparse,
        .embedding_name = enrichment_name,
    };
    var built = try buildArtifactManagedEmbeddingEntryFromProducerValue(
        alloc,
        enrichment_name,
        enrichment_name,
        cfg,
        producer,
        options,
    );
    defer built.entry.deinit(alloc);

    // Single-enrichment admission can validate syntax and shape, but only the
    // merged table catalog can prove ownership. A non-null (possibly empty)
    // registry means this is the authoritative completeness pass.
    const entries = executable_entries orelse return;
    if (managedEntryIndexForArtifact(entries, enrichment_name)) |owner_index| {
        const equivalent = if (built.semantic_identity_only)
            managedEmbeddingEntriesSemanticallyEquivalent(&entries[owner_index], &built.entry)
        else
            managedEmbeddingEntriesEquivalentForLookup(&entries[owner_index], &built.entry);
        if (!equivalent) return error.InvalidEmbeddingArtifactProducer;
        return;
    }
    if (built.semantic_identity_only) return error.InvalidEmbeddingArtifactProducer;
}

fn validateEmbeddingEnrichmentProducer(
    alloc: std.mem.Allocator,
    enrichment: std.json.Value,
    options: InitOptions,
    executable_entries: ?[]const ManagedEmbeddingEntry,
    sparse_kind: ?bool,
) !void {
    const object = switch (enrichment) {
        .object => |object| object,
        else => return error.InvalidEmbeddingArtifactProducer,
    };
    const kind = object.get("kind") orelse return error.InvalidEmbeddingArtifactProducer;
    if (kind != .string) return error.InvalidEmbeddingArtifactProducer;
    if (!std.mem.eql(u8, kind.string, "embedding")) return;

    const name = object.get("name") orelse return error.InvalidEmbeddingArtifactProducer;
    if (name != .string or name.string.len == 0) return error.InvalidEmbeddingArtifactProducer;
    const expected_dims = try embeddingEnrichmentExpectedDimensionsOptional(enrichment);
    const producer_json = object.get("producer_json") orelse {
        // Producer-less enrichments are valid dormant declarations and may be
        // staged before their executable owner. If the complete catalog has an
        // owner, validate its shape here. Otherwise the artifact-backed index
        // registration pass below rejects the configuration only when a
        // non-external index actually consumes the dormant declaration.
        const entries = executable_entries orelse return;
        const owner_index = managedEntryIndexForArtifact(entries, name.string) orelse return;
        const owner = &entries[owner_index];
        if (owner.sparse) {
            if (expected_dims != null) return error.ConflictingEmbeddingArtifactDimensions;
        } else {
            const dims = expected_dims orelse return error.EmbeddingArtifactDimensionRequired;
            if (dims != owner.dimensions) return error.ConflictingEmbeddingArtifactDimensions;
        }
        return;
    };

    switch (producer_json) {
        .string => |raw| {
            if (raw.len == 0) return error.MissingEmbeddingArtifactProducer;
            var producer = std.json.parseFromSlice(std.json.Value, alloc, raw, .{}) catch
                return error.InvalidEmbeddingArtifactProducer;
            defer producer.deinit();
            try validateEmbeddingEnrichmentProducerValue(
                alloc,
                name.string,
                expected_dims,
                producer.value,
                options,
                executable_entries,
                sparse_kind,
            );
        },
        .object => try validateEmbeddingEnrichmentProducerValue(
            alloc,
            name.string,
            expected_dims,
            producer_json,
            options,
            executable_entries,
            sparse_kind,
        ),
        else => return error.InvalidEmbeddingArtifactProducer,
    }
}

fn validateAllEmbeddingEnrichmentProducers(
    alloc: std.mem.Allocator,
    value: std.json.Value,
    options: InitOptions,
    executable_entries: []const ManagedEmbeddingEntry,
    sparse_kind: ?bool,
) !void {
    switch (value) {
        .object => |object| {
            if (object.get("enrichments")) |enrichments| {
                if (enrichments != .array) return error.InvalidManagedEmbeddingIndex;
                for (enrichments.array.items) |enrichment| {
                    try validateEmbeddingEnrichmentProducer(alloc, enrichment, options, executable_entries, sparse_kind);
                }
            }
            var it = object.iterator();
            while (it.next()) |entry| {
                if (std.mem.eql(u8, entry.key_ptr.*, "enrichments") or index_metadata.isOpaqueEntry(entry.key_ptr.*)) continue;
                try validateAllEmbeddingEnrichmentProducers(alloc, entry.value_ptr.*, options, executable_entries, sparse_kind);
            }
        },
        .array => |array| for (array.items) |item|
            try validateAllEmbeddingEnrichmentProducers(alloc, item, options, executable_entries, sparse_kind),
        else => {},
    }
}

/// Validate an explicitly registered embedding enrichment even when no index
/// consumes it yet. This keeps invalid producer state out of the catalog; the
/// complete-table validator additionally proves compatibility with consumers.
pub fn validateEmbeddingEnrichmentProducerJsonWithOptions(
    alloc: std.mem.Allocator,
    enrichment_json: []const u8,
    options: InitOptions,
) !void {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, enrichment_json, .{});
    defer parsed.deinit();
    try validateEmbeddingEnrichmentProducer(alloc, parsed.value, options, null, null);
}

const CatalogProducerOwner = struct {
    sparse: bool,
    dimensions: ?u32,
    semantic_producer_json: ?[]const u8,
    index_value: std.json.Value,
};

pub const EmbeddingProducerOwnershipOptions = struct {
    /// Extension-owned catalogs describe a managed pipeline, so an embedding
    /// enrichment without durable producer provenance must still have an
    /// executable index owner. General catalog mutations leave this false:
    /// producer-less enrichments are also used for externally materialized
    /// vectors and are structurally valid.
    require_owner_for_missing_producer: bool = false,
    /// Context-free extension admission cannot resolve deployment defaults.
    /// Require packages that install executable artifact owners to carry the
    /// credential-free semantic identity they intend every node to execute.
    require_stable_owner_identity: bool = false,
};

fn semanticIdentityStringField(identity: std.json.Value, name: []const u8) ![]const u8 {
    if (identity != .object) return error.InvalidEmbeddingArtifactProducer;
    const field = identity.object.get(name) orelse return error.InvalidEmbeddingArtifactProducer;
    if (field != .string) return error.InvalidEmbeddingArtifactProducer;
    return field.string;
}

fn semanticIdentityOptionalStringField(identity: std.json.Value, name: []const u8) ![]const u8 {
    if (identity != .object) return error.InvalidEmbeddingArtifactProducer;
    const field = identity.object.get(name) orelse return "";
    if (field != .string) return error.InvalidEmbeddingArtifactProducer;
    return field.string;
}

fn validateCatalogOwnerSemanticIdentity(
    alloc: std.mem.Allocator,
    owner: CatalogProducerOwner,
) !void {
    const raw = owner.semantic_producer_json orelse return;
    var parsed_identity = std.json.parseFromSlice(std.json.Value, alloc, raw, .{}) catch
        return error.InvalidEmbeddingArtifactProducer;
    defer parsed_identity.deinit();
    _ = try producer_identity.parse(parsed_identity.value) orelse return error.InvalidEmbeddingArtifactProducer;
    const semantic_sparse = (try producer_identity.sparseFlag(parsed_identity.value)) orelse
        return error.InvalidEmbeddingArtifactProducer;
    if (semantic_sparse != owner.sparse) return error.InvalidEmbeddingArtifactProducer;

    const index_object = switch (owner.index_value) {
        .object => |object| object,
        else => return error.InvalidEmbeddingArtifactProducer,
    };
    const embedder_value = index_object.get("embedder") orelse
        return error.InvalidEmbeddingArtifactProducer;
    var embedder_cfg = parseEmbedderConfigFromValue(alloc, embedder_value) catch
        return error.InvalidEmbeddingArtifactProducer;
    defer embedder_cfg.deinit(alloc);
    const provider = parseEmbedderProvider(embedder_cfg) catch
        return error.InvalidEmbeddingArtifactProducer;
    const configured_query_input_type = embedder_cfg.query_input_type;
    const configured_document_input_type = embedder_cfg.document_input_type;
    const configured_query_instruction = embedder_cfg.query_instruction;
    if (!std.mem.eql(u8, try semanticIdentityStringField(parsed_identity.value, "provider"), @tagName(provider)) or
        !std.mem.eql(u8, try semanticIdentityStringField(parsed_identity.value, "model"), embedder_cfg.model) or
        !std.mem.eql(u8, try semanticIdentityStringField(parsed_identity.value, "request_format"), embedder_cfg.request_format) or
        !std.mem.eql(u8, try semanticIdentityOptionalStringField(parsed_identity.value, "task_encoding"), embedder_cfg.task_encoding) or
        !std.mem.eql(u8, try semanticIdentityStringField(parsed_identity.value, "input_type"), embedder_cfg.input_type) or
        !std.mem.eql(u8, try semanticIdentityStringField(parsed_identity.value, "truncate"), embedder_cfg.truncate) or
        !std.mem.eql(u8, try semanticIdentityOptionalStringField(parsed_identity.value, "query_input_type"), configured_query_input_type) or
        !std.mem.eql(u8, try semanticIdentityOptionalStringField(parsed_identity.value, "document_input_type"), configured_document_input_type) or
        !std.mem.eql(u8, try semanticIdentityOptionalStringField(parsed_identity.value, "query_instruction"), configured_query_instruction) or
        !std.mem.eql(u8, try semanticIdentityOptionalStringField(parsed_identity.value, "model_identity"), embedder_cfg.model_identity))
    {
        return error.InvalidEmbeddingArtifactProducer;
    }
    const semantic_project_id = try semanticIdentityOptionalStringField(parsed_identity.value, "project_id");
    if ((provider == .vertex and semantic_project_id.len == 0) or
        (provider != .vertex and semantic_project_id.len != 0) or
        (embedder_cfg.project_id.len > 0 and !std.mem.eql(u8, semantic_project_id, embedder_cfg.project_id)))
    {
        return error.InvalidEmbeddingArtifactProducer;
    }
    // Region is part of the canonical v2 identity even for providers where it
    // is empty. Runtime binding must not discover that an extension-installed
    // owner omitted the field only after the catalog has committed.
    const semantic_region = try semanticIdentityStringField(parsed_identity.value, "region");
    if (((provider == .bedrock or provider == .vertex) and semantic_region.len == 0) or
        (provider != .bedrock and provider != .vertex and semantic_region.len != 0) or
        (provider == .bedrock and embedder_cfg.region.len > 0 and !std.mem.eql(u8, semantic_region, embedder_cfg.region)) or
        (provider == .vertex and embedder_cfg.location.len > 0 and !std.mem.eql(u8, semantic_region, embedder_cfg.location)))
    {
        return error.InvalidEmbeddingArtifactProducer;
    }

    // Bind explicit endpoints exactly. When the public config omits one, the
    // persisted identity intentionally captures the API process's effective
    // deployment endpoint and later metadata validation must not re-resolve it.
    if (embedder_cfg.url.len > 0) {
        const endpoint = switch (provider) {
            .cloudflare => try embeddings_types.cloudflare.baseUrl(alloc, embedder_cfg.account_id, if (embedder_cfg.url.len > 0) embedder_cfg.url else null),
            .openai, .ollama => try appendPathIfMissing(alloc, embedder_cfg.url, "/v1"),
            .openrouter => try normalizeOpenRouterBaseUrl(alloc, embedder_cfg.url),
            .cohere => try appendPathIfMissing(alloc, embedder_cfg.url, "/v2"),
            .gemini, .vertex => try alloc.dupe(u8, std.mem.trimEnd(u8, embedder_cfg.url, "/")),
            .bedrock => try alloc.dupe(u8, embedder_cfg.url),
            .antfly => normalizeAntflyInferenceBaseUrl(alloc, embedder_cfg.url) catch
                return error.InvalidEmbeddingArtifactProducer,
        };
        defer alloc.free(endpoint);
        if (!std.mem.eql(u8, try semanticIdentityStringField(parsed_identity.value, "endpoint"), endpoint))
            return error.InvalidEmbeddingArtifactProducer;
    }
}

fn addCatalogProducerOwner(
    alloc: std.mem.Allocator,
    owners: *std.StringHashMapUnmanaged(CatalogProducerOwner),
    name: []const u8,
    owner: CatalogProducerOwner,
) !void {
    const owned_name = try alloc.dupe(u8, name);
    const gop = owners.getOrPut(alloc, owned_name) catch |err| {
        alloc.free(owned_name);
        return err;
    };
    if (!gop.found_existing) {
        gop.value_ptr.* = owner;
        return;
    }
    alloc.free(owned_name);
    // An artifact has one authoritative executable owner. Even equivalent
    // duplicate producers can diverge later through credentials, pacing, or
    // deployment defaults that context-free metadata validation cannot see.
    return error.InvalidEmbeddingArtifactProducer;
}

fn collectCatalogProducerOwners(
    alloc: std.mem.Allocator,
    root: std.json.Value,
    owners: *std.StringHashMapUnmanaged(CatalogProducerOwner),
    options: EmbeddingProducerOwnershipOptions,
) !void {
    if (root != .object) return error.InvalidManagedEmbeddingIndex;
    var it = root.object.iterator();
    while (it.next()) |entry| {
        if (index_metadata.isOpaqueEntry(entry.key_ptr.*)) continue;
        if (entry.value_ptr.* != .object) continue;
        const object = entry.value_ptr.object;
        const type_value = object.get("type") orelse continue;
        if (type_value != .string or !std.mem.eql(u8, type_value.string, "embeddings")) continue;
        if (object.get("embedder") == null) continue;

        var parsed_cfg = try parseEmbeddingsIndexConfigFromValue(alloc, entry.value_ptr.*);
        defer parsed_cfg.deinit();
        const cfg = parsed_cfg.value;
        if (cfg.external orelse false) continue;
        const sparse = cfg.sparse orelse false;
        const owner = CatalogProducerOwner{
            .sparse = sparse,
            .dimensions = if (sparse) null else try resolveDeclaredEmbeddingDimensionsRequired(cfg),
            .semantic_producer_json = if (object.get("semantic_producer")) |semantic| switch (semantic) {
                .string => |raw| if (raw.len > 0) raw else return error.InvalidEmbeddingArtifactProducer,
                else => return error.InvalidEmbeddingArtifactProducer,
            } else null,
            .index_value = entry.value_ptr.*,
        };
        if (options.require_stable_owner_identity and owner.semantic_producer_json == null)
            return error.InvalidEmbeddingArtifactProducer;
        try validateCatalogOwnerSemanticIdentity(alloc, owner);
        if (cfg.embedding_name) |name| try addCatalogProducerOwner(alloc, owners, name, owner);
        if (cfg.sources) |sources| for (sources) |source| {
            try addCatalogProducerOwner(alloc, owners, source.artifact, owner);
        };
    }
}

fn addCatalogEmbeddingConsumer(
    alloc: std.mem.Allocator,
    consumers: *std.StringHashMapUnmanaged(void),
    name: []const u8,
) !void {
    if (consumers.contains(name)) return;
    const owned_name = try alloc.dupe(u8, name);
    errdefer alloc.free(owned_name);
    try consumers.put(alloc, owned_name, {});
}

/// Collect durable artifact streams consumed by non-external embedding
/// indexes. A producer-less enrichment may remain as an externally populated
/// declaration when unconsumed, but every managed consumer needs an executable
/// owner that survives the same catalog mutation.
fn collectCatalogEmbeddingConsumers(
    alloc: std.mem.Allocator,
    root: std.json.Value,
    consumers: *std.StringHashMapUnmanaged(void),
) !void {
    if (root != .object) return error.InvalidManagedEmbeddingIndex;
    var it = root.object.iterator();
    while (it.next()) |entry| {
        if (index_metadata.isOpaqueEntry(entry.key_ptr.*)) continue;
        if (entry.value_ptr.* != .object) continue;
        const object = entry.value_ptr.object;
        const type_value = object.get("type") orelse continue;
        if (type_value != .string or !std.mem.eql(u8, type_value.string, "embeddings")) continue;

        var parsed_cfg = try parseEmbeddingsIndexConfigFromValue(alloc, entry.value_ptr.*);
        defer parsed_cfg.deinit();
        const cfg = parsed_cfg.value;
        if (cfg.external orelse false) continue;
        if (cfg.embedding_name) |name| try addCatalogEmbeddingConsumer(alloc, consumers, name);
        if (cfg.sources) |sources| for (sources) |source| {
            try addCatalogEmbeddingConsumer(alloc, consumers, source.artifact);
        };
    }
}

fn validateCatalogProducerShape(
    owner: CatalogProducerOwner,
    expected_dims: ?u32,
) !void {
    if (owner.sparse) {
        if (expected_dims != null) return error.ConflictingEmbeddingArtifactDimensions;
    } else if ((expected_dims orelse return error.EmbeddingArtifactDimensionRequired) != owner.dimensions.?) {
        return error.ConflictingEmbeddingArtifactDimensions;
    }
}

fn semanticIdentityFieldsEqual(lhs: std.json.Value, rhs: std.json.Value) bool {
    return switch (lhs) {
        .string => |value| rhs == .string and std.mem.eql(u8, value, rhs.string),
        .integer => |value| rhs == .integer and value == rhs.integer,
        .bool => |value| rhs == .bool and value == rhs.bool,
        .null => rhs == .null,
        else => false,
    };
}

fn semanticIdentityDefaultField(name: []const u8) ?std.json.Value {
    if (std.mem.eql(u8, name, "region") or
        std.mem.eql(u8, name, "project_id") or
        std.mem.eql(u8, name, "request_format") or
        std.mem.eql(u8, name, "task_encoding") or
        std.mem.eql(u8, name, "input_type") or
        std.mem.eql(u8, name, "truncate") or
        std.mem.eql(u8, name, "query_input_type") or
        std.mem.eql(u8, name, "document_input_type") or
        std.mem.eql(u8, name, "query_instruction"))
    {
        return .{ .string = "" };
    }
    return null;
}

fn validateCatalogSemanticProducerOwner(
    alloc: std.mem.Allocator,
    producer: std.json.Value,
    owner: CatalogProducerOwner,
) !void {
    const owner_identity_json = owner.semantic_producer_json orelse
        return error.InvalidEmbeddingArtifactProducer;
    var owner_identity = std.json.parseFromSlice(std.json.Value, alloc, owner_identity_json, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidEmbeddingArtifactProducer,
    };
    defer owner_identity.deinit();
    if (owner_identity.value != .object or producer != .object)
        return error.InvalidEmbeddingArtifactProducer;
    const owner_sparse = (try producer_identity.sparseFlag(owner_identity.value)) orelse
        return error.InvalidEmbeddingArtifactProducer;
    if (owner_sparse != owner.sparse) return error.InvalidEmbeddingArtifactProducer;
    _ = try producer_identity.parse(owner_identity.value) orelse return error.InvalidEmbeddingArtifactProducer;

    var fields = owner_identity.value.object.iterator();
    while (fields.next()) |field| {
        if (std.mem.eql(u8, field.key_ptr.*, producer_identity.legacy_identity_multimodal_field)) continue;
        const producer_field = producer.object.get(field.key_ptr.*) orelse
            semanticIdentityDefaultField(field.key_ptr.*) orelse
            return error.InvalidEmbeddingArtifactProducer;
        if (!semanticIdentityFieldsEqual(field.value_ptr.*, producer_field))
            return error.InvalidEmbeddingArtifactProducer;
    }

    // The owner-to-producer pass above accepts omitted fields at their
    // canonical defaults. Compare in the other direction as well so a
    // producer cannot add a non-default retrieval role or deployment field
    // that was absent from the admitted owner identity.
    var producer_fields = producer.object.iterator();
    while (producer_fields.next()) |field| {
        if (std.mem.eql(u8, field.key_ptr.*, producer_identity.legacy_identity_multimodal_field)) continue;
        const owner_field = owner_identity.value.object.get(field.key_ptr.*) orelse
            semanticIdentityDefaultField(field.key_ptr.*) orelse
            return error.InvalidEmbeddingArtifactProducer;
        if (!semanticIdentityFieldsEqual(field.value_ptr.*, owner_field))
            return error.InvalidEmbeddingArtifactProducer;
    }
}

pub fn testCatalogSemanticIdentityRejectsProducerOnlyFields() !void {
    const owner_identity =
        \\{"version":2,"provider":"cohere","model":"embed-v4.0","endpoint":"https://api.cohere.com/v2","region":"","request_format":"","sparse":false,"multimodal":false,"input_type":"","truncate":""}
    ;
    var producer = try std.json.parseFromSlice(
        std.json.Value,
        std.testing.allocator,
        \\{"version":2,"provider":"cohere","model":"embed-v4.0","endpoint":"https://api.cohere.com/v2","region":"","request_format":"","sparse":false,"multimodal":false,"input_type":"","truncate":"","query_input_type":"custom_query"}
    ,
        .{},
    );
    defer producer.deinit();

    try std.testing.expectError(
        error.InvalidEmbeddingArtifactProducer,
        validateCatalogSemanticProducerOwner(std.testing.allocator, producer.value, .{
            .sparse = false,
            .dimensions = 1024,
            .semantic_producer_json = owner_identity,
            .index_value = .null,
        }),
    );

    var canonical_default = try std.json.parseFromSlice(
        std.json.Value,
        std.testing.allocator,
        \\{"version":2,"provider":"cohere","model":"embed-v4.0","endpoint":"https://api.cohere.com/v2","region":"","request_format":"","sparse":false,"multimodal":false,"input_type":"","truncate":"","query_input_type":""}
    ,
        .{},
    );
    defer canonical_default.deinit();
    try validateCatalogSemanticProducerOwner(std.testing.allocator, canonical_default.value, .{
        .sparse = false,
        .dimensions = 1024,
        .semantic_producer_json = owner_identity,
        .index_value = .null,
    });
}

test "catalog semantic identity rejects producer-only retrieval fields" {
    try testCatalogSemanticIdentityRejectsProducerOnlyFields();
}

fn validateCatalogEmbeddingProducerOwnership(
    alloc: std.mem.Allocator,
    value: std.json.Value,
    owners: *const std.StringHashMapUnmanaged(CatalogProducerOwner),
    consumers: *const std.StringHashMapUnmanaged(void),
    options: EmbeddingProducerOwnershipOptions,
) !void {
    switch (value) {
        .object => |object| {
            if (object.get("enrichments")) |enrichments| {
                if (enrichments != .array) return error.InvalidManagedEmbeddingIndex;
                for (enrichments.array.items) |enrichment| {
                    if (enrichment != .object) return error.InvalidEmbeddingArtifactProducer;
                    const kind = enrichment.object.get("kind") orelse return error.InvalidEmbeddingArtifactProducer;
                    if (kind != .string) return error.InvalidEmbeddingArtifactProducer;
                    if (!std.mem.eql(u8, kind.string, "embedding")) continue;
                    const name = enrichment.object.get("name") orelse return error.InvalidEmbeddingArtifactProducer;
                    if (name != .string or name.string.len == 0) return error.InvalidEmbeddingArtifactProducer;
                    const expected_dims = try embeddingEnrichmentExpectedDimensionsOptional(enrichment);
                    const owner = owners.get(name.string);
                    const producer_json = enrichment.object.get("producer_json") orelse {
                        if (!options.require_owner_for_missing_producer and !consumers.contains(name.string)) continue;
                        try validateCatalogProducerShape(
                            owner orelse return error.MissingEmbeddingArtifactProducer,
                            expected_dims,
                        );
                        continue;
                    };

                    var parsed_string: ?std.json.Parsed(std.json.Value) = null;
                    defer if (parsed_string) |*parsed| parsed.deinit();
                    const producer = switch (producer_json) {
                        .object => producer_json,
                        .string => |raw| blk: {
                            if (raw.len == 0) return error.MissingEmbeddingArtifactProducer;
                            parsed_string = std.json.parseFromSlice(std.json.Value, alloc, raw, .{}) catch
                                return error.InvalidEmbeddingArtifactProducer;
                            break :blk parsed_string.?.value;
                        },
                        else => return error.InvalidEmbeddingArtifactProducer,
                    };
                    if (try producer_identity.parse(producer) != null) {
                        try validateCatalogProducerShape(
                            owner orelse return error.InvalidEmbeddingArtifactProducer,
                            expected_dims,
                        );
                        try validateCatalogSemanticProducerOwner(alloc, producer, owner.?);
                    } else {
                        try validateEmbeddingEnrichmentProducerValue(
                            alloc,
                            name.string,
                            expected_dims,
                            producer,
                            .{},
                            null,
                            null,
                        );
                    }
                }
            }
            var it = object.iterator();
            while (it.next()) |entry| {
                if (std.mem.eql(u8, entry.key_ptr.*, "enrichments") or index_metadata.isOpaqueEntry(entry.key_ptr.*)) continue;
                try validateCatalogEmbeddingProducerOwnership(alloc, entry.value_ptr.*, owners, consumers, options);
            }
        },
        .array => |array| for (array.items) |item|
            try validateCatalogEmbeddingProducerOwnership(alloc, item, owners, consumers, options),
        else => {},
    }
}

/// Context-free catalog invariant used at authoritative metadata boundaries.
/// It proves that credential-free v2 provenance retains an executable index
/// owner with the exact stable semantic identity admitted by the API, and that
/// every consumed producer-less embedding enrichment retains an executable
/// owner. Callers admitting a managed extension catalog can additionally
/// require owners for unconsumed inline enrichments. Provider availability
/// remains an API/runtime concern.
pub fn validateEmbeddingProducerOwnershipValue(
    alloc: std.mem.Allocator,
    root: std.json.Value,
) !void {
    return validateEmbeddingProducerOwnershipValueWithOptions(alloc, root, .{});
}

pub fn validateEmbeddingProducerOwnershipValueWithOptions(
    alloc: std.mem.Allocator,
    root: std.json.Value,
    options: EmbeddingProducerOwnershipOptions,
) !void {
    var owners = std.StringHashMapUnmanaged(CatalogProducerOwner).empty;
    defer {
        var keys = owners.keyIterator();
        while (keys.next()) |key| alloc.free(@constCast(key.*));
        owners.deinit(alloc);
    }
    var consumers = std.StringHashMapUnmanaged(void).empty;
    defer {
        var keys = consumers.keyIterator();
        while (keys.next()) |key| alloc.free(@constCast(key.*));
        consumers.deinit(alloc);
    }
    try collectCatalogProducerOwners(alloc, root, &owners, options);
    try collectCatalogEmbeddingConsumers(alloc, root, &consumers);
    try validateCatalogEmbeddingProducerOwnership(alloc, root, &owners, &consumers, options);
}

pub fn validateEmbeddingProducerOwnershipJson(
    alloc: std.mem.Allocator,
    indexes_json: []const u8,
) !void {
    return validateEmbeddingProducerOwnershipJsonWithOptions(alloc, indexes_json, .{});
}

pub fn validateEmbeddingProducerOwnershipJsonWithOptions(
    alloc: std.mem.Allocator,
    indexes_json: []const u8,
    options: EmbeddingProducerOwnershipOptions,
) !void {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{});
    defer parsed.deinit();
    try validateEmbeddingProducerOwnershipValueWithOptions(alloc, parsed.value, options);
}

test "managed embedder catalog ownership rejects orphaned semantic producers" {
    const owner_identity =
        "{\"version\":2,\"provider\":\"antfly\",\"model\":\"test-model\",\"endpoint\":\"antfly:embedded\",\"region\":\"\",\"request_format\":\"\",\"sparse\":false,\"multimodal\":false,\"input_type\":\"\",\"truncate\":\"\"}";
    const semantic_enrichment =
        "{\"name\":\"document_dense_v1\",\"kind\":\"embedding\",\"field\":\"body\",\"expected_dims\":3,\"producer_json\":\"{\\\"version\\\":2,\\\"provider\\\":\\\"antfly\\\",\\\"model\\\":\\\"test-model\\\",\\\"endpoint\\\":\\\"antfly:embedded\\\",\\\"sparse\\\":false}\"}";
    const valid = try std.fmt.allocPrint(
        std.testing.allocator,
        "{{\"owner\":{{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedding_name\":\"document_dense_v1\",\"embedder\":{{\"provider\":\"antfly\",\"model\":\"test-model\"}},\"semantic_producer\":{f}}},\"enrichments\":[{s}]}}",
        .{ std.json.fmt(owner_identity, .{}), semantic_enrichment },
    );
    defer std.testing.allocator.free(valid);
    try validateEmbeddingProducerOwnershipJson(std.testing.allocator, valid);

    const mismatched = try std.fmt.allocPrint(
        std.testing.allocator,
        "{{\"owner\":{{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedding_name\":\"document_dense_v1\",\"embedder\":{{\"provider\":\"antfly\",\"model\":\"different-model\"}},\"semantic_producer\":\"{{\\\"version\\\":2,\\\"provider\\\":\\\"antfly\\\",\\\"model\\\":\\\"different-model\\\",\\\"endpoint\\\":\\\"antfly:embedded\\\",\\\"region\\\":\\\"\\\",\\\"request_format\\\":\\\"\\\",\\\"sparse\\\":false,\\\"multimodal\\\":false,\\\"input_type\\\":\\\"\\\",\\\"truncate\\\":\\\"\\\"}}\"}},\"enrichments\":[{s}]}}",
        .{semantic_enrichment},
    );
    defer std.testing.allocator.free(mismatched);
    try std.testing.expectError(
        error.InvalidEmbeddingArtifactProducer,
        validateEmbeddingProducerOwnershipJson(std.testing.allocator, mismatched),
    );

    const orphan = try std.fmt.allocPrint(
        std.testing.allocator,
        "{{\"enrichments\":[{s}]}}",
        .{semantic_enrichment},
    );
    defer std.testing.allocator.free(orphan);
    try std.testing.expectError(
        error.InvalidEmbeddingArtifactProducer,
        validateEmbeddingProducerOwnershipJson(std.testing.allocator, orphan),
    );

    const externally_materialized =
        "{\"enrichments\":[{\"name\":\"precomputed_dense_v1\",\"kind\":\"embedding\",\"field\":\"embedding\",\"expected_dims\":3}]}";
    try validateEmbeddingProducerOwnershipJson(std.testing.allocator, externally_materialized);
    try std.testing.expectError(
        error.MissingEmbeddingArtifactProducer,
        validateEmbeddingProducerOwnershipJsonWithOptions(
            std.testing.allocator,
            externally_materialized,
            .{ .require_owner_for_missing_producer = true },
        ),
    );

    const consumed_without_owner =
        \\{"consumer":{"type":"embeddings","dimension":3,"sources":[{"artifact":"precomputed_dense_v1"}]},"enrichments":[{"name":"precomputed_dense_v1","kind":"embedding","field":"embedding","expected_dims":3}]}
    ;
    try std.testing.expectError(
        error.MissingEmbeddingArtifactProducer,
        validateEmbeddingProducerOwnershipJson(std.testing.allocator, consumed_without_owner),
    );

    const owner_missing_region =
        \\{"owner":{"type":"embeddings","field":"body","dimension":3,"embedding_name":"document_dense_v1","embedder":{"provider":"antfly","model":"test-model"},"semantic_producer":"{\"version\":2,\"provider\":\"antfly\",\"model\":\"test-model\",\"endpoint\":\"antfly:embedded\",\"request_format\":\"\",\"sparse\":false,\"multimodal\":false,\"input_type\":\"\",\"truncate\":\"\"}"},"enrichments":[{"name":"document_dense_v1","kind":"embedding","field":"body","expected_dims":3}]}
    ;
    try std.testing.expectError(
        error.InvalidEmbeddingArtifactProducer,
        validateEmbeddingProducerOwnershipJsonWithOptions(
            std.testing.allocator,
            owner_missing_region,
            .{ .require_stable_owner_identity = true },
        ),
    );
}

test "catalog ownership rejects duplicate executable owners and endpoint mismatches" {
    const duplicate_owners =
        \\{"owner_a":{"type":"embeddings","field":"body","dimension":3,"embedding_name":"dense_v1","embedder":{"provider":"antfly","model":"model-a"}},"owner_b":{"type":"embeddings","field":"body","dimension":3,"embedding_name":"dense_v1","embedder":{"provider":"antfly","model":"model-b"}},"enrichments":[{"name":"dense_v1","kind":"embedding","field":"body","expected_dims":3}]}
    ;
    try std.testing.expectError(
        error.InvalidEmbeddingArtifactProducer,
        validateEmbeddingProducerOwnershipJsonWithOptions(
            std.testing.allocator,
            duplicate_owners,
            .{ .require_owner_for_missing_producer = true },
        ),
    );

    const mismatched_endpoint =
        \\{"owner":{"type":"embeddings","field":"body","dimension":3,"embedding_name":"dense_v1","embedder":{"provider":"antfly","model":"model-a"},"semantic_producer":"{\"version\":2,\"provider\":\"antfly\",\"model\":\"model-a\",\"endpoint\":\"antfly:embedded\",\"region\":\"\",\"request_format\":\"\",\"sparse\":false,\"multimodal\":false,\"input_type\":\"\",\"truncate\":\"\"}"},"enrichments":[{"name":"dense_v1","kind":"embedding","field":"body","expected_dims":3,"producer_json":"{\"version\":2,\"provider\":\"antfly\",\"model\":\"model-a\",\"endpoint\":\"https://wrong.example/ai/v1\",\"region\":\"\",\"request_format\":\"\",\"sparse\":false,\"multimodal\":false,\"input_type\":\"\",\"truncate\":\"\"}"}]}
    ;
    try std.testing.expectError(
        error.InvalidEmbeddingArtifactProducer,
        validateEmbeddingProducerOwnershipJson(std.testing.allocator, mismatched_endpoint),
    );
}

fn registerArtifactManagedEmbeddingLookup(
    alloc: std.mem.Allocator,
    root: std.json.Value,
    index_name: []const u8,
    artifact_name: []const u8,
    cfg: EmbeddingRecipe,
    options: InitOptions,
    entries: *std.ArrayListUnmanaged(ManagedEmbeddingEntry),
) !void {
    // Inline embedding enrichments may omit producer_json when another managed
    // index in the same catalog is the authoritative executable owner. Reuse
    // that entry directly; requiring a duplicated producer document would make
    // the durable owner ambiguous and prevent a second index from consuming the
    // same artifact stream.
    if (managedEntryIndexForArtifact(entries.items, artifact_name)) |entry_index| {
        var enrichment: ?std.json.Value = null;
        try findEmbeddingEnrichmentValue(root, artifact_name, &enrichment);
        const enrichment_value = enrichment orelse return error.MissingEmbeddingArtifactEnrichment;
        const enrichment_object = switch (enrichment_value) {
            .object => |object| object,
            else => return error.InvalidEmbeddingArtifactProducer,
        };
        if (enrichment_object.get("producer_json") == null) {
            const existing = &entries.items[entry_index];
            const sparse = cfg.sparse orelse false;
            if (existing.sparse != sparse) return error.InvalidEmbeddingArtifactProducer;
            const expected_dims = try embeddingEnrichmentExpectedDimensionsOptional(enrichment_value);
            if (sparse) {
                if (expected_dims != null) return error.ConflictingEmbeddingArtifactDimensions;
            } else {
                const declared_dims = try resolveDeclaredEmbeddingDimensionsRequired(cfg);
                if ((expected_dims orelse return error.EmbeddingArtifactDimensionRequired) != declared_dims or
                    existing.dimensions != declared_dims)
                {
                    return error.ConflictingEmbeddingArtifactDimensions;
                }
            }
            try appendManagedEntryLookupAlias(alloc, existing, index_name);
            return;
        }
    }

    var built = try buildArtifactManagedEmbeddingEntry(
        alloc,
        root,
        index_name,
        artifact_name,
        cfg,
        options,
    );
    errdefer built.entry.deinit(alloc);

    if (managedEntryIndexForArtifact(entries.items, artifact_name)) |entry_index| {
        const existing = &entries.items[entry_index];
        const equivalent = if (built.semantic_identity_only)
            managedEmbeddingEntriesSemanticallyEquivalent(existing, &built.entry)
        else
            managedEmbeddingEntriesEquivalentForLookup(existing, &built.entry);
        if (!equivalent) return error.InvalidEmbeddingArtifactProducer;
        try appendManagedEntryLookupAlias(alloc, existing, index_name);
        built.entry.deinit(alloc);
        return;
    }

    // V2 producer documents are credential-free provenance, not executable
    // configuration. They are only valid when an existing managed index owns
    // the matching artifact and supplies its runtime settings.
    if (built.semantic_identity_only) return error.InvalidEmbeddingArtifactProducer;
    try entries.append(alloc, built.entry);
}

fn addArtifactBackedManagedEmbeddingEntries(
    alloc: std.mem.Allocator,
    root: std.json.Value,
    options: InitOptions,
    entries: *std.ArrayListUnmanaged(ManagedEmbeddingEntry),
    sparse_kind: ?bool,
) !void {
    const object = root.object;
    var it = object.iterator();
    while (it.next()) |entry| {
        if (index_metadata.isOpaqueEntry(entry.key_ptr.*)) continue;
        const index_object = switch (entry.value_ptr.*) {
            .object => |value| value,
            else => continue,
        };
        const type_value = index_object.get("type") orelse continue;
        if (type_value != .string or !std.mem.eql(u8, type_value.string, "embeddings")) continue;
        if (index_object.get("embedder") != null) continue;

        var parsed_cfg = try parseEmbeddingsIndexConfigFromValue(alloc, entry.value_ptr.*);
        defer parsed_cfg.deinit();
        const cfg = parsed_cfg.value;
        if (cfg.external orelse false) continue;
        if (sparse_kind) |selected| if ((cfg.sparse orelse false) != selected) continue;

        if (cfg.embedding_name) |artifact_name| {
            try registerArtifactManagedEmbeddingLookup(
                alloc,
                root,
                entry.key_ptr.*,
                artifact_name,
                cfg,
                options,
                entries,
            );
        }
        if (cfg.sources) |sources| {
            for (sources) |source| {
                try registerArtifactManagedEmbeddingLookup(
                    alloc,
                    root,
                    entry.key_ptr.*,
                    source.artifact,
                    cfg,
                    options,
                    entries,
                );
            }
        }
    }
}

fn parseManagedEmbeddingEntry(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    value: std.json.Value,
    options: InitOptions,
    sparse_kind: ?bool,
) !?ManagedEmbeddingEntry {
    const root = switch (value) {
        .object => |object| object,
        else => return null,
    };

    const type_value = root.get("type") orelse return null;
    if (type_value != .string or !std.mem.eql(u8, type_value.string, "embeddings")) return null;

    var parsed_cfg = try parseEmbeddingsIndexConfigFromValue(alloc, value);
    defer parsed_cfg.deinit();
    const cfg = parsed_cfg.value;

    const external = cfg.external orelse false;
    if (external) return null;

    const sparse = cfg.sparse orelse false;
    if (sparse_kind) |expected_sparse| if (sparse != expected_sparse) return null;

    const embedder = root.get("embedder") orelse return null;
    const declared_dims = if (sparse) null else try resolveDeclaredEmbeddingDimensions(cfg);
    var semantic_binding = try catalogSemanticExecutionBindingAlloc(
        alloc,
        value,
        options,
        sparse,
        declared_dims,
    );
    defer if (semantic_binding) |*binding| binding.deinit(alloc);
    const dims = if (sparse)
        0
    else if (declared_dims) |declared|
        declared
    else
        try resolveEmbeddingDimensionsForManagedConfigWithSemanticBinding(
            alloc,
            index_name,
            cfg,
            embedder,
            options,
            semantic_binding,
        );
    return try buildManagedEmbeddingEntry(alloc, index_name, cfg, embedder, options, dims, semantic_binding);
}

const CatalogSemanticExecutionBinding = struct {
    endpoint: []u8,
    region: []u8,
    project_id: []u8,
    embedded: bool,

    pub fn deinit(self: *CatalogSemanticExecutionBinding, alloc: std.mem.Allocator) void {
        alloc.free(self.endpoint);
        if (self.region.len > 0) alloc.free(self.region);
        if (self.project_id.len > 0) alloc.free(self.project_id);
        self.* = undefined;
    }
};

/// Resolve the durable endpoint and deployment mode before constructing an
/// executable entry. The raw embedder remains authoritative for credentials
/// and pacing, but a runtime loading admitted catalog state must never consult
/// its own endpoint or region defaults first and then overwrite the result.
fn catalogSemanticExecutionBindingAlloc(
    alloc: std.mem.Allocator,
    value: std.json.Value,
    options: InitOptions,
    sparse: bool,
    dimensions: ?u32,
) !?CatalogSemanticExecutionBinding {
    const root = switch (value) {
        .object => |object| object,
        else => return error.InvalidEmbeddingArtifactProducer,
    };
    const semantic = root.get("semantic_producer") orelse return null;
    if (semantic != .string or semantic.string.len == 0)
        return error.InvalidEmbeddingArtifactProducer;

    try validateCatalogOwnerSemanticIdentity(alloc, .{
        .sparse = sparse,
        .dimensions = dimensions,
        .semantic_producer_json = semantic.string,
        .index_value = value,
    });

    var identity = std.json.parseFromSlice(std.json.Value, alloc, semantic.string, .{}) catch
        return error.InvalidEmbeddingArtifactProducer;
    defer identity.deinit();
    if ((try producer_identity.sparseFlag(identity.value)) == null)
        return error.InvalidEmbeddingArtifactProducer;
    const endpoint = try semanticIdentityStringField(identity.value, "endpoint");
    const region = try semanticIdentityStringField(identity.value, "region");
    const project_id = try semanticIdentityOptionalStringField(identity.value, "project_id");
    const embedded = std.mem.eql(u8, endpoint, "antfly:embedded");
    if (embedded and options.antfly_provider == null)
        return error.InvalidEmbeddingArtifactProducer;

    const owned_endpoint = try alloc.dupe(u8, endpoint);
    errdefer alloc.free(owned_endpoint);
    const owned_region: []u8 = if (region.len > 0) try alloc.dupe(u8, region) else @constCast("");
    errdefer if (owned_region.len > 0) alloc.free(owned_region);
    const owned_project_id: []u8 = if (project_id.len > 0) try alloc.dupe(u8, project_id) else @constCast("");
    errdefer if (owned_project_id.len > 0) alloc.free(owned_project_id);
    return .{
        .endpoint = owned_endpoint,
        .region = owned_region,
        .project_id = owned_project_id,
        .embedded = embedded,
    };
}

/// Native gateway and typed vector adapters share transport precedence. A
/// process-local runtime is eligible only when no remote endpoint is selected.
pub fn hasRemoteAntflyEndpoint(embedder: embeddings_types.Config, default_endpoint: ?[]const u8) bool {
    if (embedder.url.len > 0) return true;
    if (resolveOptionalEnv(std.heap.page_allocator, "ANTFLY_INFERENCE_URL")) |value| {
        std.heap.page_allocator.free(value);
        return true;
    }
    return if (default_endpoint) |value| std.mem.trim(u8, value, " \t\r\n").len > 0 else false;
}

fn shouldUseAntflyProvider(embedder: embeddings_types.Config, options: InitOptions) bool {
    return options.antfly_provider != null and !hasRemoteAntflyEndpoint(embedder, options.inference_api_url);
}

const EmbeddingConnection = struct {
    reference: inference_config.InferenceModelReference,
    config: inference_config.Config.InferenceConnectionConfig,

    fn resolve(cfg: embeddings_types.Config, provider: ProviderKind, options: InitOptions) !?EmbeddingConnection {
        const reference = (try inference_config.InferenceModelReference.parse(cfg.model)) orelse return null;
        const connections = options.inference_connections orelse return error.ConnectionNotFound;
        const connection = try inference_config.resolveInferenceConnection(connections, reference.connection, "models.embed");
        if (!std.mem.eql(u8, connection.provider, @tagName(provider))) return error.ModelTaskMismatch;
        if (cfg.url.len != 0 or cfg.api_key != null or cfg.region.len != 0 or cfg.location.len != 0 or
            cfg.project_id.len != 0 or cfg.credentials_path.len != 0 or cfg.account_id != null or cfg.gateway_id != null) return error.InvalidManagedEmbeddingIndex;
        if (connection.url) |url| {
            if (!inference_config.validInferenceURL(url)) return error.InvalidConnectionURL;
        } else if (provider == .antfly) return error.ConnectionURLMissing;
        return .{ .reference = reference, .config = connection };
    }

    fn effective(self: EmbeddingConnection, original: embeddings_types.Config) embeddings_types.Config {
        var cfg = original;
        cfg.model = self.reference.model;
        cfg.url = self.config.url orelse "";
        cfg.api_key = self.config.api_key;
        cfg.account_id = self.config.account_id;
        cfg.gateway_id = self.config.gateway_id;
        cfg.region = self.config.region orelse "";
        cfg.project_id = self.config.project_id orelse "";
        cfg.location = self.config.location orelse "";
        cfg.credentials_path = self.config.credentials_path orelse "";
        return cfg;
    }

    fn endpoint(self: EmbeddingConnection, alloc: std.mem.Allocator, provider: ProviderKind, cfg: embeddings_types.Config, region: []const u8) ![]u8 {
        return switch (provider) {
            .cloudflare => embeddings_types.cloudflare.baseUrl(alloc, cfg.account_id, self.config.url),
            .openai => resolveOpenAiBaseUrl(alloc, cfg),
            .openrouter => resolveOpenRouterBaseUrl(alloc, cfg),
            .ollama => resolveOllamaBaseUrl(alloc, cfg),
            .cohere => resolveCohereBaseUrl(alloc, cfg),
            .gemini => resolveGeminiBaseUrl(alloc, cfg),
            .bedrock => resolveBedrockEndpoint(alloc, cfg, region),
            .vertex => resolveVertexBaseUrl(alloc, cfg, region),
            .antfly => normalizeAntflyInferenceBaseUrl(alloc, self.config.url.?),
        };
    }
};

const ScopedEmbeddingHttp = struct {
    arena: std.heap.ArenaAllocator,
    client: httpx.Client,
    headers: inference_config.InferenceRequestHeaders,
    attempts: @import("../common/inference_telemetry.zig").ProviderAttempts,

    fn create(alloc: std.mem.Allocator, connection: EmbeddingConnection, endpoint: []const u8, options: InitOptions) !*ScopedEmbeddingHttp {
        const self = try alloc.create(ScopedEmbeddingHttp);
        errdefer alloc.destroy(self);
        self.arena = std.heap.ArenaAllocator.init(alloc);
        errdefer self.arena.deinit();
        const arena = self.arena.allocator();
        const scope: ?inference_config.InferenceAttributionScope = if (connection.config.attribution == null or options.attribution_principal == null)
            null
        else if (options.attribution_scope) |trusted|
            .{
                .tenant = try arena.dupe(u8, trusted.tenant),
                .project = if (trusted.project) |project| try arena.dupe(u8, project) else null,
            }
        else
            try inference_config.inferenceScopeFromAuthenticatedMetadata(arena, options.attribution_metadata_json);
        const identity: ?inference_config.InferenceAttributionIdentity = if (options.attribution_principal != null)
            inference_config.authenticatedInferenceAttribution(connection.config.attribution, options.attribution_principal, scope)
        else if (options.enable_index_attribution)
            .{ .workload = .{ .operation = .index_embed, .physical_table = options.source_table } }
        else
            null;
        self.headers = try inference_config.InferenceRequestHeaders.init(self.arena.allocator(), connection.config, options.secret_store, identity);
        self.attempts = .{
            .connection = try arena.dupe(u8, connection.reference.connection),
            .task = "embed",
            .model = try arena.dupe(u8, connection.reference.model),
            .billing_principal = if (connection.config.attribution != null)
                if (options.attribution_principal) |principal| try arena.dupe(u8, principal) else null
            else
                null,
            .billing_scope = inference_config.InferenceAttributionIdentity.billingScope(identity),
            .billing_workload = if (connection.config.attribution != null) if (identity) |value| switch (value) {
                .workload => |workload| try arena.dupe(u8, workload.physical_table),
                else => null,
            } else null else null,
        };
        const default_url = if (connection.config.url == null) try self.arena.allocator().dupe(u8, endpoint) else null;
        const transport = try connection.config.transportConfigWithDefaultURL(.{
            .request_headers = self.headers.source(),
            .attempt_result_observer = self.attempts.observer(),
            .keep_alive = true,
            .max_response_size = remote_embedding_max_response_bytes,
            .timeouts = httpx.Timeouts.uniform(max_embedding_request_timeout_ms),
        }, default_url);
        self.client = httpx.Client.initWithConfig(std.heap.smp_allocator, options.io orelse return error.InferenceTransportUnavailable, transport);
        return self;
    }

    fn deinit(self: *ScopedEmbeddingHttp, alloc: std.mem.Allocator) void {
        self.client.deinit();
        self.arena.deinit();
        alloc.destroy(self);
    }
};

fn buildManagedEmbeddingEntry(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    cfg: EmbeddingRecipe,
    embedder: std.json.Value,
    options: InitOptions,
    dimensions: u32,
    semantic_binding: ?CatalogSemanticExecutionBinding,
) !ManagedEmbeddingEntry {
    const sparse = cfg.sparse orelse false;
    var original_cfg = parseEmbedderConfigFromValue(alloc, embedder) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidManagedEmbeddingIndex,
    };
    defer original_cfg.deinit(alloc);

    const provider = try parseEmbedderProvider(original_cfg);
    const connection = try EmbeddingConnection.resolve(original_cfg, provider, options);
    const embedder_cfg = if (connection) |selected| selected.effective(original_cfg) else original_cfg;
    if (embedder_cfg.model.len == 0 and provider != .antfly) return error.InvalidManagedEmbeddingIndex;
    const bedrock_request_format = if (provider == .bedrock)
        try bedrock_provider.resolveRequestFormat(
            embedder_cfg.model,
            try bedrock_provider.parseRequestFormat(embedder_cfg.request_format),
        )
    else
        bedrock_provider.RequestFormat.auto;
    var rate_limit = try provider_limits.Policy.fromConfig(embedder_cfg.rate_limit);
    if (embedder_cfg.rate_limit != null) {
        if (embedder.object.contains("requests_per_minute") or embedder.object.contains("burst"))
            return error.ConflictingRateLimitPolicy;
    } else {
        rate_limit.requests_per_minute = try resolveEmbedderRequestsPerMinute(embedder, provider);
        rate_limit.burst = try resolveEmbedderBurst(embedder, provider);
        // Legacy single-request pacing promised a non-bursting provider path.
        // Anchor it to completion rather than an arbitrary transport margin.
        if (rate_limit.requests_per_minute != 0 and rate_limit.burst == 1)
            rate_limit.pacing = .completion;
    }
    if (rate_limit.tokens_per_minute != 0 and embedder_cfg.inputs != null and embedder_cfg.inputs.?.hasMedia())
        return error.UnsupportedMediaTokenBudget;
    const requests_per_minute = rate_limit.requests_per_minute;
    const burst = rate_limit.burst;
    const antfly_provider = if (semantic_binding) |binding|
        if (binding.embedded)
            options.antfly_provider orelse return error.InvalidEmbeddingArtifactProducer
        else
            null
    else if (isAntflyProvider(provider) and shouldUseAntflyProvider(embedder_cfg, options))
        options.antfly_provider
    else
        null;
    const owned_index_name = try alloc.dupe(u8, index_name);
    errdefer alloc.free(owned_index_name);
    const owned_embedding_name: []u8 = if (cfg.embedding_name) |embedding_name| try alloc.dupe(u8, embedding_name) else @constCast("");
    errdefer if (owned_embedding_name.len > 0) alloc.free(owned_embedding_name);
    const sources = cfg.sources orelse &.{};
    const owned_embedding_names: [][]u8 = if (sources.len > 0) try alloc.alloc([]u8, sources.len) else &.{};
    var owned_embedding_names_len: usize = 0;
    errdefer {
        for (owned_embedding_names[0..owned_embedding_names_len]) |name| alloc.free(name);
        if (owned_embedding_names.len > 0) alloc.free(owned_embedding_names);
    }
    for (sources, 0..) |source, i| {
        owned_embedding_names[i] = try alloc.dupe(u8, source.artifact);
        owned_embedding_names_len += 1;
    }
    const model_identity: []u8 = if (embedder_cfg.model_identity.len > 0) try alloc.dupe(u8, embedder_cfg.model_identity) else @constCast("");
    errdefer if (model_identity.len > 0) alloc.free(model_identity);
    const owned_model = try alloc.dupe(u8, embedder_cfg.model);
    errdefer alloc.free(owned_model);

    const provider_region: []u8 = if (semantic_binding) |binding|
        if (binding.region.len > 0) try alloc.dupe(u8, binding.region) else @constCast("")
    else if (provider == .bedrock)
        try resolveBedrockRegion(alloc, embedder_cfg)
    else if (provider == .vertex)
        try resolveVertexLocation(alloc, embedder_cfg)
    else
        @constCast("");
    errdefer if (provider_region.len > 0) alloc.free(provider_region);
    const project_id: []u8 = if (provider == .vertex and semantic_binding != null)
        try alloc.dupe(u8, semantic_binding.?.project_id)
    else if (provider == .vertex and embedder_cfg.project_id.len > 0)
        try alloc.dupe(u8, embedder_cfg.project_id)
    else
        @constCast("");
    errdefer if (project_id.len > 0) alloc.free(project_id);
    const credentials_path: []u8 = if (provider == .vertex and embedder_cfg.credentials_path.len > 0)
        try alloc.dupe(u8, embedder_cfg.credentials_path)
    else
        @constCast("");
    errdefer if (credentials_path.len > 0) alloc.free(credentials_path);
    const location: []u8 = if (provider == .vertex)
        try alloc.dupe(u8, provider_region)
    else
        @constCast("");
    errdefer if (location.len > 0) alloc.free(location);
    if (connection) |selected| {
        if (semantic_binding) |binding| {
            const endpoint = try selected.endpoint(alloc, provider, embedder_cfg, provider_region);
            defer alloc.free(endpoint);
            if (binding.embedded or !std.mem.eql(u8, endpoint, binding.endpoint)) return error.InvalidEmbeddingArtifactProducer;
            if (provider == .bedrock and embedder_cfg.region.len > 0 and !std.mem.eql(u8, embedder_cfg.region, binding.region)) return error.InvalidEmbeddingArtifactProducer;
            if (provider == .vertex and (embedder_cfg.location.len > 0 and !std.mem.eql(u8, embedder_cfg.location, binding.region) or
                embedder_cfg.project_id.len > 0 and !std.mem.eql(u8, embedder_cfg.project_id, binding.project_id))) return error.InvalidEmbeddingArtifactProducer;
        }
    }
    const base_url = if (provider == .antfly and antfly_provider == null and connection == null and (options.provider_http == null or options.provider_http.?.config.request_origin == null))
        try remoteAntflyExecutionBaseUrl(alloc, embedder_cfg, options, semantic_binding, try @import("../common/provider_transport_route.zig").configured())
    else if (semantic_binding) |binding|
        try alloc.dupe(u8, if (binding.embedded) "" else binding.endpoint)
    else if (connection) |selected|
        try selected.endpoint(alloc, provider, embedder_cfg, provider_region)
    else switch (provider) {
        .cloudflare => try embeddings_types.cloudflare.baseUrl(alloc, embedder_cfg.account_id, if (embedder_cfg.url.len > 0) embedder_cfg.url else null),
        .openai => try resolveOpenAiBaseUrl(alloc, embedder_cfg),
        .openrouter => try resolveOpenRouterBaseUrl(alloc, embedder_cfg),
        .ollama => try resolveOllamaBaseUrl(alloc, embedder_cfg),
        .bedrock => try resolveBedrockEndpoint(alloc, embedder_cfg, provider_region),
        .cohere => try resolveCohereBaseUrl(alloc, embedder_cfg),
        .gemini => try resolveGeminiBaseUrl(alloc, embedder_cfg),
        .vertex => try resolveVertexBaseUrl(alloc, embedder_cfg, provider_region),
        .antfly => if (antfly_provider != null)
            try alloc.dupe(u8, "")
        else
            try resolveAntflyInferenceBaseUrl(alloc, embedder_cfg, options),
    };
    errdefer alloc.free(base_url);
    const gateway_id = if (embedder_cfg.gateway_id) |id| try alloc.dupe(u8, id) else null;
    errdefer if (gateway_id) |id| alloc.free(id);
    const input_type = if (embedder_cfg.input_type.len > 0) try alloc.dupe(u8, embedder_cfg.input_type) else @constCast("");
    errdefer if (input_type.len > 0) alloc.free(input_type);
    const query_input_type = if (embedder_cfg.query_input_type.len > 0) try alloc.dupe(u8, embedder_cfg.query_input_type) else @constCast("");
    errdefer if (query_input_type.len > 0) alloc.free(query_input_type);
    const document_input_type = if (embedder_cfg.document_input_type.len > 0) try alloc.dupe(u8, embedder_cfg.document_input_type) else @constCast("");
    errdefer if (document_input_type.len > 0) alloc.free(document_input_type);
    const query_instruction = if (embedder_cfg.query_instruction.len > 0) try alloc.dupe(u8, embedder_cfg.query_instruction) else @constCast("");
    errdefer if (query_instruction.len > 0) alloc.free(query_instruction);
    const truncate = if (embedder_cfg.truncate.len > 0) try alloc.dupe(u8, embedder_cfg.truncate) else @constCast("");
    errdefer if (truncate.len > 0) alloc.free(truncate);
    const source_table: []u8 = if (options.source_table.len > 0)
        try alloc.dupe(u8, options.source_table)
    else
        @constCast("");
    errdefer if (source_table.len > 0) alloc.free(source_table);
    var api_key = switch (provider) {
        .cloudflare => try common_secrets.SecretValue.initConfigOrProviderDefault(alloc, embedder_cfg.api_key, "CLOUDFLARE_API_TOKEN"),
        .openai => try common_secrets.SecretValue.initConfigOrProviderDefault(alloc, embedder_cfg.api_key, "OPENAI_API_KEY"),
        .openrouter => try common_secrets.SecretValue.initConfigOrProviderDefault(alloc, embedder_cfg.api_key, "OPENROUTER_API_KEY"),
        .cohere => try common_secrets.SecretValue.initConfigOrProviderDefault(alloc, embedder_cfg.api_key, "COHERE_API_KEY"),
        .gemini => try common_secrets.SecretValue.initConfigOrProviderDefault(alloc, embedder_cfg.api_key, "GEMINI_API_KEY"),
        // `base_url` is the endpoint this embedder will call (explicit, catalog
        // pinned, or the node default). Only the node default endpoint
        // receives the node credential.
        .antfly => try common_secrets.SecretValue.initConfigOrProviderDefault(
            alloc,
            embedder_cfg.api_key orelse if (sameAntflyInferenceEndpoint(base_url, options.inference_api_url))
                options.inference_api_key
            else
                null,
            "ANTFLY_INFERENCE_API_KEY",
        ),
        .bedrock, .vertex => if (embedder_cfg.api_key) |token|
            try common_secrets.SecretValue.initConfigOrProviderDefault(alloc, token, if (provider == .bedrock) "AWS_BEARER_TOKEN_BEDROCK" else "VERTEX_API_KEY")
        else
            null,
        .ollama => null,
    };
    errdefer if (api_key) |*owned_api_key| owned_api_key.deinit(alloc);

    var attribution_denied = false;
    const scoped_http = if (connection) |selected| ScopedEmbeddingHttp.create(alloc, selected, base_url, options) catch |err| blk: {
        if (err != error.InferenceAttributionDenied or !options.defer_attribution_denial) return err;
        attribution_denied = true;
        break :blk null;
    } else null;
    return .{
        .alloc = alloc,
        .io = options.io,
        .bounded_http_request = options.bounded_http_request,
        .shared_http_client = if (scoped_http) |http| &http.client else options.provider_http,
        .scoped_http = scoped_http,
        .attribution_denied = attribution_denied,
        .deadline_ns = options.deadline_ns,
        .cancellation = options.cancellation,
        .progress = options.progress,
        .index_name = owned_index_name,
        .embedding_name = owned_embedding_name,
        .embedding_names = owned_embedding_names,
        .provider = provider,
        .model = owned_model,
        .model_identity = model_identity,
        .base_url = base_url,
        .gateway_id = gateway_id,
        .source_table = source_table,
        .request_id = options.request_id,
        .region = provider_region,
        .project_id = project_id,
        .location = location,
        .credentials_path = credentials_path,
        .bedrock_request_format = bedrock_request_format,
        .google_request_format = if (provider == .vertex or provider == .gemini) try vertex_provider.requestFormat(@tagName(provider), embedder_cfg.request_format) else .predict,
        .google_task_encoding = if (provider == .vertex or provider == .gemini) try vertex_provider.taskEncoding(try vertex_provider.requestFormat(@tagName(provider), embedder_cfg.request_format), embedder_cfg.task_encoding) else .task_type,
        .google_batch_size = embedder_cfg.batch_size,
        .input_type = input_type,
        .query_input_type = query_input_type,
        .document_input_type = document_input_type,
        .query_instruction = query_instruction,
        .truncate = truncate,
        .api_key = api_key,
        .secret_store = options.secret_store,
        .remote_content = options.remote_content,
        .dimensions = dimensions,
        .sparse = sparse,
        .declared_inputs = embedder_cfg.inputs,
        .rate_limit = rate_limit,
        .guarded_attempt = if (options.admission_guard) |guard| .{ .guard = guard, .quota = null } else null,
        .requests_per_minute = requests_per_minute,
        .burst = burst,
        .antfly_provider = antfly_provider,
        // Discovery keys include explicit routing selectors, while a managed
        // client's fixed and attribution headers are applied by its transport.
        // A lease from one such client cannot be reused by another policy scope.
        .shared_remote_capability_cache = if (provider == .antfly and antfly_provider == null and connection == null)
            options.remote_capability_cache
        else
            null,
        .remote_capability_cache = if (provider == .antfly and antfly_provider == null and (connection != null or options.remote_capability_cache == null))
            remote_capabilities.Cache.init(alloc, options.io orelse std.Io.Threaded.global_single_threaded.io())
        else
            null,
    };
}

test "managed embedder pins a connection endpoint without persisting credentials" {
    const a = std.testing.allocator;
    var config = try inference_config.Config.parseFromSlice(a,
        \\{"connections":{"private":{"kind":"inference","capabilities":["models.embed"],"inference":{"provider":"openai","url":"https://gateway.internal","api_key":"local-secret","headers":{"X-Team":"indexing"}}}}}
    );
    defer config.deinit();
    const raw =
        \\{"type":"embeddings","field":"body","dimension":2,"embedder":{"provider":"openai","model":"connections/private/models/text-embedding-3-small"}}
    ;
    var parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
    defer parsed.deinit();
    const options: InitOptions = .{ .io = std.testing.io, .inference_connections = &config.connections };
    const identity = try embeddingSemanticProducerJsonAllocWithOptions(a, parsed.value, options);
    defer a.free(identity);
    try std.testing.expect(std.mem.indexOf(u8, identity, "https://gateway.internal/v1") != null);
    try std.testing.expect(std.mem.indexOf(u8, identity, "connections/private/models/text-embedding-3-small") != null);
    try std.testing.expect(std.mem.indexOf(u8, identity, "local-secret") == null);
    try std.testing.expect(std.mem.indexOf(u8, identity, "X-Team") == null);
}

test "managed embedder isolates Antfly capability leases from the shared runtime" {
    const a = std.testing.allocator;
    var config = try inference_config.Config.parseFromSlice(a,
        \\{"connections":{"private":{"kind":"inference","capabilities":["models.embed"],"inference":{"provider":"antfly","url":"https://gateway.internal/ai/v1","api_key":"fixture","headers":{"X-Team":"docs"}}}}}
    );
    defer config.deinit();
    var shared_cache = remote_capabilities.Cache.init(a, std.testing.io);
    defer shared_cache.deinit();
    const indexes =
        \\{"search":{"type":"embeddings","field":"body","dimension":2,"embedder":{"provider":"antfly","model":"connections/private/models/embeddinggemma2"}}}
    ;
    var first = try ManagedEmbedder.initFromIndexesJsonWithOptions(a, indexes, .{
        .io = std.testing.io,
        .inference_connections = &config.connections,
        .remote_capability_cache = &shared_cache,
    });
    defer first.deinit();
    var second = try ManagedEmbedder.initFromIndexesJsonWithOptions(a, indexes, .{
        .io = std.testing.io,
        .inference_connections = &config.connections,
        .remote_capability_cache = &shared_cache,
    });
    defer second.deinit();
    const first_cache = first.findQueryEntry("search").?.capabilityCache().?;
    const second_cache = second.findQueryEntry("search").?.capabilityCache().?;
    try std.testing.expect(first_cache != &shared_cache);
    try std.testing.expect(second_cache != &shared_cache);
    try std.testing.expect(first_cache != second_cache);
}

test "managed embedder takes Cloudflare routing and credentials from the connection" {
    const a = std.testing.allocator;
    var config = try inference_config.Config.parseFromSlice(a,
        \\{"connections":{"workers":{"kind":"inference","capabilities":["models.embed"],"inference":{"provider":"cloudflare","account_id":"account","gateway_id":"gateway","api_key":"fixture"}}}}
    );
    defer config.deinit();
    const options: InitOptions = .{ .inference_connections = &config.connections };
    var index = try embeddings_types.parseConfigFromSlice(a,
        \\{"provider":"cloudflare","model":"connections/workers/models/@cf/baai/bge-base-en-v1.5"}
    );
    defer index.deinit(a);
    const connection = (try EmbeddingConnection.resolve(index, .cloudflare, options)).?;
    const effective = connection.effective(index);
    try std.testing.expectEqualStrings("@cf/baai/bge-base-en-v1.5", effective.model);
    try std.testing.expectEqualStrings("gateway", effective.gateway_id.?);
    try std.testing.expectEqualStrings("fixture", effective.api_key.?);
    const endpoint = try connection.endpoint(a, .cloudflare, effective, "");
    defer a.free(endpoint);
    try std.testing.expectEqualStrings("https://api.cloudflare.com/client/v4/accounts/account/ai/v1", endpoint);
    var overridden = index;
    overridden.account_id = "another-account";
    try std.testing.expectError(error.InvalidManagedEmbeddingIndex, EmbeddingConnection.resolve(overridden, .cloudflare, options));
}

test "managed embedder pins cloud connection placement and excludes bearer tokens" {
    const a = std.testing.allocator;
    var config = try inference_config.Config.parseFromSlice(a,
        \\{"connections":{"google":{"kind":"inference","capabilities":["models.embed"],"inference":{"provider":"vertex","url":"https://vertex.internal","project_id":"production","location":"us-central1","api_key":"token-value"}},"aws":{"kind":"inference","capabilities":["models.embed"],"inference":{"provider":"bedrock","url":"https://bedrock.internal","region":"us-west-2","api_key":"token-value"}},"regional":{"kind":"inference","capabilities":["models.embed"],"inference":{"provider":"bedrock","region":"eu-west-1"}}}}
    );
    defer config.deinit();
    const options: InitOptions = .{ .io = std.testing.io, .inference_connections = &config.connections };
    for ([_]struct { index: []const u8, endpoint_prefix: []const u8, region: []const u8 }{
        .{
            .index = "{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":2,\"embedder\":{\"provider\":\"vertex\",\"model\":\"connections/google/models/text-embedding-005\"}}",
            .endpoint_prefix = "https://vertex.internal",
            .region = "us-central1",
        },
        .{
            .index = "{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":2,\"embedder\":{\"provider\":\"bedrock\",\"model\":\"connections/aws/models/amazon.titan-embed-text-v2:0\"}}",
            .endpoint_prefix = "https://bedrock.internal",
            .region = "us-west-2",
        },
        .{
            .index = "{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":2,\"embedder\":{\"provider\":\"bedrock\",\"model\":\"connections/regional/models/amazon.titan-embed-text-v2:0\"}}",
            .endpoint_prefix = "https://bedrock-runtime.eu-west-1.amazonaws.com",
            .region = "eu-west-1",
        },
    }) |fixture| {
        var index = try std.json.parseFromSlice(std.json.Value, a, fixture.index, .{});
        defer index.deinit();
        const identity = try embeddingSemanticProducerJsonAllocWithOptions(a, index.value, options);
        defer a.free(identity);
        var decoded = try std.json.parseFromSlice(std.json.Value, a, identity, .{});
        defer decoded.deinit();
        try std.testing.expect(std.mem.startsWith(u8, decoded.value.object.get("endpoint").?.string, fixture.endpoint_prefix));
        try std.testing.expectEqualStrings(fixture.region, decoded.value.object.get("region").?.string);
        try std.testing.expect(std.mem.indexOf(u8, identity, "token-value") == null);
    }
}

test "managed embedder binds default endpoint and request headers to the same client" {
    const a = std.testing.allocator;
    var config = try inference_config.Config.parseFromSlice(a,
        \\{"connections":{"aws":{"kind":"inference","capabilities":["models.embed"],"inference":{"provider":"bedrock","region":"eu-west-1","allow_private_ips":false,"headers":{"X-Team":"indexing"}}}}}
    );
    defer config.deinit();
    const indexes =
        \\{"search":{"type":"embeddings","field":"body","dimension":2,"embedder":{"provider":"bedrock","model":"connections/aws/models/amazon.titan-embed-text-v2:0"}}}
    ;
    var managed = try ManagedEmbedder.initFromIndexesJsonWithOptions(a, indexes, .{
        .io = std.testing.io,
        .inference_connections = &config.connections,
    });
    defer managed.deinit();
    const entry = managed.findQueryEntry("search").?;
    const client_cfg = entry.scoped_http.?.client.config;
    try std.testing.expectEqualStrings("bedrock-runtime.eu-west-1.amazonaws.com", client_cfg.request_origin.?.host.?);
    try std.testing.expect(client_cfg.address_filter != null);
    const source = client_cfg.request_headers.?;
    var headers = httpx.Headers.init(a);
    defer headers.deinit();
    try source.apply(source.context, &headers);
    try std.testing.expectEqualStrings("indexing", headers.get("X-Team").?);
}

test "managed embedder forwards billing only for a mapped query principal" {
    const a = std.testing.allocator;
    var config = try inference_config.Config.parseFromSlice(a,
        \\{"connections":{"private":{"kind":"inference","capabilities":["models.embed"],"inference":{"provider":"openai","url":"https://gateway.internal","attribution":{"header":"X-Billing-Team","principals":{"alice":"team-a"},"projects":{"acme/search":"search-team"}}}}}}
    );
    defer config.deinit();
    const indexes =
        \\{"search":{"type":"embeddings","field":"body","dimension":2,"embedder":{"provider":"openai","model":"connections/private/models/text-embedding-3-small"}}}
    ;
    var options: InitOptions = .{
        .io = std.testing.io,
        .inference_connections = &config.connections,
        .attribution_principal = "alice",
        .defer_attribution_denial = true,
    };
    var allowed = try ManagedEmbedder.initFromIndexesJsonWithOptions(a, indexes, options);
    defer allowed.deinit();
    const allowed_entry = allowed.findQueryEntry("search").?;
    const source = allowed_entry.scoped_http.?.client.config.request_headers.?;
    var headers = httpx.Headers.init(a);
    defer headers.deinit();
    try source.apply(source.context, &headers);
    try std.testing.expectEqualStrings("team-a", headers.get("X-Billing-Team").?);

    options.attribution_metadata_json = "{\"tenant_id\":\"acme\",\"project_id\":\"search\"}";
    var scoped = try ManagedEmbedder.initFromIndexesJsonWithOptions(a, indexes, options);
    defer scoped.deinit();
    const scoped_source = scoped.findQueryEntry("search").?.scoped_http.?.client.config.request_headers.?;
    var scoped_headers = httpx.Headers.init(a);
    defer scoped_headers.deinit();
    try scoped_source.apply(scoped_source.context, &scoped_headers);
    try std.testing.expectEqualStrings("search-team", scoped_headers.get("X-Billing-Team").?);

    options.attribution_metadata_json = "{\"tenant_id\":\"other\",\"project_id\":\"search\"}";
    var cross_tenant = try ManagedEmbedder.initFromIndexesJsonWithOptions(a, indexes, options);
    defer cross_tenant.deinit();
    try std.testing.expectError(error.InferenceAttributionDenied, cross_tenant.prepareQueryEmbedding(a, "search", 0, null, "", null));

    options.attribution_metadata_json = "";
    options.attribution_principal = "bob";
    var denied = try ManagedEmbedder.initFromIndexesJsonWithOptions(a, indexes, options);
    defer denied.deinit();
    try std.testing.expectError(error.InferenceAttributionDenied, denied.prepareQueryEmbedding(a, "search", 0, null, "", null));
}

fn isAntflyProvider(provider: ProviderKind) bool {
    return provider == .antfly;
}

fn resolveDeclaredEmbeddingDimensions(cfg: EmbeddingRecipe) !?u32 {
    if (cfg.dimension) |dimension| {
        return std.math.cast(u32, dimension) orelse error.InvalidCreateTableRequest;
    }
    if (cfg.embedder) |embedder| {
        const declared = switch (embedder) {
            .cloudflare_embedder_config => |value| value.dimensions orelse value.dimension,
            .ollama_embedder_config => null,
            .open_ai_embedder_config => |value| value.dimensions,
            .open_router_embedder_config => |value| value.dimensions,
            .bedrock_embedder_config => |value| value.dimension orelse value.dimensions,
            .cohere_embedder_config => null,
            .google_embedder_config => |value| value.dimension,
            .vertex_embedder_config => |value| value.dimension,
            .antfly_embedder_config => null,
        };
        if (declared) |dimension| {
            return std.math.cast(u32, dimension) orelse error.InvalidCreateTableRequest;
        }
    }
    return null;
}

fn resolveDeclaredEmbeddingDimensionsRequired(cfg: EmbeddingRecipe) !u32 {
    return (try resolveDeclaredEmbeddingDimensions(cfg)) orelse error.InvalidCreateTableRequest;
}

fn parseDimensionProbeValidation(root: std.json.ObjectMap) !DimensionProbeValidation {
    const value = root.get("validation") orelse return .strict;
    if (value != .string) return error.InvalidCreateTableRequest;
    if (std.mem.eql(u8, value.string, "strict")) return .strict;
    if (std.mem.eql(u8, value.string, "defer_probe")) return .defer_probe;
    return error.InvalidCreateTableRequest;
}

/// Inspect a dense provider without constructing an index or executing a
/// dimension probe. Returned capabilities contain only allocator-independent
/// bounded values; owned transport and entry state are released here.
pub fn denseModelCapabilities(
    alloc: std.mem.Allocator,
    embedder: std.json.Value,
    supplied_options: InitOptions,
) !inference_work.InferenceCapabilities {
    var options = supplied_options;
    const owned_io = try bindOwnedHttpIoIfNeeded(alloc, &options);
    defer deinitOwnedHttpIo(alloc, owned_io);
    var entry = try buildManagedEmbeddingEntry(alloc, "memory", .{}, embedder, options, 0, null);
    defer entry.deinit(alloc);
    return ManagedEmbedder.denseCapabilitiesForEntry(&entry, alloc);
}

fn resolveEmbeddingDimensionsForManagedConfig(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    cfg: EmbeddingRecipe,
    embedder: std.json.Value,
    options: InitOptions,
) !u32 {
    return try resolveEmbeddingDimensionsForManagedConfigWithSemanticBinding(
        alloc,
        index_name,
        cfg,
        embedder,
        options,
        null,
    );
}

fn resolveEmbeddingDimensionsForManagedConfigWithSemanticBinding(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    cfg: EmbeddingRecipe,
    embedder: std.json.Value,
    supplied_options: InitOptions,
    semantic_binding: ?CatalogSemanticExecutionBinding,
) !u32 {
    if (try resolveDeclaredEmbeddingDimensions(cfg)) |declared| return declared;
    var options = supplied_options;
    const owned_http_io = try bindOwnedHttpIoIfNeeded(alloc, &options);
    defer deinitOwnedHttpIo(alloc, owned_http_io);
    var managed = buildManagedEmbeddingEntry(alloc, index_name, cfg, embedder, options, 0, semantic_binding) catch |err| switch (err) {
        error.InvalidManagedEmbeddingIndex, error.InvalidAntflyInferenceBaseUrl => return error.InvalidCreateTableRequest,
        else => return err,
    };
    defer managed.deinit(alloc);
    try attachManagedBedrockCredentialCaches(alloc, (&managed)[0..1], options.provider_runtime);
    if (managed.provider == .bedrock) managed.provider_runtime = options.provider_runtime;
    return try resolveEmbeddingDimensionsForEntry(alloc, cfg, &managed, options.probe_retry_budget_ns);
}

fn resolveEmbeddingDimensionsForManagedConfigWithValidation(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    cfg: EmbeddingRecipe,
    embedder: std.json.Value,
    supplied_options: InitOptions,
    validation: DimensionProbeValidation,
) !u32 {
    const declared = try resolveDeclaredEmbeddingDimensions(cfg);
    var options = supplied_options;
    const owned_http_io = try bindOwnedHttpIoIfNeeded(alloc, &options);
    defer deinitOwnedHttpIo(alloc, owned_http_io);
    var managed = buildManagedEmbeddingEntry(alloc, index_name, cfg, embedder, options, declared orelse 0, null) catch |err| switch (err) {
        error.InvalidManagedEmbeddingIndex, error.InvalidAntflyInferenceBaseUrl => return error.InvalidCreateTableRequest,
        else => return err,
    };
    defer managed.deinit(alloc);
    try attachProviderQuota(&managed, options);
    try attachManagedBedrockCredentialCaches(alloc, (&managed)[0..1], options.provider_runtime);
    if (managed.provider == .bedrock) managed.provider_runtime = options.provider_runtime;
    return try resolveEmbeddingDimensionsForEntryWithValidation(alloc, &managed, declared, validation, options.probe_retry_budget_ns);
}

fn validateSparseEmbeddingForManagedConfig(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    cfg: EmbeddingRecipe,
    embedder: std.json.Value,
    supplied_options: InitOptions,
) !void {
    var options = supplied_options;
    const owned_http_io = try bindOwnedHttpIoIfNeeded(alloc, &options);
    defer deinitOwnedHttpIo(alloc, owned_http_io);
    var managed = buildManagedEmbeddingEntry(alloc, index_name, cfg, embedder, options, 0, null) catch |err| switch (err) {
        error.InvalidManagedEmbeddingIndex, error.InvalidAntflyInferenceBaseUrl => return error.InvalidCreateTableRequest,
        else => return err,
    };
    defer managed.deinit(alloc);
    try attachProviderQuota(&managed, options);
    try validateSparseEmbeddingForEntry(alloc, &managed, options.probe_retry_budget_ns);
}

fn validateSparseEmbeddingForEntry(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    probe_retry_budget_ns: ?u64,
) !void {
    _ = try probeEmbeddingRetryingTransient(void, validateSparseEmbeddingOnce, .{}, alloc, entry, .strict, probe_retry_budget_ns);
}

fn validateSparseEmbeddingOnce(alloc: std.mem.Allocator, entry: *const ManagedEmbeddingEntry) !void {
    var embedding = try embedSparseWithEntry(alloc, entry, dimension_probe_text);
    defer embedding.deinit(alloc);
}

fn resolveEmbeddingDimensionsForEntry(
    alloc: std.mem.Allocator,
    cfg: EmbeddingRecipe,
    entry: *const ManagedEmbeddingEntry,
    probe_retry_budget_ns: ?u64,
) !u32 {
    const declared = try resolveDeclaredEmbeddingDimensions(cfg);
    return try resolveEmbeddingDimensionsForEntryWithValidation(alloc, entry, declared, .strict, probe_retry_budget_ns);
}

fn resolveEmbeddingDimensionsForEntryWithValidation(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    declared: ?u32,
    validation: DimensionProbeValidation,
    probe_retry_budget_ns: ?u64,
) !u32 {
    const probe_dims = (try probeEmbeddingDimensionsRetryingTransient(alloc, entry, declared, validation, probe_retry_budget_ns)) orelse
        return declared orelse error.InvalidCreateTableRequest;
    if (probe_dims == 0) return error.InvalidCreateTableRequest;
    if (declared) |declared_dims| {
        if (declared_dims != probe_dims) return error.InvalidCreateTableRequest;
        return declared_dims;
    }
    return probe_dims;
}

/// Below this much remaining time, another provider attempt would almost
/// certainly be cut off before a real response could arrive. Stop and
/// surface `error.EmbeddingProbeUnavailable` instead of spending the last
/// sliver of the deadline on an attempt that cannot succeed.
const min_probe_attempt_remaining_ns: u64 = 250 * std.time.ns_per_ms;

/// Probe the provider for its embedding dimension, retrying a transient
/// failure with the operator-repair backoff schedule
/// (`repair_failure.repairTransientBackoffNs`) bounded by one absolute
/// deadline computed once at the start of the probe: `now + budget_ns`
/// (`probe_retry_budget_ns`, or `default_probe_retry_budget_ns` when null),
/// clipped to the caller's own request deadline (`entry.deadline_ns`) when
/// that is earlier.
///
/// `probe_retry_budget_ns` bounds *retrying*, never the first attempt:
/// `budget_ns == 0` means "retry nothing," not "give the first attempt no
/// time." The first attempt always keeps its normal deadline (the caller's
/// own deadline when set, otherwise `embeddingOperationDeadline`'s default
/// provider timeout) so a healthy provider still answers it; a budget of 0
/// just means a transient failure on that one attempt returns
/// `error.EmbeddingProbeUnavailable` immediately, with no backoff and no
/// retry, same as disabling the retry loop entirely.
///
/// A dimension probe fails transiently when the local `antfly` provider
/// refuses admission because memory is tight, or the model is still loading
/// right after `antfly inference pull`; table and index creation call this
/// at exactly that moment. Giving up on the first such failure turns an
/// ordinary startup race into a 503 that nothing retries, so loop here
/// instead and only surface `error.EmbeddingProbeUnavailable` once the
/// deadline is spent.
///
/// With a nonzero budget, every attempt shares that one deadline (via a
/// request overlay's `deadline_ns`, the same mechanism
/// `embeddingOperationDeadline` already uses to size a provider timeout)
/// instead of each computing its own fresh `max_embedding_request_timeout_ns`
/// window: without this, a provider that always times out could let each
/// retry restart a full fresh timeout, turning one bounded budget into
/// several minutes of real wall-clock waiting. A timed-out attempt
/// (`error.Timeout`) is itself transient and retries while time remains, via
/// `isOperationalEmbeddingProbeError`.
///
/// `EmbeddingProbeUnavailable` means "this is transient, ask again later" —
/// true only when the probe's *own* retry budget ran out while the caller
/// still had time. An already-expired (or mid-retry-expired) caller deadline
/// or cancellation is the caller's own signal, not a condition retrying
/// could ever fix, so it is never folded into that retryable error: it
/// surfaces as `error.Timeout`/`error.Cancelled` instead, whatever the
/// create-table/add-index path already maps a request deadline or
/// cancellation to.
///
/// Returns `null` only when `validation == .defer_probe` meets a transient
/// failure: deferring the probe already means the caller does not want to
/// block create on this provider call, so it never retries either — the
/// caller falls back to `declared`.
fn probeEmbeddingDimensionsRetryingTransient(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    declared: ?u32,
    validation: DimensionProbeValidation,
    probe_retry_budget_ns: ?u64,
) !?u32 {
    return probeEmbeddingRetryingTransient(u32, inferEmbeddingDimensionsFromEntry, .{declared orelse 0}, alloc, entry, validation, probe_retry_budget_ns);
}

/// Dense and sparse validation share deadline, cancellation, error identity,
/// quota and retry semantics. The result stays typed; sparse probes own and
/// release their output and return void instead of inventing dimensions.
fn probeEmbeddingRetryingTransient(
    comptime Result: type,
    comptime invoke: anytype,
    args: anytype,
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    validation: DimensionProbeValidation,
    probe_retry_budget_ns: ?u64,
) !?Result {
    // An already-expired caller deadline or cancellation can't be fixed by
    // retrying at all; surface it before spending a single attempt on it.
    try ensureEntryDeadline(entry);

    const budget_ns = probe_retry_budget_ns orelse default_probe_retry_budget_ns;
    const budget_deadline_ns = monotonicNowNs() +| budget_ns;
    // Decided once, from the two fixed deadlines: whichever is earlier is
    // "binding", and that alone decides what running out of time means below
    // — the caller's own deadline maps to their timeout, never to
    // EmbeddingProbeUnavailable, regardless of which specific check (a stale
    // "now", or too little time left for another attempt) trips first.
    const caller_binds = if (entry.deadline_ns) |caller_deadline| caller_deadline <= budget_deadline_ns else false;
    // A budget of 0 must never cut the first attempt short: fall back to
    // the same deadline the first attempt would get with retrying disabled
    // altogether (the caller's deadline, or the provider's default request
    // timeout) instead of folding `now + 0` in below.
    const deadline_ns = if (budget_ns == 0)
        embeddingOperationDeadline(entry)
    else if (entry.deadline_ns) |caller_deadline|
        @min(caller_deadline, budget_deadline_ns)
    else
        budget_deadline_ns;
    const out_of_time_err: anyerror = if (caller_binds) error.Timeout else error.EmbeddingProbeUnavailable;

    // Every attempt reuses this overlay so `embeddingOperationDeadline` sizes
    // each provider timeout from the same fixed `deadline_ns`, shrinking as
    // the probe spends it, rather than each attempt getting a fresh default
    // timeout from `entry.deadline_ns == null`.
    var probing = entry.requestOverlay(alloc);
    probing.deadline_ns = deadline_ns;
    defer probing.auth_header_cache.deinit(alloc);

    var attempt: u32 = 1;
    while (true) {
        if (@call(.auto, invoke, .{ alloc, &probing } ++ args)) |result| return result else |err| {
            const transient = switch (err) {
                error.InvalidEmbeddingDimensions,
                error.EmptyEmbeddingResponse,
                error.InvalidEmbeddingResponse,
                error.EmbedRequestFailed,
                => return error.InvalidCreateTableRequest,
                error.UnsupportedEmbeddingProvider => return error.UnsupportedCreateTableRequest,
                error.EmbedRateLimited, error.EmbedTransientFailure => true,
                else => isOperationalEmbeddingProbeError(err),
            };
            if (!transient) return err;
            if (validation == .defer_probe) return null;
            // Cancellation is always the caller's own signal; it never maps
            // to the probe's own retryable unavailability.
            if (entry.cancellation) |token| if (token.isCancelled()) return error.Cancelled;
            // A budget of 0 disables retrying, period: surface this (only)
            // attempt's transient failure now, with no backoff. But
            // disabling retries must never mask the caller's own deadline:
            // in this branch `deadline_ns` above is exactly
            // `entry.deadline_ns` whenever the caller set one (see
            // `embeddingOperationDeadline`), so it is always the binding
            // deadline here. Recheck it the same way the retry loop below
            // does via `out_of_time_err` before surfacing
            // `EmbeddingProbeUnavailable`, so a caller timeout spent during
            // this one attempt is reported as their own `error.Timeout`,
            // never as retryable probe unavailability.
            if (budget_ns == 0) {
                if (entry.deadline_ns) |caller_deadline| {
                    if (err == error.Timeout or monotonicNowNs() >= caller_deadline) return error.Timeout;
                }
                return error.EmbeddingProbeUnavailable;
            }
            const now_ns = monotonicNowNs();
            if (now_ns >= deadline_ns) return out_of_time_err;
            const remaining_ns = deadline_ns - now_ns;
            if (remaining_ns < min_probe_attempt_remaining_ns) return out_of_time_err;
            // Never sleep past the point where the next attempt would no
            // longer have a meaningful amount of the deadline left.
            const delay_ns = @min(repair_failure.repairTransientBackoffNs(attempt), remaining_ns -| min_probe_attempt_remaining_ns);
            // Wait out the backoff the same cancellable, deadline-aware way
            // the query retry paths do: an unconditional sleep here would
            // hold a cancelled or expiring probe (and its worker) for up to
            // one backoff step -- four seconds at the cap -- instead of
            // noticing within a 25ms poll. The wait rechecks cancellation
            // and the shared deadline immediately before it returns, so the
            // next loop iteration dispatches (or gives up) on fresh state.
            const wait_context: RequestContext = .{
                .io = embeddingIo(entry),
                .deadline_ns = deadline_ns,
                .cancellation = entry.cancellation,
                .progress = entry.progress,
            };
            repair_failure.admissionRetryWaitNs(wait_context, delay_ns) catch |wait_err| switch (wait_err) {
                error.Cancelled => return error.Cancelled,
                error.Timeout => return out_of_time_err,
                else => |e| return e,
            };
            attempt += 1;
        }
    }
}

fn isOperationalEmbeddingProbeError(err: anyerror) bool {
    return switch (err) {
        error.ConnectionRefused,
        error.ConnectionResetByPeer,
        error.ConnectionTimedOut,
        error.TlsTransportReadFailed,
        error.Timeout,
        error.NetworkUnreachable,
        error.HostLacksNetworkAddresses,
        error.TemporaryNameServerFailure,
        error.NameServerFailure,
        error.UnexpectedReadFailure,
        error.SendFailed,
        error.RecvFailed,
        // Capability discovery intentionally normalizes transport and retryable
        // HTTP failures so callers do not depend on backend-specific socket
        // errors. Dimension probing must preserve that operational class when
        // `validation: defer_probe` is selected.
        error.RemoteCapabilityDiscoveryTransient,
        error.RemoteCapabilitySelectorAbsent,
        // Executor admission is transport capacity, not a malformed index
        // definition. Surface it through the retryable probe-unavailable
        // contract so clients do not turn transient saturation into a
        // permanent configuration failure.
        error.ConcurrencyUnavailable,
        error.QueueFull,
        // normalizeLocalEmbeddingError's distinct identity for a local
        // provider's admission refusal. The dimension probe must keep
        // retrying it exactly like the EmbedTransientFailure it used to
        // report, without probeEmbeddingDimensionsRetryingTransient needing
        // to know about the finer-grained distinction.
        error.EmbedAdmissionRefused,
        => true,
        else => false,
    };
}

test "managed embedder treats normalized capability discovery failure as operational" {
    try std.testing.expect(isOperationalEmbeddingProbeError(error.RemoteCapabilityDiscoveryTransient));
    try std.testing.expect(!isOperationalEmbeddingProbeError(error.RemoteCapabilityDiscoveryRejected));
    try std.testing.expect(isOperationalEmbeddingProbeError(error.EmbedAdmissionRefused));
}

fn inferEmbeddingDimensionsFromEntry(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    declared_dims: u32,
) !u32 {
    const vector = try embedWithEntry(alloc, entry, dimension_probe_text, declared_dims);
    defer alloc.free(vector);
    return std.math.cast(u32, vector.len) orelse error.InvalidCreateTableRequest;
}

// Existing catalogs can contain the v0.3 single-artifact recipe.
const EmbeddingRecipe = blk: {
    const current = @typeInfo(indexes_openapi.EmbeddingsIndexConfig).@"struct";
    const stored = @typeInfo(struct {
        embedding_name: ?[]const u8 = null,
        source_artifact_name: ?[]const u8 = null,
    }).@"struct";
    break :blk @Struct(.auto, null, current.field_names ++ stored.field_names, current.field_types ++ stored.field_types, current.field_attrs ++ stored.field_attrs);
};

fn parseEmbeddingsIndexConfigFromValue(
    alloc: std.mem.Allocator,
    value: std.json.Value,
) !std.json.Parsed(EmbeddingRecipe) {
    return try record_reader.parseFromValue(EmbeddingRecipe, alloc, value, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = true,
    });
}

fn parseEmbedderProvider(embedder: embeddings_types.Config) !ProviderKind {
    return switch (embedder.provider) {
        .cloudflare => .cloudflare,
        .openai => .openai,
        .openrouter => .openrouter,
        .ollama => .ollama,
        .bedrock => .bedrock,
        .cohere => .cohere,
        .gemini => .gemini,
        .vertex => .vertex,
        .antfly => .antfly,
    };
}

fn parseEmbedderConfigFromValue(
    alloc: std.mem.Allocator,
    value: std.json.Value,
) !embeddings_types.Config {
    return embeddings_types.parseStoredConfigFromValue(alloc, value, .{ .allocate = .alloc_always, .ignore_unknown_fields = true });
}

fn resolveEmbedderRequestsPerMinute(value: std.json.Value, provider: ProviderKind) !u32 {
    if (configObjectU32(value, "requests_per_minute")) |rpm| return rpm;
    if (configObjectU32(value, "rpm")) |rpm| return rpm;
    return envOptionalU32(providerRequestsPerMinuteEnv(provider)) orelse envOptionalU32("ANTFLY_EMBED_REQUESTS_PER_MINUTE") orelse 0;
}

fn resolveEmbedderBurst(value: std.json.Value, provider: ProviderKind) !u32 {
    if (configObjectU32(value, "burst")) |burst| return @max(@as(u32, 1), burst);
    return @max(@as(u32, 1), envOptionalU32(providerBurstEnv(provider)) orelse envOptionalU32("ANTFLY_EMBED_BURST") orelse default_pacing_burst);
}

fn configObjectU32(value: std.json.Value, field_name: []const u8) ?u32 {
    const object = switch (value) {
        .object => |object| object,
        else => return null,
    };
    const field = object.get(field_name) orelse return null;
    return switch (field) {
        .integer => |v| std.math.cast(u32, v),
        .float => |v| if (v >= 0 and @round(v) == v) std.math.cast(u32, @as(i64, @intFromFloat(v))) else null,
        .string => |text| std.fmt.parseUnsigned(u32, text, 10) catch null,
        else => null,
    };
}

fn envOptionalU32(name: [:0]const u8) ?u32 {
    const raw_z = getenv(name) orelse return null;
    const raw = std.mem.span(raw_z);
    if (raw.len == 0) return null;
    return std.fmt.parseUnsigned(u32, raw, 10) catch null;
}

fn providerRequestsPerMinuteEnv(provider: ProviderKind) [:0]const u8 {
    return switch (provider) {
        .cloudflare => "ANTFLY_CLOUDFLARE_EMBED_REQUESTS_PER_MINUTE",
        .openai => "ANTFLY_OPENAI_EMBED_REQUESTS_PER_MINUTE",
        .openrouter => "ANTFLY_OPENROUTER_EMBED_REQUESTS_PER_MINUTE",
        .ollama => "ANTFLY_OLLAMA_EMBED_REQUESTS_PER_MINUTE",
        .bedrock => "ANTFLY_BEDROCK_EMBED_REQUESTS_PER_MINUTE",
        .cohere => "ANTFLY_COHERE_EMBED_REQUESTS_PER_MINUTE",
        .gemini => "ANTFLY_GEMINI_EMBED_REQUESTS_PER_MINUTE",
        .vertex => "ANTFLY_VERTEX_EMBED_REQUESTS_PER_MINUTE",
        .antfly => "ANTFLY_INFERENCE_EMBED_REQUESTS_PER_MINUTE",
    };
}

fn providerBurstEnv(provider: ProviderKind) [:0]const u8 {
    return switch (provider) {
        .cloudflare => "ANTFLY_CLOUDFLARE_EMBED_BURST",
        .openai => "ANTFLY_OPENAI_EMBED_BURST",
        .openrouter => "ANTFLY_OPENROUTER_EMBED_BURST",
        .ollama => "ANTFLY_OLLAMA_EMBED_BURST",
        .bedrock => "ANTFLY_BEDROCK_EMBED_BURST",
        .cohere => "ANTFLY_COHERE_EMBED_BURST",
        .gemini => "ANTFLY_GEMINI_EMBED_BURST",
        .vertex => "ANTFLY_VERTEX_EMBED_BURST",
        .antfly => "ANTFLY_INFERENCE_EMBED_BURST",
    };
}

const QueryTemplateRenderContext = struct {
    alloc: std.mem.Allocator,
};

fn renderQueryTemplate(
    alloc: std.mem.Allocator,
    embedding_template: []const u8,
    text: []const u8,
) ![]const u8 {
    const query_json = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(text, .{})});
    defer alloc.free(query_json);

    var render_ctx = QueryTemplateRenderContext{
        .alloc = alloc,
    };

    var helper_arena_state = std.heap.ArenaAllocator.init(alloc);
    defer helper_arena_state.deinit();
    const helper_arena = helper_arena_state.allocator();

    var extra_helpers: hbs.HelperMap = .{};
    try extra_helpers.put(helper_arena, "remoteMedia", hbs.Helper.withData(&remoteMediaQueryHelper, @ptrCast(&render_ctx)));
    try extra_helpers.put(helper_arena, "remotePDF", hbs.Helper.withData(&remotePdfQueryHelper, @ptrCast(&render_ctx)));
    try extra_helpers.put(helper_arena, "remoteText", hbs.Helper.withData(&remoteTextQueryHelper, @ptrCast(&render_ctx)));

    return try template_mod.renderDocumentWithHelpers(alloc, embedding_template, query_json, &extra_helpers);
}

fn renderQueryTemplateWithEntry(
    alloc: std.mem.Allocator,
    embedding_template: []const u8,
    text: []const u8,
    entry: *const ManagedEmbeddingEntry,
) ![]const u8 {
    try ensureEntryDeadline(entry);
    if (comptime builtin.is_test) {
        return try renderQueryTemplate(alloc, embedding_template, text);
    }

    const config = queryTemplateRenderConfig(entry);
    const query_json = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(text, .{})});
    defer alloc.free(query_json);
    return try template_remote.renderJsonToTextWithConfig(alloc, embedding_template, query_json, config);
}

fn queryTemplateRenderConfig(entry: *const ManagedEmbeddingEntry) template_remote.RenderConfig {
    var config: template_remote.RenderConfig = .{};
    // A dense or sparse query template can download several inputs before
    // the first model attempt. Each fetch borrows the same live grant, but
    // does not consume a model quota reservation.
    if (comptime @hasField(template_remote.RenderConfig, "fetch_guard")) {
        if (entry.guarded_attempt) |attempt| config.fetch_guard = .{
            .ptr = attempt.guard.ptr,
            .check = attempt.guard.check,
        };
    }
    if (comptime @hasField(template_remote.RenderConfig, "remote_content")) {
        config.remote_content = entry.remote_content;
    }
    if (comptime @hasField(template_remote.RenderConfig, "secret_store")) {
        config.secret_store = entry.secret_store;
    }
    if (comptime @hasField(template_remote.RenderConfig, "io")) {
        // Preserve the distinction between caller-owned request I/O and no
        // request context. The renderer creates and owns its fallback I/O;
        // substituting the process-global single-threaded executor here can
        // make remote helpers fail under the server's concurrent workload.
        config.io = entry.io;
    }
    if (comptime @hasField(template_remote.RenderConfig, "deadline_ns")) {
        config.deadline_ns = entry.deadline_ns;
    }
    if (comptime @hasField(template_remote.RenderConfig, "cancellation")) {
        if (entry.cancellation) |token| {
            config.cancellation = scraping.CancellationToken.fromCallback(
                token.ptr,
                token.is_cancelled_fn,
            );
        }
    }
    if (comptime @hasField(template_remote.RenderConfig, "max_media_parts")) {
        if (isAntflyProvider(entry.provider)) config.max_media_parts = 1;
    }
    return config;
}

fn validateRenderedTemplate(alloc: std.mem.Allocator, rendered: []const u8) !void {
    const directives = try template_mod.parseErrorDirectives(alloc, rendered);
    defer template_mod.freeErrorDirectives(alloc, directives);
    if (directives.len == 0) return;
    if (directives[0].isPermanent()) return QueryTemplateError.PermanentPromptFailure;
    return QueryTemplateError.TransientPromptFailure;
}

fn remoteMediaQueryHelper(ctx: hbs.HelperContext) anyerror!hbs.Value {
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
    if (scraping.data_uri.hasScheme(url_str)) {
        const result = try std.fmt.allocPrint(ctx.arena, "<<<dotprompt:media:url {s}>>>", .{url_str});
        return .{ .safe_string = result };
    }

    const render_ctx = queryTemplateRenderContext(ctx) orelse {
        const result = try template_mod.formatErrorDirective(ctx.arena, 0, "remoteMedia missing HTTP context");
        return .{ .safe_string = result };
    };

    const fetched = scraping.downloadContentOutcomeAlloc(render_ctx.alloc, url_str, null, null) catch |err| {
        const result = try template_mod.formatErrorDirective(ctx.arena, 0, @errorName(err));
        return .{ .safe_string = result };
    };
    if (fetched == .http_error) {
        const result = try template_mod.formatErrorDirective(ctx.arena, fetched.http_error.status, fetched.http_error.message);
        return .{ .safe_string = result };
    }
    var response = fetched.ok;
    defer {
        response.deinit(render_ctx.alloc);
    }

    const is_pdf = std.mem.eql(u8, response.content_type, "application/pdf");
    if (is_pdf and std.mem.eql(u8, mode, "extract")) {
        const result = try template_mod.formatErrorDirective(ctx.arena, 0, "remoteMedia extract for PDF is unsupported");
        return .{ .safe_string = result };
    }
    if (is_pdf and std.mem.eql(u8, mode, "render")) {
        const result = try template_mod.formatErrorDirective(ctx.arena, 0, "remoteMedia render for PDF is unsupported");
        return .{ .safe_string = result };
    }

    const encoded_len = std.base64.standard.Encoder.calcSize(response.data.len);
    const encoded = try ctx.arena.alloc(u8, encoded_len);
    _ = std.base64.standard.Encoder.encode(encoded, response.data);

    const result = try std.fmt.allocPrint(ctx.arena, "<<<dotprompt:media:url data:{s};base64,{s}>>>", .{
        response.content_type,
        encoded,
    });
    return .{ .safe_string = result };
}

fn remoteTextQueryHelper(ctx: hbs.HelperContext) anyerror!hbs.Value {
    const url = ctx.hash.get("url") orelse return .{ .string = "" };
    const url_str = switch (url) {
        .string => |s| s,
        else => return .{ .string = "" },
    };
    if (url_str.len == 0) return .{ .string = "" };

    const render_ctx = queryTemplateRenderContext(ctx) orelse {
        const result = try template_mod.formatErrorDirective(ctx.arena, 0, "remoteText missing HTTP context");
        return .{ .safe_string = result };
    };

    const fetched = scraping.downloadContentOutcomeAlloc(render_ctx.alloc, url_str, null, null) catch |err| {
        const result = try template_mod.formatErrorDirective(ctx.arena, 0, @errorName(err));
        return .{ .safe_string = result };
    };
    if (fetched == .http_error) {
        const result = try template_mod.formatErrorDirective(ctx.arena, fetched.http_error.status, fetched.http_error.message);
        return .{ .safe_string = result };
    }
    var response = fetched.ok;
    defer {
        response.deinit(render_ctx.alloc);
    }

    if (!std.mem.startsWith(u8, response.content_type, "text/")) {
        const result = try template_mod.formatErrorDirective(ctx.arena, 0, "remoteText requires a text/* response");
        return .{ .safe_string = result };
    }

    const text_copy = try ctx.arena.dupe(u8, response.data);
    return .{ .string = text_copy };
}

/// Deprecated compatibility helper. Prefer document_extraction for durable PDF
/// ingestion or remoteMedia for template-time multimodal inference input.
fn remotePdfQueryHelper(ctx: hbs.HelperContext) anyerror!hbs.Value {
    const url = ctx.hash.get("url") orelse return .{ .safe_string = "" };
    const url_str = switch (url) {
        .string => |s| s,
        else => return .{ .safe_string = "" },
    };
    if (url_str.len == 0) return .{ .safe_string = "" };

    const render_ctx = queryTemplateRenderContext(ctx) orelse {
        const result = try template_mod.formatErrorDirective(ctx.arena, 0, "remotePDF missing HTTP context");
        return .{ .safe_string = result };
    };

    const fetched = scraping.downloadContentOutcomeAlloc(render_ctx.alloc, url_str, null, null) catch |err| {
        const result = try template_mod.formatErrorDirective(ctx.arena, 0, @errorName(err));
        return .{ .safe_string = result };
    };
    if (fetched == .http_error) {
        const result = try template_mod.formatErrorDirective(ctx.arena, fetched.http_error.status, fetched.http_error.message);
        return .{ .safe_string = result };
    }
    var response = fetched.ok;
    defer {
        response.deinit(render_ctx.alloc);
    }

    if (std.mem.startsWith(u8, response.content_type, "text/")) {
        const text_copy = try ctx.arena.dupe(u8, response.data);
        return .{ .string = text_copy };
    }

    const result = try template_mod.formatErrorDirective(ctx.arena, 0, "remotePDF extraction is unsupported");
    return .{ .safe_string = result };
}

fn queryTemplateRenderContext(ctx: hbs.HelperContext) ?*QueryTemplateRenderContext {
    const userdata = ctx.userdata orelse return null;
    return @ptrCast(@alignCast(userdata));
}

fn flattenContentPartsToText(
    alloc: std.mem.Allocator,
    parts: []const template_mod.ContentPart,
) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);

    var saw_text = false;
    for (parts) |part| {
        if (part != .text) continue;
        if (saw_text) try out.append(alloc, ' ');
        try out.appendSlice(alloc, part.text);
        saw_text = true;
    }
    if (!saw_text) {
        for (parts) |part| {
            if (part == .media_url) {
                try out.appendSlice(alloc, part.media_url);
                break;
            }
        }
    }
    return try out.toOwnedSlice(alloc);
}

fn validateDenseVector(vector: []const f32, dims: u32) !void {
    if (vector.len == 0) return error.InvalidEmbeddingResponse;
    if (dims > 0 and vector.len != dims) return error.InvalidEmbeddingDimensions;
    for (vector) |value| {
        if (!std.math.isFinite(value)) return error.InvalidEmbeddingResponse;
    }
}

fn validateDenseBatch(vectors: []const []const f32, expected_count: usize, dims: u32) !void {
    if (vectors.len == 0) return error.EmptyEmbeddingResponse;
    if (vectors.len != expected_count) return error.InvalidEmbeddingResponse;
    for (vectors) |vector| try validateDenseVector(vector, dims);
}

fn validateSparseBatch(embeddings: []const db_embedder.SparseEmbedding, expected_count: usize) !void {
    if (embeddings.len == 0) return error.EmptyEmbeddingResponse;
    if (embeddings.len != expected_count) return error.InvalidEmbeddingResponse;
    for (embeddings) |embedding| {
        if (embedding.indices.len != embedding.values.len) return error.InvalidEmbeddingResponse;
        for (embedding.indices, embedding.values, 0..) |index, value, i| {
            if (i > 0 and embedding.indices[i - 1] >= index) return error.InvalidEmbeddingResponse;
            if (!std.math.isFinite(value)) return error.InvalidEmbeddingResponse;
        }
    }
}

fn normalizeLocalEmbeddingError(err: anyerror) anyerror {
    return switch (err) {
        // The request never ran: the local provider refused admission, not a
        // real provider failure. Keep this distinct from
        // error.EmbedTransientFailure (5xx, timeouts, connection errors) so
        // the enrichment retry-budget exemption
        // (repair_failure.isAdmissionRefusal) can spare the document's
        // attempt budget for admission contention without also exempting a
        // genuinely failing provider.
        error.ResourceTemporarilyUnavailable,
        => error.EmbedAdmissionRefused,
        else => err,
    };
}

fn remoteEmbeddingWorkload(entry: *const ManagedEmbeddingEntry) antfly_provider_mod.EmbeddingWorkload {
    return if (entry.remote_query_workload) .query else .document;
}

fn remoteEmbeddingHeaders(
    entry: *const ManagedEmbeddingEntry,
    authorization_header: ?[]const u8,
    storage: *[4][2][]const u8,
) []const [2][]const u8 {
    var count: usize = 0;
    if (authorization_header) |value| {
        storage[count] = .{ "Authorization", value };
        count += 1;
    }
    if (entry.source_table.len > 0) {
        storage[count] = .{ "X-Antfly-Source-Table", entry.source_table };
        count += 1;
    }
    storage[count] = .{ "X-Antfly-Inference-Workload-Type", remoteEmbeddingWorkload(entry).headerValue() };
    count += 1;
    if (entry.request_id.len > 0) {
        storage[count] = .{ remote_capabilities.parent_request_id_header, entry.request_id };
        count += 1;
    }
    return storage[0..count];
}

fn embeddingPlacementHeaders(placement: *remote_capabilities.DiscoveryHeaders, base: []const [2][]const u8, items: usize, media: bool) ![]const [2][]const u8 {
    return placement.withShape(base, .{ .items = @max(items, 1), .media = media, .modalities = .{ .text = !media }, .output_tokens = 0 });
}

fn hasEmbeddingMedia(parts: []const template_mod.ContentPart) bool {
    for (parts) |part| {
        if (part != .text) return true;
    }
    return false;
}

fn embeddingPartsDiscoveryShape(parts: []const template_mod.ContentPart, items: usize) remote_capabilities.DiscoveryShape {
    var modalities: inference_work.Modalities = .{};
    for (parts) |part| switch (part) {
        .text => modalities.text = true,
        .media_url => modalities.image = true,
        .binary => |media| if (inference_work.modalityForMimeType(media.mime_type)) |required| {
            mergeModalities(&modalities, required);
        },
    };
    const media = hasEmbeddingMedia(parts);
    return .{
        .items = @max(items, 1),
        .media = media,
        .modalities = modalities,
        .output_tokens = 0,
    };
}

fn textEmbeddingInvocationShape(texts: []const []const u8) !inference_work.InvocationShape {
    var shape = inference_work.InvocationShape{
        .item_count = texts.len,
        .modalities = .{ .text = true },
    };
    for (texts) |text| {
        shape.text_bytes = std.math.add(usize, shape.text_bytes, text.len) catch
            return error.InferenceTextBytesExceeded;
        shape.max_text_bytes_per_item = @max(shape.max_text_bytes_per_item, text.len);
    }
    return shape;
}

fn densePartsInvocationShape(
    alloc: std.mem.Allocator,
    parts: []const template_mod.ContentPart,
    attachment_transport: inference_work.AttachmentTransport,
) !inference_work.InvocationShape {
    var shape = inference_work.InvocationShape{ .item_count = 1 };
    var media_parts: usize = 0;
    for (parts) |part| switch (part) {
        .text => |text| {
            mergeModalities(&shape.modalities, .{ .text = true });
            shape.text_bytes = std.math.add(usize, shape.text_bytes, text.len) catch
                return error.InferenceTextBytesExceeded;
            shape.max_text_bytes_per_item = shape.text_bytes;
        },
        .media_url => |url| {
            mergeModalities(&shape.modalities, .{ .image = true });
            media_parts = std.math.add(usize, media_parts, 1) catch
                return error.InferenceMediaPartLimitExceeded;
            if (try inference_work.parseInlineDataUri(url)) |parsed| {
                const essence = inference_work.mimeTypeEssence(parsed.mime_type) catch
                    return error.UnsupportedInferenceMimeType;
                if (!std.ascii.startsWithIgnoreCase(essence, "image/"))
                    return error.UnsupportedInferenceMimeType;
                shape.encoded_media_bytes = std.math.add(usize, shape.encoded_media_bytes, url.len) catch
                    return error.InferenceEncodedBytesExceeded;
                const pixels = try denseMediaUrlPixelsAlloc(alloc, url);
                shape.decoded_pixels = std.math.add(u64, shape.decoded_pixels, pixels) catch
                    return error.InferenceDecodedPixelsExceeded;
            }
        },
        .binary => |media| {
            if (media.data.len == 0) return error.InvalidInferenceMedia;
            mergeModalities(&shape.modalities, try modalityForContentType(media.mime_type));
            media_parts = std.math.add(usize, media_parts, 1) catch
                return error.InferenceMediaPartLimitExceeded;
            const wire_bytes = try attachment_transport.wireSize(
                media.data.len,
                media.mime_type.len,
            );
            shape.encoded_media_bytes = std.math.add(usize, shape.encoded_media_bytes, wire_bytes) catch
                return error.InferenceEncodedBytesExceeded;
            if ((try modalityForContentType(media.mime_type)).image) {
                const pixels = try inference_work.encodedImagePixels(media.mime_type, media.data);
                shape.decoded_pixels = std.math.add(u64, shape.decoded_pixels, pixels) catch
                    return error.InferenceDecodedPixelsExceeded;
            }
        },
    };
    shape.max_media_parts_per_item = media_parts;
    return shape;
}

fn validateDensePartsMimeTypes(
    capabilities: inference_work.InferenceCapabilities,
    parts: []const template_mod.ContentPart,
) !void {
    for (parts) |part| switch (part) {
        .text => try capabilities.validateMimeType("text/plain"),
        .media_url => |url| {
            // Network URLs intentionally leave MIME resolution to the remote
            // provider. Inline data URIs have a declared MIME and therefore
            // must satisfy the same descriptor contract as borrowed bytes.
            if (try inference_work.parseInlineDataUri(url)) |parsed|
                try capabilities.validateMimeType(parsed.mime_type);
        },
        .binary => |media| try capabilities.validateMimeType(media.mime_type),
    };
}

pub fn testSingleMultimodalEmbeddingAdmission() !void {
    const image_url = "data:image/png;base64,iVBORw0KGgoAAAAASUhEUgAAAAIAAAAD";
    const parts = [_]template_mod.ContentPart{
        .{ .text = "ocr" },
        .{ .media_url = image_url },
    };
    const shape = try densePartsInvocationShape(std.testing.allocator, &parts, .base64_payload);
    try std.testing.expectEqual(@as(usize, 1), shape.item_count);
    try std.testing.expect(shape.modalities.text);
    try std.testing.expect(shape.modalities.image);
    try std.testing.expectEqual(@as(usize, 3), shape.text_bytes);
    try std.testing.expectEqual(image_url.len, shape.encoded_media_bytes);
    try std.testing.expectEqual(@as(u64, 6), shape.decoded_pixels);
    try std.testing.expectEqual(@as(usize, 1), shape.max_media_parts_per_item);

    var png = @as([24]u8, @splat(0));
    @memcpy(png[0..8], "\x89PNG\r\n\x1a\n");
    @memcpy(png[12..16], "IHDR");
    std.mem.writeInt(u32, png[16..20], 2, .big);
    std.mem.writeInt(u32, png[20..24], 3, .big);
    const binary_parts = [_]template_mod.ContentPart{.{
        .binary = .{ .mime_type = "image/png", .data = &png },
    }};
    const framed_shape = try densePartsInvocationShape(std.testing.allocator, &binary_parts, .framed_binary);
    const base64_shape = try densePartsInvocationShape(std.testing.allocator, &binary_parts, .base64_payload);
    try std.testing.expectEqual(@as(usize, 24), framed_shape.encoded_media_bytes);
    try std.testing.expectEqual(@as(usize, 32), base64_shape.encoded_media_bytes);

    const invalid = [_]template_mod.ContentPart{
        .{ .media_url = "data:audio/wav;base64,YWFh" },
    };
    try std.testing.expectError(
        error.UnsupportedInferenceMimeType,
        densePartsInvocationShape(std.testing.allocator, &invalid, .base64_payload),
    );
}

fn bindRemoteEmbeddingLease(
    entry: *const ManagedEmbeddingEntry,
    http: *httpx.Client,
    provider: *antfly_provider_mod.Provider,
    headers: []const [2][]const u8,
    placement_headers: []const [2][]const u8,
    shape: inference_work.InvocationShape,
) !remote_capabilities.CapabilityLease {
    const lease = try acquireRemoteEmbeddingLease(entry, http, provider, headers, placement_headers, null);
    if (lease.capabilities) |capabilities| try capabilities.validateInvocation(.embed, shape);
    return lease;
}

// Capability preparation has a bounded activation budget of its own. Only a
// real caller deadline can shorten it; the 30-second inference clock starts
// after the lease is ready. Every planner/executor/query lookup shares this path.
fn discoverRemoteEmbeddingLease(entry: *const ManagedEmbeddingEntry, http: *httpx.Client, headers: []const [2][]const u8) !remote_capabilities.CapabilityLease {
    const cache = entry.capabilityCache() orelse return error.InferenceCapabilitiesUnavailable;
    var admission = if (entry.guarded_attempt) |*attempt| remote_capabilities.DiscoveryAdmission.fromGuard(&attempt.guard) else null;
    var lease = try cache.getOrDiscoverLeaseWithContext(http, entry.base_url, entry.model, .embed, headers, .{
        .admission = if (admission) |*guard| guard else null,
        .deadline_ns = entry.deadline_ns,
        .retry_not_before_ns = entry.retry_not_before_ns,
        .cancellation = entry.cancellation orelse .none,
        .refresh_in_background = entry.remote_query_workload and entry.shared_http_client == null and
            (if (entry.provider_runtime) |runtime| cache == &runtime.remote_capability_cache else false),
    });
    // Older catalogs expose an observed identity without promising that their
    // executor can pin it. Keep those routes usable, but never stamp their
    // unqualified outputs as results of that immutable generation.
    if (lease.capabilities) |*caps| if (!caps.model_revision_pinning) {
        caps.observed_model_revision = caps.model_revision;
        caps.model_revision = null;
    };
    return lease;
}

fn resolvePlannedRemoteEmbeddingLease(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    http: *httpx.Client,
    headers: []const [2][]const u8,
    placement_headers: []const [2][]const u8,
    planned: remote_capabilities.CapabilityLease,
    media_items: ?usize,
) !remote_capabilities.CapabilityLease {
    const scope = planned.scope_digest orelse return planned;
    const shaped_scope = try remote_capabilities.scopeDigest(alloc, entry.base_url, entry.model, .embed, placement_headers);
    if (std.mem.eql(u8, &scope, &shaped_scope)) return planned;
    const base_scope = try remote_capabilities.scopeDigest(alloc, entry.base_url, entry.model, .embed, headers);
    if (!std.mem.eql(u8, &scope, &base_scope)) return error.InferenceCapabilitiesStale;
    if (planned.routing_token == null) return planned;
    if (planned.media_placement_items) |limit| {
        if (media_items) |count| if (count <= limit) return planned;
    }

    const revision = planned.descriptor_revision orelse return error.InferenceCapabilitiesStale;
    var execution = try discoverRemoteEmbeddingLease(entry, http, placement_headers);
    const discovered_revision = execution.descriptor_revision orelse return error.InferenceCapabilitiesStale;
    if (execution.routing_token == null or !std.mem.eql(u8, revision.slice(), discovered_revision.slice()) or
        !sameTextWindowContract(planned, execution))
    {
        // The caller records the generation it planned before dispatch.
        return error.InferenceCapabilitiesStale;
    }
    if (entry.declared_inputs) |inputs| if (execution.capabilities) |*caps| applyDeclaredInputs(caps, inputs);
    execution.scope_digest = shaped_scope;
    execution.planning_only = planned.planning_only;
    return execution;
}

fn acquireRemoteEmbeddingLease(
    entry: *const ManagedEmbeddingEntry,
    http: *httpx.Client,
    provider: *antfly_provider_mod.Provider,
    headers: []const [2][]const u8,
    placement_headers: []const [2][]const u8,
    media_items: ?usize,
) !remote_capabilities.CapabilityLease {
    if (entry.planned_embedding_lease) |planned| {
        var execution = try resolvePlannedRemoteEmbeddingLease(provider.allocator, entry, http, headers, placement_headers, planned, media_items);
        provider.model_revision = if (execution.capabilities) |caps| caps.model_revision else null;
        if (execution.planning_only) execution.capabilities = null;
        provider.setFramedAttachments(if (execution.capabilities) |caps| caps.framed_attachments else false);
        if (execution.routing_token) |token| try provider.setCapabilityToken(token.slice());
        if (execution.descriptor_revision) |revision| try provider.setCapabilityRevision(revision.slice());
        return execution;
    }
    const lease = try discoverRemoteEmbeddingLease(entry, http, placement_headers);
    provider.model_revision = if (lease.capabilities) |caps| caps.model_revision else null;
    // Providers are reused across invocations, but transport support belongs
    // to this concrete lease. Reset first so a legacy or downgraded route can
    // never inherit framed mode from an earlier endpoint.
    provider.setFramedAttachments(false);
    if (lease.capabilities) |capabilities| {
        provider.setFramedAttachments(capabilities.framed_attachments);
    }
    if (lease.routing_token) |token| try provider.setCapabilityToken(token.slice());
    if (lease.descriptor_revision) |revision| try provider.setCapabilityRevision(revision.slice());
    return lease;
}

fn bindRemoteEmbeddingPartsLease(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    http: *httpx.Client,
    provider: *antfly_provider_mod.Provider,
    headers: []const [2][]const u8,
    placement_headers: []const [2][]const u8,
    parts: []const template_mod.ContentPart,
    independently_addressable: bool,
) !remote_capabilities.CapabilityLease {
    const lease = try acquireRemoteEmbeddingLease(
        entry,
        http,
        provider,
        headers,
        placement_headers,
        if (hasEmbeddingMedia(parts)) (if (independently_addressable) parts.len else 1) else null,
    );
    if (lease.capabilities) |capabilities| {
        const transport: inference_work.AttachmentTransport = if (capabilities.framed_attachments)
            .segmented_framed_binary
        else
            .base64_payload;
        if (independently_addressable) {
            try validateDensePartItemInvocation(alloc, capabilities, transport, parts);
        } else {
            try capabilities.validateInvocation(
                .embed,
                try densePartsInvocationShape(alloc, parts, transport),
            );
            try validateDensePartsMimeTypes(capabilities, parts);
        }
    }
    return lease;
}

fn invalidateRemoteEmbeddingLease(
    entry: *const ManagedEmbeddingEntry,
    headers: []const [2][]const u8,
    lease: remote_capabilities.CapabilityLease,
) !void {
    const cache = entry.capabilityCache() orelse return;
    const rejected: remote_capabilities.LeaseIdentity = .{
        .routing_token = lease.routing_token,
        .descriptor_revision = lease.descriptor_revision,
    };
    try cache.invalidateLease(entry.base_url, entry.model, .embed, headers, rejected);
    if (headers.len > 0 and std.ascii.eqlIgnoreCase(headers[headers.len - 1][0], remote_capabilities.discovery_shape_header)) {
        const base = headers[0 .. headers.len - 1];
        try cache.invalidateLease(entry.base_url, entry.model, .embed, base, rejected);
        if (lease.media_placement_items) |count| {
            var placement: remote_capabilities.DiscoveryHeaders = .{};
            const planned_headers = try placement.withShape(base, .{ .items = count, .modalities = .{ .image = true }, .output_tokens = 0 });
            try cache.invalidateLease(entry.base_url, entry.model, .embed, planned_headers, rejected);
        }
    }
}

fn embedWithEntryParts(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    parts: []const template_mod.ContentPart,
    dims: u32,
) ![]f32 {
    return embedWithEntryPartsForTask(alloc, entry, parts, dims, .retrieval_document);
}

fn embedWithEntryPartsForTask(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    parts: []const template_mod.ContentPart,
    dims: u32,
    task_type: EmbeddingTaskType,
) ![]f32 {
    return withQueryEmbeddingRetry([]f32, alloc, entry, embedWithEntryPartsForTaskOnce, .{ parts, dims, task_type }, task_type, embeddingPartsDiscoveryShape(parts, 1));
}

fn embedWithEntryPartsForTaskOnce(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    parts: []const template_mod.ContentPart,
    dims: u32,
    task_type: EmbeddingTaskType,
) ![]f32 {
    try embeddingRequestContext(entry, task_type).request.updateDetail(
        if (entry.provider == .antfly) .loading_model else .executing,
        0,
        1,
        entry.model,
        @tagName(entry.provider),
    );
    if (entry.rate_limit.tokens_per_minute != 0 and partsContainMedia(parts))
        return error.UnsupportedMediaTokenBudget;
    if (entry.provider == .bedrock and (entry.declaresMedia() or partsContainMedia(parts))) {
        try checkEntryDispatchDeadline(entry);
        var fallback_http: ?httpx.Client = null;
        defer if (fallback_http) |*client| client.deinit();
        const http = try entry.httpClient(alloc, &fallback_http);

        const bearer = if (entry.api_key) |*key| try key.resolveOwned(alloc, entry.secret_store) else null;
        defer if (bearer) |value| alloc.free(value);
        var provider = bedrock_provider.Provider.initWithCredentialCache(alloc, http, .{
            .embedding_bearer_token = bearer,
            .region = entry.region,
            .endpoint = entry.base_url,
            .request_format = entry.bedrock_request_format,
            .attempt_observer = embeddingAttemptObserver(entry),
            .input_type = effectiveInputType(entry, task_type),
            .truncate = entry.truncate,
            .dimension = dims,
            .cancellation = entry.cancellation,
            .timeout_ms = try embeddingRemainingTimeoutMs(embeddingOperationDeadline(entry)),
        }, entry.bedrock_credentials orelse return error.MissingBedrockCredentialCache);
        defer provider.deinit();

        var result = try provider.embedParts(alloc, entry.model, parts);
        defer result.deinit();
        if (result.vectors.len == 0) return error.EmptyEmbeddingResponse;
        if (result.vectors.len != 1) return error.InvalidEmbeddingResponse;
        try validateDenseVector(result.vectors[0], dims);
        return try alloc.dupe(f32, result.vectors[0]);
    }

    if (isAntflyProvider(entry.provider) and (entry.declaresMedia() or partsContainMedia(parts))) {
        if (parts.len == 0) return error.EmptyEmbeddingResponse;
        if (entry.antfly_provider) |local| {
            if (local.embed_dense_group_with_context != null or local.embed_dense_parts_with_context != null or local.embed_dense_parts != null) {
                try checkEntryDispatchDeadline(entry);
                const context = embeddingRequestContext(entry, task_type);
                try context.check();
                if ((context.model_identity != null or context.model_revision != null) and local.embed_dense_parts_with_context == null and local.embed_dense_group_with_context == null) return error.InvalidEmbeddingIdentity;
                const vectors = try (if (local.embed_dense_group_with_context) |embed_group|
                    entry.callLocalEmbedding("embed_dense_group_with_context", local.boundary_dispatch, embed_group, .{ local.ptr, alloc, entry.model, parts, context })
                else if (local.embed_dense_parts_with_context) |embed_parts_with_context|
                    entry.callLocalEmbedding("embed_dense_parts_with_context", local.boundary_dispatch, embed_parts_with_context, .{ local.ptr, alloc, entry.model, parts, context })
                else
                    entry.callLocalEmbedding("embed_dense_parts", local.boundary_dispatch, local.embed_dense_parts.?, .{ local.ptr, alloc, entry.model, parts }));
                defer db_embedder.freeDenseEmbeddingBatch(alloc, vectors);
                try context.check();
                if (vectors.len == 0) return error.EmptyEmbeddingResponse;
                if (vectors.len != 1) return error.InvalidEmbeddingResponse;
                try validateDenseVector(vectors[0], dims);
                return try alloc.dupe(f32, vectors[0]);
            }
            return error.UnsupportedEmbeddingProvider;
        }
        try checkEntryDispatchDeadline(entry);
        var fallback_http: ?httpx.Client = null;
        defer if (fallback_http) |*client| client.deinit();
        const http = try entry.httpClient(alloc, &fallback_http);

        var provider = antfly_provider_mod.Provider.init(alloc, http, entry.base_url);
        defer provider.deinit();
        provider.attempt_observer = embeddingAttemptObserver(entry);
        provider.setRequestCancellation(entry.cancellation);
        try provider.setSourceTable(entry.source_table);
        var auth_header_owned: ?[]u8 = null;
        defer if (auth_header_owned) |value| alloc.free(value);
        if (entry.api_key) |*api_key_ref| {
            if (try optionalBearerAuthHeaderOwned(@constCast(entry), alloc, api_key_ref)) |auth_header| {
                auth_header_owned = auth_header;
                try provider.setAuthorizationHeader(auth_header);
            }
        }
        var capability_header_storage: [4][2][]const u8 = undefined;
        const capability_headers = remoteEmbeddingHeaders(entry, auth_header_owned, &capability_header_storage);
        var placement: remote_capabilities.DiscoveryHeaders = .{};
        const placement_headers = try placement.withShape(capability_headers, embeddingPartsDiscoveryShape(parts, 1));
        const lease = try bindRemoteEmbeddingPartsLease(
            alloc,
            entry,
            http,
            &provider,
            capability_headers,
            placement_headers,
            parts,
            false,
        );
        const operation_deadline_ns = embeddingOperationDeadline(entry);
        try applyAntflyEmbeddingRequestControls(entry, &provider, operation_deadline_ns);

        var result = provider.embedGroupWithTask(
            alloc,
            entry.model,
            parts,
            task_type.canonical(),
            effectiveInstruction(entry, task_type),
        ) catch |err| switch (err) {
            error.EmptyResponse => return error.EmptyEmbeddingResponse,
            error.InferenceCapabilitiesStale => {
                try invalidateRemoteEmbeddingLease(entry, placement_headers, lease);
                return err;
            },
            else => return err,
        };
        defer result.deinit();
        if (result.vectors.len == 0) return error.EmptyEmbeddingResponse;
        if (result.vectors.len != 1) return error.InvalidEmbeddingResponse;
        try validateDenseVector(result.vectors[0], dims);
        return try alloc.dupe(f32, result.vectors[0]);
    }

    // Text-only provider adapters must never turn media into an empty string
    // or URL-shaped text. Bedrock and Antfly return above through adapters
    // that preserve binary parts; the remaining providers currently expose
    // only their text embedding contract through Antfly.
    if (partsContainMedia(parts)) return error.UnsupportedEmbeddingProvider;

    const flattened = try flattenContentPartsToText(alloc, parts);
    defer alloc.free(flattened);
    // The enclosing parts invocation owns query retries. Calling the text
    // retry wrapper here would multiply attempts for a text-only template.
    const vectors = try embedBatchWithEntryForTaskOnce(alloc, entry, &.{flattened}, dims, task_type);
    return singleDenseVectorAlloc(alloc, vectors);
}

fn modalityForContentType(content_type: []const u8) !inference_work.Modalities {
    const essence = inference_work.mimeTypeEssence(content_type) catch
        return error.UnsupportedInferenceMimeType;
    if (std.ascii.startsWithIgnoreCase(essence, "image/")) return .{ .image = true };
    if (std.ascii.startsWithIgnoreCase(essence, "audio/")) return .{ .audio = true };
    if (std.ascii.eqlIgnoreCase(essence, "application/pdf")) return .{ .document = true };
    if (std.ascii.eqlIgnoreCase(essence, "text/plain")) return .{ .text = true };
    return error.UnsupportedInferenceMimeType;
}

fn mergeModalities(target: *inference_work.Modalities, value: inference_work.Modalities) void {
    const target_bits: u8 = @bitCast(target.*);
    const value_bits: u8 = @bitCast(value);
    target.* = @bitCast(target_bits | value_bits);
}

fn denseMediaUrlWireBytes(
    capabilities: inference_work.InferenceCapabilities,
    url: []const u8,
) !usize {
    const parsed_uri = (try inference_work.parseInlineDataUri(url)) orelse return 0;
    if (parsed_uri.decoded_size == 0) return error.InvalidDataURI;
    const essence = inference_work.mimeTypeEssence(parsed_uri.mime_type) catch
        return error.UnsupportedInferenceMimeType;
    if (!std.ascii.startsWithIgnoreCase(essence, "image/"))
        return error.UnsupportedInferenceMimeType;
    try capabilities.validateMimeType(parsed_uri.mime_type);
    return url.len;
}

fn denseMediaUrlPixelsAlloc(alloc: std.mem.Allocator, url: []const u8) !u64 {
    const parsed_uri = (try inference_work.parseInlineDataUri(url)) orelse return 0;
    var decoded = try inference_work.decodeInlineDataUriAlloc(alloc, url);
    defer decoded.deinit(alloc);
    return try inference_work.encodedImagePixels(parsed_uri.mime_type, decoded.data);
}

fn validateDensePartItemInvocation(
    alloc: std.mem.Allocator,
    capabilities: inference_work.InferenceCapabilities,
    attachment_transport: inference_work.AttachmentTransport,
    items: []const template_mod.ContentPart,
) !void {
    var shape = inference_work.InvocationShape{ .item_count = items.len };
    for (items) |item| switch (item) {
        .text => |text| {
            mergeModalities(&shape.modalities, .{ .text = true });
            shape.text_bytes = std.math.add(usize, shape.text_bytes, text.len) catch
                return error.InferenceTextBytesExceeded;
            shape.max_text_bytes_per_item = @max(shape.max_text_bytes_per_item, text.len);
            try capabilities.validateMimeType("text/plain");
        },
        .media_url => |url| {
            // The embedding transport currently defines media_url as an image
            // URL. Inline data URIs are fully known and therefore admitted here;
            // network URL MIME and bytes remain provider-owned until download.
            mergeModalities(&shape.modalities, .{ .image = true });
            const wire_bytes = try denseMediaUrlWireBytes(capabilities, url);
            shape.encoded_media_bytes = std.math.add(usize, shape.encoded_media_bytes, wire_bytes) catch
                return error.InferenceEncodedBytesExceeded;
            if (capabilities.batch.max_encoded_media_bytes) |limit| {
                if (shape.encoded_media_bytes > limit) return error.InferenceEncodedBytesExceeded;
            }
            const pixels = try denseMediaUrlPixelsAlloc(alloc, url);
            shape.decoded_pixels = std.math.add(u64, shape.decoded_pixels, pixels) catch
                return error.InferenceDecodedPixelsExceeded;
            shape.max_media_parts_per_item = @max(shape.max_media_parts_per_item, 1);
        },
        .binary => |media| {
            if (media.data.len == 0) return error.InvalidInferenceMedia;
            mergeModalities(&shape.modalities, try modalityForContentType(media.mime_type));
            try capabilities.validateMimeType(media.mime_type);
            const resident = try attachment_transport.wireSize(media.data.len, media.mime_type.len);
            shape.encoded_media_bytes = std.math.add(usize, shape.encoded_media_bytes, resident) catch
                return error.InferenceEncodedBytesExceeded;
            const modality = try modalityForContentType(media.mime_type);
            if (modality.image) {
                const pixels = try inference_work.encodedImagePixels(media.mime_type, media.data);
                shape.decoded_pixels = std.math.add(u64, shape.decoded_pixels, pixels) catch
                    return error.InferenceDecodedPixelsExceeded;
            }
            shape.max_media_parts_per_item = @max(shape.max_media_parts_per_item, 1);
        },
    };
    try capabilities.validateInvocation(.embed, shape);
}

fn densePartBatchEnd(
    alloc: std.mem.Allocator,
    capabilities: inference_work.InferenceCapabilities,
    attachment_transport: inference_work.AttachmentTransport,
    items: []const template_mod.ContentPart,
    start: usize,
    metadata_options: embedding_wire.Options,
) !usize {
    if (start >= items.len) return start;
    // This descriptor describes the linked-worker ABI, not remote HTTP JSON.
    const metadata_limit = if (attachment_transport == .borrowed_binary) capabilities.attachment_metadata_max_bytes else null;
    const envelope_limit = if (attachment_transport == .borrowed_binary) capabilities.attachment_envelope_max_bytes else null;
    var metadata_sizer: ?embedding_wire.Sizer = if (metadata_limit != null or envelope_limit != null)
        try embedding_wire.Sizer.init(template_mod.ContentPart, metadata_options)
    else
        null;
    const max_items = capabilities.batch.max_items;
    var encoded_media_bytes: usize = 0;
    var decoded_pixels: u64 = 0;
    var end = start;
    while (end < items.len and end - start < max_items) : (end += 1) {
        const item_bytes: usize = switch (items[end]) {
            .text => 0,
            .binary => |value| if (value.data.len == 0)
                return error.InvalidInferenceMedia
            else
                try attachment_transport.wireSize(value.data.len, value.mime_type.len),
            .media_url => |url| try denseMediaUrlWireBytes(capabilities, url),
        };
        const next_bytes = std.math.add(usize, encoded_media_bytes, item_bytes) catch
            return error.InferenceEncodedBytesExceeded;
        if (capabilities.batch.max_encoded_media_bytes) |limit| {
            if (next_bytes > limit) {
                if (end == start) return error.InferenceEncodedBytesExceeded;
                break;
            }
        }
        const item_pixels: u64 = switch (items[end]) {
            .text => 0,
            .binary => |value| if ((try modalityForContentType(value.mime_type)).image)
                try inference_work.encodedImagePixels(value.mime_type, value.data)
            else
                0,
            .media_url => |url| try denseMediaUrlPixelsAlloc(alloc, url),
        };
        const next_pixels = std.math.add(u64, decoded_pixels, item_pixels) catch
            return error.InferenceDecodedPixelsExceeded;
        if (capabilities.batch.max_decoded_pixels) |limit| {
            if (next_pixels > limit) {
                if (end == start) return error.InferenceDecodedPixelsExceeded;
                break;
            }
        }
        if (metadata_sizer) |*sizer| {
            const metadata_bytes = try sizer.append(items[end]);
            // The smaller metadata ceiling applies only to physical attachments.
            // A text-only prefix can still fit when adding an image cannot.
            const metadata_exceeded = if (metadata_limit) |limit| sizer.attachment_count > 0 and metadata_bytes > limit else false;
            const envelope_exceeded = if (envelope_limit) |limit| try sizer.envelopeSize(metadata_bytes) > limit else false;
            if (metadata_exceeded or envelope_exceeded) {
                if (end == start) return error.BodyTooLarge;
                break;
            }
        }
        encoded_media_bytes = next_bytes;
        decoded_pixels = next_pixels;
    }
    return end;
}

test "managed embedder metadata sizing matches wire JSON at every prefix" {
    const alloc = std.testing.allocator;
    const options = embedding_wire.Options{ .model_revision = @splat(9), .dimensions = 128, .model = "model\"\\\nλ", .task_type = "RETRIEVAL_DOCUMENT", .instruction = "\x00instruction" };
    var parts: [105]template_mod.ContentPart = undefined;
    var wire_parts: [105]template_mod.ContentPart = undefined;
    var payloads: [105]httpx.attachment_envelope.Attachment = undefined;
    var sizer = try embedding_wire.Sizer.init(template_mod.ContentPart, options);
    var attachments: usize = 0;
    for (&parts, &wire_parts, 0..) |*part, *wire_part, i| {
        part.* = if (i == 0) .{ .text = "\x00\n\"\\λ" } else if (i == 1) .{ .media_url = "https://example.test/\"λ" } else .{ .binary = .{ .mime_type = "image/png", .data = "\x00\xffpayload stays borrowed" } };
        wire_part.* = embedding_wire.metadataPart(part.*);
        if (part.* == .binary) {
            payloads[attachments] = .{ .mime_type = part.binary.mime_type, .data = part.binary.data };
            attachments += 1;
        }
        const measured = try sizer.append(part.*);
        // Independent literal catches drift in both fields and JSON encoding,
        // including attachment-count transitions through 9/10 and 99/100.
        const json = try std.json.Stringify.valueAlloc(alloc, .{
            .model = options.model,
            .model_identity = options.model_identity,
            .model_revision = options.model_revision,
            .dimensions = options.dimensions,
            .grouped = options.grouped,
            .parts = wire_parts[0 .. i + 1],
            .attachment_count = attachments,
            .task_type = options.task_type,
            .instruction = options.instruction,
        }, .{});
        defer alloc.free(json);
        try std.testing.expectEqual(json.len, measured);
        const body = try httpx.attachment_envelope.encodeAlloc(alloc, json, payloads[0..attachments]);
        defer alloc.free(body);
        try std.testing.expectEqual(body.len, try sizer.envelopeSize(measured));
    }
}

test "managed embedder metadata text-only windows respect the complete envelope limit" {
    const alloc = std.testing.allocator;
    const text = try alloc.alloc(u8, 6 * 1024 * 1024);
    defer alloc.free(text);
    @memset(text, 0);
    const items = [_]template_mod.ContentPart{ .{ .text = text }, .{ .text = text } };
    var caps = inference_work.InferenceCapabilities{
        .task = .embed,
        .input_modalities = .{ .text = true, .image = true },
        .input_granularity = .page,
        .batch = .{ .mode = .native, .max_items = 8, .preferred_items = 8, .max_media_parts_per_item = 1 },
        .output = .embedding,
        .attachment_metadata_max_bytes = 1024 * 1024,
        .attachment_envelope_max_bytes = 64 * 1024 * 1024,
    };
    const options = embedding_wire.Options{ .model = "model", .task_type = "RETRIEVAL_DOCUMENT" };
    // Each escaped item is ~36 MiB, but their combined JSON is ~72 MiB.
    // The complete envelope limit applies even with zero attachments.
    try std.testing.expectEqual(@as(usize, 1), try densePartBatchEnd(alloc, caps, .borrowed_binary, &items, 0, options));
    try std.testing.expectEqual(@as(usize, 2), try densePartBatchEnd(alloc, caps, .borrowed_binary, &items, 1, options));
    caps.attachment_metadata_max_bytes = null;
    try std.testing.expectEqual(@as(usize, 1), try densePartBatchEnd(alloc, caps, .borrowed_binary, &items, 0, options));
    // An unrelated HTTP transport must not inherit the linked-worker ceiling.
    try std.testing.expectEqual(@as(usize, 2), try densePartBatchEnd(alloc, caps, .segmented_framed_binary, &items, 0, options));
    @memset(text, 'a');
    caps.attachment_metadata_max_bytes = 1024 * 1024;
    try std.testing.expectEqual(@as(usize, 2), try densePartBatchEnd(alloc, caps, .borrowed_binary, &items, 0, options));
    var sizer = try embedding_wire.Sizer.init(template_mod.ContentPart, options);
    const single_metadata = try sizer.append(items[0]);
    caps.attachment_envelope_max_bytes = try sizer.envelopeSize(single_metadata);
    try std.testing.expectEqual(@as(usize, 1), try densePartBatchEnd(alloc, caps, .borrowed_binary, &items, 0, options));
    caps.attachment_envelope_max_bytes.? -= 1;
    try std.testing.expectError(error.BodyTooLarge, densePartBatchEnd(alloc, caps, .borrowed_binary, &items, 0, options));
    caps.attachment_envelope_max_bytes = null;
    try std.testing.expectEqual(@as(usize, 2), try densePartBatchEnd(alloc, caps, .borrowed_binary, &items, 0, options));
}

test "managed embedder metadata envelope sizing includes binary framing and payload" {
    const alloc = std.testing.allocator;
    var png = @as([24]u8, @splat(0));
    @memcpy(png[0..8], "\x89PNG\r\n\x1a\n");
    @memcpy(png[12..16], "IHDR");
    std.mem.writeInt(u32, png[16..20], 2, .big);
    std.mem.writeInt(u32, png[20..24], 3, .big);
    const part = template_mod.ContentPart{ .binary = .{ .mime_type = "image/png", .data = &png } };
    const items = [_]template_mod.ContentPart{ part, part };
    const options = embedding_wire.Options{ .model = "model" };
    var sizer = try embedding_wire.Sizer.init(template_mod.ContentPart, options);
    const metadata_bytes = try sizer.append(part);
    var caps = inference_work.InferenceCapabilities{
        .task = .embed,
        .input_modalities = .{ .image = true },
        .input_granularity = .page,
        .batch = .{ .mode = .native, .max_items = 8, .preferred_items = 8, .max_media_parts_per_item = 1 },
        .output = .embedding,
        .attachment_metadata_max_bytes = 1024 * 1024,
        .attachment_envelope_max_bytes = try sizer.envelopeSize(metadata_bytes),
    };
    try std.testing.expectEqual(@as(usize, 1), try densePartBatchEnd(alloc, caps, .borrowed_binary, &items, 0, options));
    caps.attachment_envelope_max_bytes.? -= 1;
    try std.testing.expectError(error.BodyTooLarge, densePartBatchEnd(alloc, caps, .borrowed_binary, &items, 0, options));
}

test "managed embedder metadata ceiling splits mixed batches before dispatch" {
    const alloc = std.testing.allocator;
    var png = @as([24]u8, @splat(0));
    @memcpy(png[0..8], "\x89PNG\r\n\x1a\n");
    @memcpy(png[12..16], "IHDR");
    std.mem.writeInt(u32, png[16..20], 2, .big);
    std.mem.writeInt(u32, png[20..24], 3, .big);
    const binary = template_mod.ContentPart{ .binary = .{ .mime_type = "image/png", .data = &png } };
    const text = try alloc.alloc(u8, 600 * 1024);
    defer alloc.free(text);
    @memset(text, 'a');
    const items = [_]template_mod.ContentPart{ binary, .{ .text = text }, .{ .text = text } };
    var caps = inference_work.InferenceCapabilities{
        .task = .embed,
        .input_modalities = .{ .text = true, .image = true },
        .input_granularity = .page,
        .batch = .{ .mode = .native, .max_items = 8, .preferred_items = 8, .max_media_parts_per_item = 1 },
        .output = .embedding,
        .attachment_metadata_max_bytes = 1024 * 1024,
    };
    const options = embedding_wire.Options{ .model = "local-model", .task_type = "RETRIEVAL_DOCUMENT" };
    try std.testing.expectEqual(@as(usize, 2), try densePartBatchEnd(alloc, caps, .borrowed_binary, &items, 0, options));
    try std.testing.expectEqual(@as(usize, 3), try densePartBatchEnd(alloc, caps, .borrowed_binary, &items, 2, options));
    // A text-only prefix remains legal even above 1 MiB. Adding its first
    // physical attachment must start a new invocation, regardless of order.
    const reversed = [_]template_mod.ContentPart{ items[1], items[2], binary };
    try std.testing.expectEqual(@as(usize, 2), try densePartBatchEnd(alloc, caps, .borrowed_binary, &reversed, 0, options));
    try std.testing.expectEqual(@as(usize, 3), try densePartBatchEnd(alloc, caps, .borrowed_binary, &reversed, 2, options));
    @memset(text, 0);
    try std.testing.expectEqual(@as(usize, 1), try densePartBatchEnd(alloc, caps, .borrowed_binary, &items, 0, options));
    // Exact boundary includes the model, task, instruction, and JSON syntax.
    var sizer = try embedding_wire.Sizer.init(template_mod.ContentPart, options);
    caps.attachment_metadata_max_bytes = try sizer.append(binary);
    try std.testing.expectEqual(@as(usize, 1), try densePartBatchEnd(alloc, caps, .borrowed_binary, &items, 0, options));
    caps.attachment_metadata_max_bytes.? -= 1;
    try std.testing.expectError(error.BodyTooLarge, densePartBatchEnd(alloc, caps, .borrowed_binary, &items, 0, options));
    // A linked-worker ceiling must not be applied to a different wire format.
    try std.testing.expectEqual(@as(usize, 3), try densePartBatchEnd(alloc, caps, .segmented_framed_binary, &items, 0, options));
    caps.attachment_metadata_max_bytes = null;
    try std.testing.expectEqual(@as(usize, 3), try densePartBatchEnd(alloc, caps, .borrowed_binary, &items, 0, options));
}

test "managed embedder admission follows the selected attachment transport" {
    var bytes = @as([24]u8, @splat(0));
    @memcpy(bytes[0..8], "\x89PNG\r\n\x1a\n");
    @memcpy(bytes[12..16], "IHDR");
    std.mem.writeInt(u32, bytes[16..20], 2, .big);
    std.mem.writeInt(u32, bytes[20..24], 3, .big);
    const items = [_]template_mod.ContentPart{
        .{ .binary = .{ .mime_type = "image/png", .data = &bytes } },
        .{ .binary = .{ .mime_type = "image/png", .data = &bytes } },
    };
    const capabilities = inference_work.InferenceCapabilities{
        .task = .embed,
        .input_modalities = .{ .image = true },
        .accepted_mime_types = .{ .image_png = true },
        .input_granularity = .page,
        .batch = .{
            .mode = .native,
            .preferred_items = 2,
            .max_items = 2,
            .max_encoded_media_bytes = 63,
            .max_media_parts_per_item = 1,
        },
        .output = .embedding,
    };
    try std.testing.expectEqual(
        @as(usize, 2),
        try densePartBatchEnd(std.testing.allocator, capabilities, .borrowed_binary, &items, 0, .{}),
    );
    try std.testing.expectEqual(
        @as(usize, 1),
        try densePartBatchEnd(std.testing.allocator, capabilities, .base64_payload, &items, 0, .{}),
    );
    try validateDensePartItemInvocation(std.testing.allocator, capabilities, .base64_payload, items[0..1]);
    try std.testing.expectError(
        error.InferenceEncodedBytesExceeded,
        validateDensePartItemInvocation(std.testing.allocator, capabilities, .base64_payload, &items),
    );
    var pixel_limited = capabilities;
    pixel_limited.batch.max_encoded_media_bytes = null;
    pixel_limited.batch.max_decoded_pixels = 6;
    try std.testing.expectEqual(
        @as(usize, 1),
        try densePartBatchEnd(std.testing.allocator, pixel_limited, .borrowed_binary, &items, 0, .{}),
    );
    try std.testing.expectError(
        error.InferenceDecodedPixelsExceeded,
        validateDensePartItemInvocation(std.testing.allocator, pixel_limited, .borrowed_binary, &items),
    );
}

test "managed embedder partitions and validates inline image data URIs" {
    const first = "data:image/png;base64,iVBORw0KGgoAAAAASUhEUgAAAAIAAAAD";
    // The second payload is valid base64 but not an image. The encoded-byte
    // window closes before it, proving partitioning does not materialize or
    // inspect a payload that cannot fit the current invocation.
    const second = "data:image/png;base64,bm90IGFuIGltYWdl";
    const items = [_]template_mod.ContentPart{
        .{ .media_url = first },
        .{ .media_url = second },
    };
    const capabilities = inference_work.InferenceCapabilities{
        .task = .embed,
        .input_modalities = .{ .image = true },
        .accepted_mime_types = .{ .image_png = true },
        .input_granularity = .page,
        .batch = .{
            .mode = .native,
            .preferred_items = 2,
            .max_items = 2,
            .max_encoded_media_bytes = first.len + 1,
            .max_media_parts_per_item = 1,
        },
        .output = .embedding,
    };
    try std.testing.expectEqual(@as(usize, 1), try densePartBatchEnd(std.testing.allocator, capabilities, .base64_payload, &items, 0, .{}));
    try validateDensePartItemInvocation(std.testing.allocator, capabilities, .base64_payload, items[0..1]);
    try std.testing.expectError(
        error.InferenceEncodedBytesExceeded,
        validateDensePartItemInvocation(std.testing.allocator, capabilities, .base64_payload, &items),
    );
    try std.testing.expectError(
        error.InvalidDataURI,
        denseMediaUrlWireBytes(capabilities, "data:image/png;base64,"),
    );
    try std.testing.expectError(
        error.UnsupportedInferenceMimeType,
        denseMediaUrlWireBytes(capabilities, "data:audio/wav;base64,AQID"),
    );
    try std.testing.expectError(
        error.InvalidInferenceMedia,
        validateDensePartItemInvocation(std.testing.allocator, capabilities, .borrowed_binary, &.{.{
            .binary = .{ .mime_type = "image/png", .data = &.{} },
        }}),
    );
}

/// Embed a bounded window of independently addressable document assets. Each
/// part is one input and must produce exactly one vector; callers retain page
/// identity by position and never receive an implicit document-level pool.
fn embedPartItemsWithEntry(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    items: []const template_mod.ContentPart,
    dims: u32,
    planned_lease: inference_work.CapabilityLease,
) ![]const []const f32 {
    if (items.len == 0) return try alloc.alloc([]const f32, 0);
    if (!isAntflyProvider(entry.provider)) return error.UnsupportedEmbeddingProvider;

    if (entry.antfly_provider) |local| {
        const embed_parts = local.embed_dense_parts orelse return error.UnsupportedEmbeddingProvider;
        try checkEntryDispatchDeadline(entry);
        const context = embeddingRequestContext(entry, .retrieval_document);
        try context.check();
        if ((context.model_identity != null or context.model_revision != null) and local.embed_dense_parts_with_context == null) return error.InvalidEmbeddingIdentity;
        const vectors = try (if (local.embed_dense_parts_with_context) |with_context|
            entry.callLocalEmbedding("embed_dense_parts_with_context", local.boundary_dispatch, with_context, .{ local.ptr, alloc, entry.model, items, context })
        else
            entry.callLocalEmbedding("embed_dense_parts", local.boundary_dispatch, embed_parts, .{ local.ptr, alloc, entry.model, items }));
        errdefer db_embedder.freeDenseEmbeddingBatch(alloc, vectors);
        try context.check();
        try validateDenseBatch(vectors, items.len, dims);
        return vectors;
    }

    try checkEntryDispatchDeadline(entry);
    var fallback_http: ?httpx.Client = null;
    defer if (fallback_http) |*client| client.deinit();
    const http = try entry.httpClient(alloc, &fallback_http);
    var provider = antfly_provider_mod.Provider.init(alloc, http, entry.base_url);
    defer provider.deinit();
    provider.attempt_observer = embeddingAttemptObserver(entry);
    provider.setRequestCancellation(entry.cancellation);
    try provider.setSourceTable(entry.source_table);
    var auth_header_owned: ?[]u8 = null;
    defer if (auth_header_owned) |value| alloc.free(value);
    if (entry.api_key) |*api_key_ref| {
        if (try optionalBearerAuthHeaderOwned(@constCast(entry), alloc, api_key_ref)) |auth_header| {
            auth_header_owned = auth_header;
            try provider.setAuthorizationHeader(auth_header);
        }
    }
    var capability_header_storage: [4][2][]const u8 = undefined;
    const capability_headers = remoteEmbeddingHeaders(entry, auth_header_owned, &capability_header_storage);
    var placement: remote_capabilities.DiscoveryHeaders = .{};
    const placement_headers = try placement.withShape(capability_headers, embeddingPartsDiscoveryShape(items, items.len));
    const planned_capabilities = planned_lease.capabilities orelse return error.EmbeddingCapabilitiesUnavailable;
    const execution_lease = if (planned_lease.scope_digest != null) lease: {
        const lease = try resolvePlannedRemoteEmbeddingLease(alloc, entry, http, capability_headers, placement_headers, planned_lease, if (hasEmbeddingMedia(items)) items.len else null);
        const live = lease.capabilities orelse return error.InferenceCapabilitiesStale;
        try validateDensePartItemInvocation(alloc, live, if (live.framed_attachments) .segmented_framed_binary else .base64_payload, items);
        provider.model_revision = live.model_revision;
        provider.setFramedAttachments(live.framed_attachments);
        if (lease.routing_token) |token| try provider.setCapabilityToken(token.slice());
        if (lease.descriptor_revision) |revision| try provider.setCapabilityRevision(revision.slice());
        if (live.numeric_responses_v1 and dims != 0) provider.numeric_dense_dimensions = dims;
        break :lease lease;
    } else if (planned_capabilities.numeric_responses_v1 and dims != 0)
        return error.InferenceCapabilitiesStale
    else
        try bindRemoteEmbeddingPartsLease(alloc, entry, http, &provider, capability_headers, placement_headers, items, true);
    const operation_deadline_ns = embeddingOperationDeadline(entry);
    try applyAntflyEmbeddingRequestControls(entry, &provider, operation_deadline_ns);
    if (provider.numeric_dense_dimensions != null) provider.setMaxResponseBytes(try numericDenseResponseLimit(items.len, dims));

    var result = provider.embedParts(alloc, entry.model, items) catch |err| switch (err) {
        error.EmptyResponse => return error.EmptyEmbeddingResponse,
        error.InferenceCapabilitiesStale => {
            try invalidateRemoteEmbeddingLease(entry, placement_headers, execution_lease);
            return err;
        },
        else => return err,
    };
    errdefer result.deinit();
    try validateDenseBatch(result.vectors, items.len, dims);
    return try adoptDenseBatchResult(alloc, &result);
}

fn embedSparseWithEntry(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    text: []const u8,
) !db_embedder.SparseEmbedding {
    return embedSparseWithEntryForTask(alloc, entry, text, .retrieval_document);
}

fn embedSparseWithEntryForTask(alloc: std.mem.Allocator, entry: *const ManagedEmbeddingEntry, text: []const u8, task: EmbeddingTaskType) !db_embedder.SparseEmbedding {
    var batch = try embedSparseBatchForTask(alloc, entry, &.{text}, task);
    errdefer db_embedder.freeSparseEmbeddingBatch(alloc, batch);
    if (batch.len == 0) return error.EmptyEmbeddingResponse;

    const embedding = batch[0];
    if (batch.len > 1) {
        for (batch[1..]) |*item| item.deinit(alloc);
    }
    alloc.free(batch);
    return embedding;
}

fn embedSparseBatchWithEntry(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    texts: []const []const u8,
) ![]db_embedder.SparseEmbedding {
    return embedSparseBatchForTask(alloc, entry, texts, .retrieval_document);
}

fn embedSparseBatchForTask(alloc: std.mem.Allocator, entry: *const ManagedEmbeddingEntry, texts: []const []const u8, task: EmbeddingTaskType) ![]db_embedder.SparseEmbedding {
    try embeddingRequestContext(entry, task).request.updateDetail(
        if (entry.provider == .antfly) .loading_model else .executing,
        0,
        1,
        entry.model,
        @tagName(entry.provider),
    );
    switch (entry.provider) {
        .antfly => {
            if (entry.antfly_provider) |local| {
                try checkEntryDispatchDeadline(entry);
                const context = embeddingRequestContext(entry, task);
                try context.check();
                if ((context.model_revision != null or context.model_identity != null) and local.embed_sparse_texts_with_context == null) return error.InvalidEmbeddingIdentity;
                const embeddings = try (if (local.embed_sparse_texts_with_context) |embed_with_context|
                    entry.callLocalEmbedding("embed_sparse_texts_with_context", local.boundary_dispatch, embed_with_context, .{ local.ptr, alloc, entry.model, texts, context })
                else
                    entry.callLocalEmbedding("embed_sparse_texts", local.boundary_dispatch, local.embed_sparse_texts, .{ local.ptr, alloc, entry.model, texts }));
                errdefer db_embedder.freeSparseEmbeddingBatch(alloc, embeddings);
                try context.check();
                try validateSparseBatch(embeddings, texts.len);
                return embeddings;
            }
            try checkEntryDispatchDeadline(entry);
            var fallback_http: ?httpx.Client = null;
            defer if (fallback_http) |*client| client.deinit();
            const http = try entry.httpClient(alloc, &fallback_http);

            var provider = antfly_provider_mod.Provider.init(alloc, http, entry.base_url);
            defer provider.deinit();
            provider.attempt_observer = embeddingAttemptObserver(entry);
            provider.setRequestCancellation(entry.cancellation);
            try provider.setSourceTable(entry.source_table);
            var auth_header_owned: ?[]u8 = null;
            defer if (auth_header_owned) |value| alloc.free(value);
            if (entry.api_key) |*api_key_ref| {
                if (try optionalBearerAuthHeaderOwned(@constCast(entry), alloc, api_key_ref)) |auth_header| {
                    auth_header_owned = auth_header;
                    try provider.setAuthorizationHeader(auth_header);
                }
            }
            var capability_header_storage: [4][2][]const u8 = undefined;
            const capability_headers = remoteEmbeddingHeaders(entry, auth_header_owned, &capability_header_storage);
            var placement: remote_capabilities.DiscoveryHeaders = .{};
            const placement_headers = try embeddingPlacementHeaders(&placement, capability_headers, texts.len, false);
            const lease = try bindRemoteEmbeddingLease(
                entry,
                http,
                &provider,
                capability_headers,
                placement_headers,
                try textEmbeddingInvocationShape(texts),
            );
            const operation_deadline_ns = embeddingOperationDeadline(entry);
            try applyAntflyEmbeddingRequestControls(entry, &provider, operation_deadline_ns);

            var result = provider.embedSparse(alloc, entry.model, texts) catch |err| {
                if (err == error.InferenceCapabilitiesStale)
                    try invalidateRemoteEmbeddingLease(entry, placement_headers, lease);
                return err;
            };
            defer result.deinit();
            if (result.indices.len == 0) return error.EmptyEmbeddingResponse;
            if (result.indices.len != texts.len or result.values.len != texts.len) return error.InvalidEmbeddingResponse;

            const embeddings = try alloc.alloc(db_embedder.SparseEmbedding, result.indices.len);
            var initialized: usize = 0;
            errdefer {
                for (embeddings[0..initialized]) |*embedding| embedding.deinit(alloc);
                alloc.free(embeddings);
            }

            for (result.indices, result.values, 0..) |src_indices, src_values, i| {
                if (src_indices.len != src_values.len) return error.InvalidEmbeddingResponse;
                for (src_values) |value| {
                    if (!std.math.isFinite(value)) return error.InvalidEmbeddingResponse;
                }
                const indices = try alloc.alloc(u32, src_indices.len);
                errdefer alloc.free(indices);
                for (src_indices, 0..) |value, j| {
                    if (value < 0) return error.InvalidEmbeddingResponse;
                    indices[j] = @intCast(value);
                }
                embeddings[i] = .{
                    .indices = indices,
                    .values = try alloc.dupe(f32, src_values),
                };
                initialized += 1;
            }
            try validateSparseBatch(embeddings, texts.len);
            return embeddings;
        },
        .cloudflare, .openai, .openrouter, .ollama, .bedrock, .cohere, .gemini, .vertex => return error.UnsupportedEmbeddingProvider,
    }
}

fn partsContainMedia(parts: []const template_mod.ContentPart) bool {
    for (parts) |part| {
        switch (part) {
            .media_url, .binary => return true,
            .text => {},
        }
    }
    return false;
}

pub fn testTextOnlyManagedProvidersRejectMedia() !void {
    var managed = try ManagedEmbedder.initFromIndexesJson(std.testing.allocator,
        \\{"vertex_idx":{"type":"embeddings","field":"body","dimension":3072,"embedder":{"provider":"vertex","model":"gemini-embedding-001","project_id":"test-project","location":"us-central1"}}}
    );
    defer managed.deinit();

    const parts = [_]template_mod.ContentPart{
        .{ .text = "caption" },
        .{ .binary = .{ .mime_type = "image/png", .data = &.{ 1, 2, 3 } } },
    };
    try std.testing.expectError(
        error.UnsupportedEmbeddingProvider,
        embedWithEntryParts(std.testing.allocator, &managed.entries[0], &parts, 3072),
    );
}

pub fn defaultConnectionEmbeddingURL(alloc: std.mem.Allocator, provider_name: []const u8, location: ?[]const u8, region: ?[]const u8) !?[]const u8 {
    if (std.mem.eql(u8, provider_name, "openai")) return try resolveOpenAiBaseUrl(alloc, .{ .provider = .openai });
    if (std.mem.eql(u8, provider_name, "openrouter")) return try resolveOpenRouterBaseUrl(alloc, .{ .provider = .openrouter });
    if (std.mem.eql(u8, provider_name, "ollama")) return try resolveOllamaBaseUrl(alloc, .{ .provider = .ollama });
    if (std.mem.eql(u8, provider_name, "cohere")) return try resolveCohereBaseUrl(alloc, .{ .provider = .cohere });
    if (std.mem.eql(u8, provider_name, "gemini")) return try resolveGeminiBaseUrl(alloc, .{ .provider = .gemini });
    if (std.mem.eql(u8, provider_name, "vertex")) {
        const effective_location = try resolveVertexLocation(alloc, .{ .provider = .vertex, .location = location orelse "" });
        defer alloc.free(effective_location);
        return try provider_defaults.vertexRegionalV1BaseAlloc(alloc, "", effective_location);
    }
    if (std.mem.eql(u8, provider_name, "bedrock")) {
        const effective_region = try resolveBedrockRegion(alloc, .{ .provider = .bedrock, .region = region orelse "" });
        defer alloc.free(effective_region);
        return try provider_defaults.bedrockRuntimeEndpointAlloc(alloc, "", effective_region);
    }
    return null;
}

fn resolveOpenAiBaseUrl(alloc: std.mem.Allocator, embedder: embeddings_types.Config) ![]u8 {
    const raw = try resolveConfigString(
        alloc,
        if (embedder.url.len > 0) embedder.url else null,
        "OPENAI_BASE_URL",
        provider_defaults.openai_origin,
    );
    defer alloc.free(raw);
    return try appendPathIfMissing(alloc, raw, "/v1");
}

fn resolveOpenRouterBaseUrl(alloc: std.mem.Allocator, embedder: embeddings_types.Config) ![]u8 {
    const raw = try resolveConfigString(
        alloc,
        if (embedder.url.len > 0) embedder.url else null,
        "OPENROUTER_BASE_URL",
        embeddings_types.openrouter_default_url,
    );
    defer alloc.free(raw);
    return try normalizeOpenRouterBaseUrl(alloc, raw);
}

fn normalizeOpenRouterBaseUrl(alloc: std.mem.Allocator, raw: []const u8) ![]u8 {
    // Match model discovery: add /v1 only to a bare origin, preserving gateway paths.
    return try appendPathIfMissing(alloc, std.mem.trimEnd(u8, raw, "/"), "/v1");
}

fn resolveOllamaBaseUrl(alloc: std.mem.Allocator, embedder: embeddings_types.Config) ![]u8 {
    const raw = try resolveConfigString(
        alloc,
        if (embedder.url.len > 0) embedder.url else null,
        "OLLAMA_HOST",
        provider_defaults.ollama_origin,
    );
    defer alloc.free(raw);
    return try appendPathIfMissing(alloc, raw, "/v1");
}

fn resolveCohereBaseUrl(alloc: std.mem.Allocator, embedder: embeddings_types.Config) ![]u8 {
    const raw = try resolveConfigString(
        alloc,
        if (embedder.url.len > 0) embedder.url else null,
        "COHERE_BASE_URL",
        provider_defaults.cohere_origin,
    );
    defer alloc.free(raw);
    return try appendPathIfMissing(alloc, raw, "/v2");
}

fn resolveGeminiBaseUrl(alloc: std.mem.Allocator, embedder: embeddings_types.Config) ![]u8 {
    const raw = try resolveConfigString(
        alloc,
        if (embedder.url.len > 0) embedder.url else null,
        "GEMINI_BASE_URL",
        provider_defaults.gemini_v1beta_base,
    );
    defer alloc.free(raw);
    return try alloc.dupe(u8, std.mem.trimEnd(u8, raw, "/"));
}

fn resolveVertexLocation(alloc: std.mem.Allocator, embedder: embeddings_types.Config) ![]u8 {
    return try resolveConfigString(
        alloc,
        if (embedder.location.len > 0) embedder.location else null,
        "GOOGLE_CLOUD_LOCATION",
        provider_defaults.default_google_location,
    );
}

fn resolveVertexBaseUrl(alloc: std.mem.Allocator, embedder: embeddings_types.Config, location: []const u8) ![]u8 {
    return try provider_defaults.vertexRegionalV1BaseAlloc(alloc, embedder.url, location);
}

fn remoteAntflyExecutionBaseUrl(
    alloc: std.mem.Allocator,
    embedder: embeddings_types.Config,
    options: InitOptions,
    stored: ?CatalogSemanticExecutionBinding,
    route: ?httpx.EquivalentRoute,
) ![]u8 {
    // A catalog pin takes precedence over the worker's defaults. Choose the
    // execution URL before deriving the credential, quota and capability keys.
    const logical = if (stored) |binding| binding.endpoint else try resolveAntflyInferenceBaseUrl(alloc, embedder, options);
    if (route) |r| {
        if (std.mem.eql(u8, logical, r.logical) and sameAntflyInferenceEndpoint(r.transport, options.inference_api_url)) {
            defer if (stored == null) alloc.free(logical);
            return alloc.dupe(u8, r.transport);
        }
    }
    return if (stored != null) alloc.dupe(u8, logical) else logical;
}

test "managed embedder selects an attested catalog endpoint before credential lookup" {
    const a = std.testing.allocator;
    const route = try httpx.EquivalentRoute.init("https://public.test/ai/v1", "https://private.test/ai/v1");
    const stored = CatalogSemanticExecutionBinding{ .endpoint = @constCast(route.logical), .embedded = false, .region = "", .project_id = "" };
    const cfg = embeddings_types.Config{ .provider = .antfly, .url = @constCast(route.logical) };
    for ([_]?CatalogSemanticExecutionBinding{ stored, null }) |pin| {
        const url = try remoteAntflyExecutionBaseUrl(a, cfg, .{ .inference_api_url = route.transport }, pin, route);
        defer a.free(url);
        try std.testing.expectEqualStrings(route.transport, url);
        const unrelated = try remoteAntflyExecutionBaseUrl(a, cfg, .{ .inference_api_url = "https://other.test/ai/v1" }, pin, route);
        defer a.free(unrelated);
        try std.testing.expectEqualStrings(route.logical, unrelated);
    }
}

test "managed embedder reopens an attested catalog endpoint with the rotated credential" {
    // Exercise actual process configuration in an isolated test invocation.
    const route = (try @import("../common/provider_transport_route.zig").configured()) orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const model = "embed@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const identity = try std.json.Stringify.valueAlloc(a, .{ .version = 2, .provider = "antfly", .model = model, .endpoint = route.logical, .region = "", .request_format = "", .sparse = false, .input_type = "", .truncate = "" }, .{});
    defer a.free(identity);
    const catalog = try std.json.Stringify.valueAlloc(a, .{ .vectors = .{ .type = "embeddings", .field = "text", .dimension = 3, .embedder = .{ .provider = "antfly", .model = model }, .semantic_producer = identity } }, .{});
    defer a.free(catalog);
    var reopened = try ManagedEmbedder.initFromIndexesJsonWithOptions(a, catalog, .{ .inference_api_url = route.transport, .inference_api_key = "rotated-fixture" });
    defer reopened.deinit();
    try std.testing.expectEqualStrings(route.transport, reopened.entries[0].base_url);
    const key = (try reopened.entries[0].api_key.?.resolveOwned(a, null)).?;
    defer a.free(key);
    try std.testing.expectEqualStrings("rotated-fixture", key);
}

fn resolveAntflyInferenceBaseUrl(alloc: std.mem.Allocator, embedder: embeddings_types.Config, options: InitOptions) ![]u8 {
    const raw = if (embedder.url.len > 0)
        try alloc.dupe(u8, embedder.url)
    else if (resolveOptionalEnv(alloc, "ANTFLY_INFERENCE_URL")) |value|
        value
    else if (configuredDefaultAntflyInferenceURL(options)) |value|
        try alloc.dupe(u8, value)
    else
        try alloc.dupe(u8, "http://localhost:8082");
    defer alloc.free(raw);
    return try normalizeAntflyInferenceBaseUrl(alloc, raw);
}

/// The node default credential is scoped by the effective endpoint; see
/// `execution_context.isDefaultEndpoint`.
fn sameAntflyInferenceEndpoint(endpoint: []const u8, default_endpoint: ?[]const u8) bool {
    return execution_context.isDefaultEndpoint(endpoint, default_endpoint);
}

test "node default inference endpoint matching ignores the api suffix only" {
    try std.testing.expect(sameAntflyInferenceEndpoint("http://shared:8080/ai/v1", "http://shared:8080"));
    try std.testing.expect(sameAntflyInferenceEndpoint("http://shared:8080/", "http://shared:8080/ai/v1/"));
    try std.testing.expect(!sameAntflyInferenceEndpoint("http://third-party:8080/ai/v1", "http://shared:8080/ai/v1"));
    try std.testing.expect(!sameAntflyInferenceEndpoint("", "http://shared:8080"));
    try std.testing.expect(!sameAntflyInferenceEndpoint("http://shared:8080", null));
    // Background embedding uses the same scoping guard: route paths stay
    // case-sensitive and interior slashes stay significant.
    try std.testing.expect(sameAntflyInferenceEndpoint("HTTP://Shared:8080/tenantA/ai/v1", "http://shared:8080/tenantA"));
    try std.testing.expect(!sameAntflyInferenceEndpoint("http://shared:8080/tenanta/ai/v1", "http://shared:8080/tenantA/ai/v1"));
    try std.testing.expect(!sameAntflyInferenceEndpoint("http://shared:8080/tenantA//ai/v1", "http://shared:8080/tenantA/ai/v1"));
}

fn effectiveEndpointIsDefault(alloc: std.mem.Allocator, cfg: embeddings_types.Config, semantic_producer_json: ?[]const u8, inference_api_url: ?[]const u8) !bool {
    const producer = semantic_producer_json orelse
        return cfg.url.len == 0 or sameAntflyInferenceEndpoint(cfg.url, inference_api_url);
    var identity = std.json.parseFromSlice(std.json.Value, alloc, producer, .{}) catch
        return error.InvalidEmbeddingArtifactProducer;
    defer identity.deinit();
    return sameAntflyInferenceEndpoint(try semanticIdentityStringField(identity.value, "endpoint"), inference_api_url);
}

fn configuredDefaultAntflyInferenceURL(options: InitOptions) ?[]const u8 {
    const value = options.inference_api_url orelse return null;
    const trimmed = std.mem.trim(u8, value, " \t\r\n");
    if (trimmed.len == 0) return null;
    return trimmed;
}

fn normalizeAntflyInferenceBaseUrl(alloc: std.mem.Allocator, raw: []const u8) ![]u8 {
    const trimmed = std.mem.trimEnd(u8, raw, "/");
    if (std.mem.endsWith(u8, trimmed, "/ai/v1")) return try alloc.dupe(u8, trimmed);

    const scheme_pos = std.mem.indexOf(u8, trimmed, "://");
    const host_start = if (scheme_pos) |pos| pos + 3 else 0;
    const path_pos = std.mem.indexOfPos(u8, trimmed, host_start, "/");
    if (path_pos == null) return try std.fmt.allocPrint(alloc, "{s}/ai/v1", .{trimmed});

    return error.InvalidAntflyInferenceBaseUrl;
}

fn resolveBedrockRegion(alloc: std.mem.Allocator, embedder: embeddings_types.Config) ![]u8 {
    if (embedder.region.len > 0) return try alloc.dupe(u8, embedder.region);
    if (resolveOptionalEnv(alloc, "AWS_REGION")) |value| return value;
    if (resolveOptionalEnv(alloc, "AWS_DEFAULT_REGION")) |value| return value;
    return try alloc.dupe(u8, provider_defaults.default_aws_region);
}

fn resolveBedrockEndpoint(alloc: std.mem.Allocator, embedder: embeddings_types.Config, region: []const u8) ![]u8 {
    return try provider_defaults.bedrockRuntimeEndpointAlloc(alloc, embedder.url, region);
}

fn resolveConfigString(
    alloc: std.mem.Allocator,
    configured_value: ?[]const u8,
    env_name: []const u8,
    default_value: []const u8,
) ![]u8 {
    if (configured_value) |value| return try alloc.dupe(u8, value);
    if (resolveOptionalEnv(alloc, env_name)) |value| return value;
    return try alloc.dupe(u8, default_value);
}

fn resolveOptionalConfigString(
    alloc: std.mem.Allocator,
    configured_value: ?[]const u8,
    env_name: []const u8,
) !?[]u8 {
    if (configured_value) |value| return try alloc.dupe(u8, value);
    return resolveOptionalEnv(alloc, env_name);
}

fn resolveOptionalEnv(alloc: std.mem.Allocator, env_name: []const u8) ?[]u8 {
    const name_z = alloc.dupeSentinel(u8, env_name, 0) catch return null;
    defer alloc.free(name_z);
    const value_z = getenv(name_z.ptr) orelse return null;
    return alloc.dupe(u8, std.mem.span(value_z)) catch null;
}

fn appendPathIfMissing(alloc: std.mem.Allocator, raw: []const u8, suffix: []const u8) ![]u8 {
    if (std.mem.endsWith(u8, raw, suffix)) return try alloc.dupe(u8, raw);

    const scheme_pos = std.mem.indexOf(u8, raw, "://");
    const host_start = if (scheme_pos) |pos| pos + 3 else 0;
    const path_pos = std.mem.indexOfPos(u8, raw, host_start, "/");
    if (path_pos == null) return try std.fmt.allocPrint(alloc, "{s}{s}", .{ raw, suffix });
    if (path_pos.? == raw.len - 1) {
        return try std.fmt.allocPrint(alloc, "{s}{s}", .{ raw[0 .. raw.len - 1], suffix });
    }
    return try alloc.dupe(u8, raw);
}

fn embedWithEntry(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    text: []const u8,
    dims: u32,
) ![]f32 {
    return embedWithEntryForTask(alloc, entry, text, dims, .retrieval_document);
}

fn embedWithEntryForTask(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    text: []const u8,
    dims: u32,
    task_type: EmbeddingTaskType,
) ![]f32 {
    const vectors = try embedBatchWithEntryForTask(alloc, entry, &.{text}, dims, task_type);
    return singleDenseVectorAlloc(alloc, vectors);
}

fn singleDenseVectorAlloc(alloc: std.mem.Allocator, vectors: []const []const f32) ![]f32 {
    defer db_embedder.freeDenseEmbeddingBatch(alloc, vectors);
    if (vectors.len == 0) return error.EmptyEmbeddingResponse;
    if (vectors.len != 1) return error.InvalidEmbeddingResponse;
    return alloc.dupe(f32, vectors[0]);
}

fn embedBatchWithEntry(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    texts: []const []const u8,
    dims: u32,
) ![]const []const f32 {
    return embedBatchWithEntryForTask(alloc, entry, texts, dims, .retrieval_document);
}

fn effectiveInputType(entry: *const ManagedEmbeddingEntry, task_type: EmbeddingTaskType) []const u8 {
    // Retrieval overrides must not change an explicitly requested routing task.
    if (task_type == .clustering) return "clustering";
    if (task_type == .classification) return "classification";
    const role_override = switch (task_type) {
        .retrieval_query => entry.query_input_type,
        .retrieval_document => entry.document_input_type,
        else => unreachable,
    };
    if (role_override.len > 0) return role_override;
    // Backward-compatible expert override: the legacy field applies to both
    // roles. New configurations should prefer the role-specific fields.
    if (entry.input_type.len > 0) return entry.input_type;
    return switch (task_type) {
        .retrieval_query => "search_query",
        .retrieval_document => "search_document",
        else => unreachable,
    };
}

fn effectiveInstruction(entry: *const ManagedEmbeddingEntry, task_type: EmbeddingTaskType) ?[]const u8 {
    if (task_type != .retrieval_query or entry.query_instruction.len == 0) return null;
    return entry.query_instruction;
}

pub fn testEmbeddingTaskRouting() !void {
    const entry = ManagedEmbeddingEntry{
        .alloc = std.testing.allocator,
        .index_name = @constCast("semantic"),
        .provider = .bedrock,
        .model = @constCast("cohere.embed-v4:0"),
        .base_url = @constCast("https://bedrock.example"),
        .dimensions = 1024,
        .query_input_type = @constCast("custom_query"),
    };
    try std.testing.expectEqualStrings("custom_query", effectiveInputType(&entry, .retrieval_query));
    try std.testing.expectEqualStrings("search_document", effectiveInputType(&entry, .retrieval_document));
    try std.testing.expect(effectiveInstruction(&entry, .retrieval_query) == null);
    try std.testing.expect(effectiveInstruction(&entry, .retrieval_document) == null);
    var overridden = entry;
    overridden.input_type = @constCast("search_document");
    overridden.document_input_type = @constCast("custom_document");
    try std.testing.expectEqualStrings("clustering", effectiveInputType(&overridden, .clustering));
    try std.testing.expectEqualStrings("classification", effectiveInputType(&overridden, .classification));
    try std.testing.expectEqualStrings("CLUSTERING", effectiveProviderTaskType(&overridden, .clustering));
    try std.testing.expectEqualStrings("CLASSIFICATION", effectiveProviderTaskType(&overridden, .classification));

    const query_context = embeddingRequestContext(&entry, .retrieval_query);
    try std.testing.expectEqual(EmbeddingTaskType.retrieval_query, query_context.task_type);
    try std.testing.expect(query_context.instruction == null);
    const document_context = embeddingRequestContext(&entry, .retrieval_document);
    try std.testing.expectEqual(EmbeddingTaskType.retrieval_document, document_context.task_type);
    try std.testing.expect(document_context.instruction == null);

    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"provider":"bedrock","model":"cohere.embed-v4:0","region":"us-east-1","retrieval":{"query_input_type":"search_query","document_input_type":"search_document"}}
    , .{});
    defer parsed.deinit();
    var config = try parseEmbedderConfigFromValue(std.testing.allocator, parsed.value);
    defer config.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings("search_query", config.query_input_type);
    try std.testing.expectEqualStrings("search_document", config.document_input_type);
    try std.testing.expectEqualStrings("", config.query_instruction);

    // A released inline config and its canonical replacement describe the
    // same vector space and must reproduce the same stored identity bytes.
    const old_index = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","dimension":16,"field":"body","embedder":{"provider":"cohere","model":"embed-v4.0","query_input_type":"search_query","document_input_type":"search_document"}}
    , .{});
    defer old_index.deinit();
    const new_index = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","dimension":16,"field":"body","embedder":{"provider":"cohere","model":"embed-v4.0","retrieval":{"query_input_type":"search_query","document_input_type":"search_document"}}}
    , .{});
    defer new_index.deinit();
    const old_identity = try embeddingSemanticProducerJsonAlloc(std.testing.allocator, old_index.value);
    defer std.testing.allocator.free(old_identity);
    const new_identity = try embeddingSemanticProducerJsonAlloc(std.testing.allocator, new_index.value);
    defer std.testing.allocator.free(new_identity);
    try std.testing.expect(std.mem.indexOf(u8, old_identity, "\"query_input_type\":\"search_query\"") != null);
    try std.testing.expectEqualStrings(old_identity, new_identity);

    var antfly_parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"provider":"antfly","model":"Qwen/Qwen3-Embedding-0.6B-GGUF","retrieval":{"query_instruction":"retrieve passages"}}
    , .{});
    defer antfly_parsed.deinit();
    var antfly_config = try parseEmbedderConfigFromValue(std.testing.allocator, antfly_parsed.value);
    defer antfly_config.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings("retrieve passages", antfly_config.query_instruction);
}

test "managed embeddings derive provider task types from query and document operations" {
    try testEmbeddingTaskRouting();
}

fn embedBatchWithEntryForTask(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    texts: []const []const u8,
    dims: u32,
    task_type: EmbeddingTaskType,
) ![]const []const f32 {
    return embedTextWindow(alloc, entry, texts, dims, task_type) catch |err| {
        if (err != error.InferenceDiscoveryTooManyItems or texts.len <= 1 or
            !isAntflyProvider(entry.provider) or entry.antfly_provider != null) return err;
        return embedSmallerTextWindows(alloc, entry, texts, dims, task_type);
    };
}

fn embedTextWindow(alloc: std.mem.Allocator, entry: *const ManagedEmbeddingEntry, texts: []const []const u8, dims: u32, task_type: EmbeddingTaskType) ![]const []const f32 {
    return withQueryEmbeddingRetry([]const []const f32, alloc, entry, embedBatchWithEntryForTaskOnce, .{ texts, dims, task_type }, task_type, textWindowPlacement(texts.len));
}

fn textWindowPlacement(count: usize) remote_capabilities.DiscoveryShape {
    return .{ .items = @max(count, 1), .modalities = .{ .text = true }, .output_tokens = 0 };
}

fn sameTextWindowContract(prior: remote_capabilities.CapabilityLease, current: remote_capabilities.CapabilityLease) bool {
    const old_caps = prior.capabilities;
    const new_caps = current.capabilities;
    const old_model = if (old_caps) |caps| caps.model_revision else null;
    const new_model = if (new_caps) |caps| caps.model_revision else null;
    if (!std.meta.eql(old_model, new_model)) return false;
    if (!std.meta.eql(if (old_caps) |c| c.observed_model_revision else null, if (new_caps) |c| c.observed_model_revision else null)) return false;
    if (old_model != null and old_caps.?.model_revision_pinning and new_caps.?.model_revision_pinning) {
        return old_caps.?.output == new_caps.?.output and
            old_caps.?.result_cardinality == new_caps.?.result_cardinality and
            std.meta.eql(old_caps.?.dense_output, new_caps.?.dense_output);
    }
    if (prior.descriptor_revision) |expected| {
        const actual = current.descriptor_revision orelse return false;
        return std.mem.eql(u8, expected.slice(), actual.slice());
    }
    return current.descriptor_revision == null;
}

test "split text windows compare pinned output identity across placement contracts" {
    const prior: remote_capabilities.CapabilityLease = .{
        .descriptor_revision = try remote_capabilities.CapabilityRevision.init("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        .capabilities = .{
            .task = .embed,
            .input_modalities = .{ .text = true },
            .input_granularity = .chunk,
            .output = .embedding,
            .model_revision = @splat(1),
            .model_revision_pinning = true,
            .dense_output = .{ .native_dimensions = 3, .minimum_dimensions = 3 },
        },
    };
    var current = prior;
    current.descriptor_revision = try remote_capabilities.CapabilityRevision.init("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
    current.capabilities.?.numeric_responses_v1 = true;
    try std.testing.expect(sameTextWindowContract(prior, current));
    current.capabilities.?.dense_output.?.native_dimensions = 4;
    try std.testing.expect(!sameTextWindowContract(prior, current));
    current.capabilities = prior.capabilities;
    current.capabilities.?.model_revision = @splat(2);
    try std.testing.expect(!sameTextWindowContract(prior, current));
    current.capabilities = prior.capabilities;
    current.capabilities.?.model_revision_pinning = false;
    try std.testing.expect(!sameTextWindowContract(prior, current));
}

fn embedSmallerTextWindows(alloc: std.mem.Allocator, entry: *const ManagedEmbeddingEntry, texts: []const []const u8, dims: u32, task_type: EmbeddingTaskType) ![]const []const f32 {
    var bounded = entry.requestOverlay(alloc);
    defer bounded.auth_header_cache.deinit(alloc);
    bounded.deadline_ns = embeddingOperationDeadline(entry);
    if (task_type == .retrieval_query and entry.planned_embedding_lease == null) bounded.remote_query_workload = true;

    var witness = entry.planned_embedding_lease;
    var limit = texts.len / 2;
    const results = try alloc.alloc([]const f32, texts.len);
    var filled: usize = 0;
    errdefer {
        for (results[0..filled]) |vector| alloc.free(vector);
        alloc.free(results);
    }
    var placement_refreshes: usize = 0;
    while (filled < texts.len) {
        const count = @min(limit, texts.len - filled);
        bounded.planned_embedding_lease = null;
        const placement = (prepareRemoteQueryEmbedding(alloc, &bounded, textWindowPlacement(count)) catch |err| {
            if (err != error.InferenceDiscoveryTooManyItems or count <= 1) return err;
            limit = count / 2;
            continue;
        }) orelse return error.InferenceCapabilitiesUnavailable;
        if (witness) |prior| {
            if (!sameTextWindowContract(prior, placement))
                return error.InferenceCapabilitiesStale;
        } else witness = placement;
        bounded.planned_embedding_lease = placement;
        const vectors = embedTextWindow(alloc, &bounded, texts[filled..][0..count], dims, task_type) catch |err| {
            if (err != error.InferenceCapabilitiesStale or placement_refreshes >= 3) return err;
            placement_refreshes += 1;
            try ensureEntryDeadline(&bounded);
            continue;
        };
        placement_refreshes = 0;
        if (vectors.len != count) {
            db_embedder.freeDenseEmbeddingBatch(alloc, vectors);
            return error.InvalidEmbeddingResponse;
        }
        @memcpy(results[filled..][0..count], vectors);
        filled += count;
        alloc.free(vectors);
    }
    return results;
}

// Request-ID sampling keeps all stages of a sampled search correlatable.
fn logRemoteQueryEmbeddingStage(entry: *const ManagedEmbeddingEntry, stage: []const u8, started_ns: u64, attempts: usize, failure: ?anyerror) void {
    const took_ms = (monotonicNowNs() -| started_ns) / std.time.ns_per_ms;
    const outcome = if (failure) |err| @errorName(err) else "ok";
    const fmt = "remote query embedding stage={s} model={s} request_id={s} took_ms={d} attempts={d} outcome={s}";
    const args = .{ stage, entry.model, entry.request_id, took_ms, attempts, outcome };
    if (entry.request_id.len != 0 and std.hash.Wyhash.hash(0, entry.request_id) % 128 == 0) {
        std.log.info(fmt, args);
    } else {
        std.log.debug(fmt, args);
    }
}

// A query retry budget covers inference, not scale-from-zero preparation.
// Reuse the normal capability cache before establishing the default query clock.
fn prepareRemoteQueryEmbedding(alloc: std.mem.Allocator, entry: *const ManagedEmbeddingEntry, shape: ?remote_capabilities.DiscoveryShape) !?remote_capabilities.CapabilityLease {
    if (!isAntflyProvider(entry.provider) or entry.antfly_provider != null or entry.planned_embedding_lease != null) return null;
    var fallback_http: ?httpx.Client = null;
    defer if (fallback_http) |*client| client.deinit();
    const http = try entry.httpClient(alloc, &fallback_http);
    var auth: ?[]u8 = null;
    defer if (auth) |value| alloc.free(value);
    if (entry.api_key) |*key| auth = try optionalBearerAuthHeaderOwned(@constCast(entry), alloc, key);
    var storage: [4][2][]const u8 = undefined;
    const headers = remoteEmbeddingHeaders(entry, auth, &storage);
    var placement: remote_capabilities.DiscoveryHeaders = .{};
    const discovery_headers = if (shape) |value|
        try placement.withShape(headers, value)
    else
        headers;
    const started = monotonicNowNs();
    var failure: ?anyerror = null;
    defer logRemoteQueryEmbeddingStage(entry, "discovery", started, 1, failure);
    var lease = discoverRemoteEmbeddingLease(entry, http, discovery_headers) catch |err| {
        failure = err;
        return err;
    };
    lease.scope_digest = remote_capabilities.scopeDigest(alloc, entry.base_url, entry.model, .embed, discovery_headers) catch |err| {
        failure = err;
        return err;
    };
    return lease;
}

fn withQueryEmbeddingRetry(comptime Result: type, alloc: std.mem.Allocator, entry: *const ManagedEmbeddingEntry, comptime invoke: anytype, args: anytype, task_type: EmbeddingTaskType, shape: ?remote_capabilities.DiscoveryShape) !Result {
    if (task_type != .retrieval_query) return @call(.auto, invoke, .{ alloc, entry } ++ args);
    // A foreground query shares inference capacity with backfill. Keep one
    // deadline across retries, and yield the executor during bounded waits.
    const remote = isAntflyProvider(entry.provider) and entry.antfly_provider == null;
    var bounded = entry.requestOverlay(alloc);
    defer bounded.auth_header_cache.deinit(alloc);
    // A caller-owned plan carries its original routing scope.
    bounded.remote_query_workload = remote and (entry.remote_query_workload or entry.planned_embedding_lease == null);
    if (try prepareRemoteQueryEmbedding(alloc, &bounded, shape)) |lease| bounded.planned_embedding_lease = lease;
    const deadline = embeddingOperationDeadline(entry);
    bounded.deadline_ns = deadline;
    const started = monotonicNowNs();
    var attempts: usize = 0;
    var retry_after_ms: u64 = 0;
    var upstream_retry_not_before: u64 = 0;
    bounded.retry_after_ms = &retry_after_ms;
    bounded.retry_not_before_ns = &upstream_retry_not_before;
    var failure: ?anyerror = null;
    defer {
        if (remote) logRemoteQueryEmbeddingStage(entry, "inference", started, attempts, failure);
        if (entry.retry_not_before_ns) |hint| hint.* = if (failure != null) upstream_retry_not_before else 0;
    }
    while (true) {
        ensureEntryDeadline(&bounded) catch |err| {
            failure = err;
            return err;
        };
        attempts += 1;
        retry_after_ms = 0;
        upstream_retry_not_before = 0;
        const result = @call(.auto, invoke, .{ alloc, &bounded } ++ args) catch |err| {
            const admission_refused = err == error.EmbedAdmissionRefused or err == error.QueueFull or err == error.InferenceCapacityUnavailable;
            if (retry_after_ms != 0)
                upstream_retry_not_before = @max(upstream_retry_not_before, monotonicNowNs() +| (retry_after_ms *| std.time.ns_per_ms));
            const stale = err == error.InferenceCapabilitiesStale and entry.planned_embedding_lease == null;
            // A socket read failure underneath TLS can lose an embedding
            // response. Recompute under the query's existing deadline.
            const transient = err == error.EmbedTransientFailure or err == error.TlsTransportReadFailed or
                (err == error.EmbedRateLimited and retry_after_ms != 0);
            if ((!admission_refused and !stale and !transient) or attempts >= 4) {
                failure = err;
                return if (admission_refused) error.EmbedTransientFailure else err;
            }
            std.log.debug("query embedding retry model={s} request_id={s} attempt={d} err={s}", .{
                entry.model, entry.request_id, attempts, @errorName(err),
            });
            if (stale) {
                bounded.planned_embedding_lease = null;
            } else {
                const waited = waitQueryEmbeddingRetry(&bounded, deadline, attempts, retry_after_ms) catch |wait_err| {
                    failure = wait_err;
                    return wait_err;
                };
                if (!waited) {
                    failure = err;
                    return if (admission_refused) error.EmbedTransientFailure else err;
                }
            }
            continue;
        };
        return result;
    }
}

fn waitQueryEmbeddingRetry(entry: *const ManagedEmbeddingEntry, deadline: u64, attempts: usize, retry_after_ms: u64) !bool {
    try ensureEntryDeadline(entry);
    const io = embeddingIo(entry);
    var random: [2]u8 = undefined;
    io.random(&random);
    const backoff_ms = @as(u64, 250) << @as(u6, @intCast(@min(attempts - 1, 3)));
    const jitter_ms = std.mem.readInt(u16, &random, .little) % (backoff_ms + 1);
    const wait_ms = if (retry_after_ms != 0) retry_after_ms +| jitter_ms else backoff_ms + jitter_ms;
    const wake = monotonicNowNs() +| (wait_ms *| std.time.ns_per_ms);
    if (wake >= deadline) return false;
    while (monotonicNowNs() < wake) {
        try ensureEntryDeadline(entry);
        const remaining = wake -| monotonicNowNs();
        embeddingIo(entry).sleep(.fromNanoseconds(@intCast(@min(remaining, 50 * std.time.ns_per_ms))), .awake) catch return error.Cancelled;
    }
    try ensureEntryDeadline(entry);
    return true;
}

fn embedBatchWithEntryForTaskOnce(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    texts: []const []const u8,
    dims: u32,
    task_type: EmbeddingTaskType,
) ![]const []const f32 {
    const trace_batch = entry.provider == .antfly and entry.antfly_provider != null and
        getenv("ANTFLY_EMBED_TRACE_DIR") != null and traced_local_batches.fetchAdd(1, .monotonic) < 64;
    const trace_started = if (trace_batch) monotonicNowNs() else 0;
    var provider_started: u64 = 0;
    var provider_finished: u64 = 0;
    var trace_success = false;
    defer if (trace_batch) {
        const finished = monotonicNowNs();
        std.log.info("managed embed trace items={d} started_ns={d} provider_started_ns={d} provider_finished_ns={d} total_ns={d} pacer_context_ns={d} success={}", .{
            texts.len,                 trace_started,                                                                              provider_started, provider_finished,
            finished -| trace_started, if (provider_started > 0) provider_started -| trace_started else finished -| trace_started, trace_success,
        });
    };
    try embeddingRequestContext(entry, task_type).request.updateDetail(
        if (entry.provider == .antfly) .loading_model else .executing,
        0,
        1,
        entry.model,
        @tagName(entry.provider),
    );
    switch (entry.provider) {
        .cloudflare => return try embedBatchWithOpenAiCompatiblePacedChunks(alloc, entry, texts, dims, task_type),
        .openai, .openrouter, .ollama => {
            if (entry.requests_per_minute > 0 and texts.len > entry.burst) {
                return try embedBatchWithOpenAiCompatiblePacedChunks(alloc, entry, texts, dims, task_type);
            }
            return try embedBatchWithOpenAiCompatible(alloc, entry, texts, dims, task_type);
        },
        .bedrock => {
            return try embedBatchWithBedrock(alloc, entry, texts, dims, task_type);
        },
        .cohere => return try embedBatchWithCohere(alloc, entry, texts, dims, task_type),
        .gemini => return try embedBatchWithGemini(alloc, entry, texts, dims, task_type),
        .vertex => return try embedBatchWithVertex(alloc, entry, texts, dims, task_type),
        .antfly => {
            if (entry.antfly_provider) |local| {
                try checkEntryDispatchDeadline(entry);
                const context = embeddingRequestContext(entry, task_type);
                try context.check();
                if ((task_type == .clustering or task_type == .classification) and local.embed_dense_texts_with_context == null) return error.UnsupportedEmbeddingTaskType;
                if ((context.model_identity != null or context.model_revision != null) and local.embed_dense_texts_with_context == null) return error.InvalidEmbeddingIdentity;
                if (trace_batch) provider_started = monotonicNowNs();
                const vectors = try (if (local.embed_dense_texts_with_context) |embed_with_context|
                    entry.callLocalEmbedding("embed_dense_texts_with_context", local.boundary_dispatch, embed_with_context, .{ local.ptr, alloc, entry.model, texts, context })
                else
                    entry.callLocalEmbedding("embed_dense_texts", local.boundary_dispatch, local.embed_dense_texts, .{ local.ptr, alloc, entry.model, texts }));
                if (trace_batch) provider_finished = monotonicNowNs();
                errdefer db_embedder.freeDenseEmbeddingBatch(alloc, vectors);
                // The errdefer is the sole owner of failure cleanup. Native
                // kernels may return successfully after lifecycle cancellation;
                // manually freeing here as well would double-release their
                // allocator-owned result while unwinding the cancellation.
                try context.check();
                try validateDenseBatch(vectors, texts.len, dims);
                trace_success = true;
                return vectors;
            }
            try checkEntryDispatchDeadline(entry);
            var fallback_http: ?httpx.Client = null;
            defer if (fallback_http) |*client| client.deinit();
            const http = try entry.httpClient(alloc, &fallback_http);

            var provider = antfly_provider_mod.Provider.init(alloc, http, entry.base_url);
            defer provider.deinit();
            provider.attempt_observer = embeddingAttemptObserver(entry);
            provider.setRequestCancellation(entry.cancellation);
            try provider.setSourceTable(entry.source_table);
            var auth_header_owned: ?[]u8 = null;
            defer if (auth_header_owned) |value| alloc.free(value);
            if (entry.api_key) |*api_key_ref| {
                if (try optionalBearerAuthHeaderOwned(@constCast(entry), alloc, api_key_ref)) |auth_header| {
                    auth_header_owned = auth_header;
                    try provider.setAuthorizationHeader(auth_header);
                }
            }
            var capability_header_storage: [4][2][]const u8 = undefined;
            const capability_headers = remoteEmbeddingHeaders(entry, auth_header_owned, &capability_header_storage);
            var placement: remote_capabilities.DiscoveryHeaders = .{};
            const placement_headers = try embeddingPlacementHeaders(&placement, capability_headers, texts.len, false);
            const lease = try bindRemoteEmbeddingLease(
                entry,
                http,
                &provider,
                capability_headers,
                placement_headers,
                try textEmbeddingInvocationShape(texts),
            );
            const operation_deadline_ns = embeddingOperationDeadline(entry);
            try applyAntflyEmbeddingRequestControls(entry, &provider, operation_deadline_ns);

            var result = provider.embedWithTask(
                alloc,
                entry.model,
                texts,
                task_type.canonical(),
                effectiveInstruction(entry, task_type),
            ) catch |err| {
                if (err == error.InferenceCapabilitiesStale)
                    try invalidateRemoteEmbeddingLease(entry, placement_headers, lease);
                return err;
            };
            errdefer result.deinit();
            try validateDenseBatch(result.vectors, texts.len, dims);
            return try adoptDenseBatchResult(alloc, &result);
        },
    }
}

fn embeddingHttpCancellation(entry: *const ManagedEmbeddingEntry) ?httpx.CancellationToken {
    return if (entry.cancellation) |token|
        httpx.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn)
    else
        null;
}

fn effectiveProviderTaskType(entry: *const ManagedEmbeddingEntry, task_type: EmbeddingTaskType) []const u8 {
    const role_override = switch (task_type) {
        .retrieval_query => entry.query_input_type,
        .retrieval_document => entry.document_input_type,
        .clustering, .classification => "",
    };
    return if (role_override.len > 0) role_override else task_type.canonical();
}

fn embedBatchWithGemini(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    texts: []const []const u8,
    dims: u32,
    task_type: EmbeddingTaskType,
) ![]const []const f32 {
    try checkEntryDispatchDeadline(entry);
    var fallback_http: ?httpx.Client = null;
    defer if (fallback_http) |*client| client.deinit();
    const http = try entry.httpClient(alloc, &fallback_http);
    const api_key_ref = if (entry.api_key) |*value| value else return error.MissingEmbeddingApiKey;
    const api_key = (try api_key_ref.resolveOwned(alloc, entry.secret_store)) orelse return error.MissingEmbeddingApiKey;
    defer alloc.free(api_key);
    var provider = try vertex_provider.GeminiProvider.init(alloc, http, .{
        .base_url = entry.base_url,
        .api_key = api_key,
    });
    defer provider.deinit();
    provider.attempt_observer = embeddingAttemptObserver(entry);
    var result = try provider.embedText(alloc, entry.model, texts, .{
        .task_type = effectiveProviderTaskType(entry, task_type),
        .request_format = entry.google_request_format,
        .task_encoding = entry.google_task_encoding,
        .batch_size = entry.google_batch_size,
        .dimensions = if (dims > 0) dims else null,
        .timeout_ms = if (entry.bounded_http_request) try embeddingRemainingTimeoutMs(embeddingOperationDeadline(entry)) else null,
        .cancellation = embeddingHttpCancellation(entry),
    });
    errdefer result.deinit();
    try validateDenseBatch(result.vectors, texts.len, dims);
    return try adoptDenseBatchResult(alloc, &result);
}

fn embedBatchWithVertex(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    texts: []const []const u8,
    dims: u32,
    task_type: EmbeddingTaskType,
) ![]const []const f32 {
    if (texts.len == 0) return error.EmptyEmbeddingResponse;
    const auth_control = @import("antfly_google").RequestControl{
        .deadline_ns = embeddingOperationDeadline(entry),
        .cancellation = embeddingHttpCancellation(entry),
    };
    try auth_control.check();
    var fallback_http: ?httpx.Client = null;
    defer if (fallback_http) |*client| client.deinit();
    const http = try entry.httpClient(alloc, &fallback_http);
    const bearer = if (entry.api_key) |*key| try key.resolveOwned(alloc, entry.secret_store) else null;
    defer if (bearer) |value| alloc.free(value);
    const token_source = if (bearer != null) null else if (entry.google_credentials) |manager|
        manager.tokenSourceWithControl(
            if (entry.credentials_path.len > 0) entry.credentials_path else null,
            vertex_provider.vertex_auth_scope,
            auth_control,
        ) catch |err| switch (err) {
            error.OutOfMemory, error.Cancelled, error.Timeout => return err,
            else => return error.MissingVertexCredentials,
        }
    else
        null;
    var provider = try vertex_provider.Provider.init(alloc, http, .{
        .base_url = entry.base_url,
        .project_id = if (entry.project_id.len > 0) entry.project_id else null,
        .location = entry.location,
        .credentials_path = if (entry.credentials_path.len > 0) entry.credentials_path else null,
        .token_source = token_source,
        .bearer_token = bearer,
        .request_control = auth_control,
    });
    defer provider.deinit();
    provider.attempt_observer = embeddingAttemptObserver(entry);

    var out = std.ArrayListUnmanaged([]const f32).empty;
    errdefer {
        for (out.items) |vector| alloc.free(vector);
        out.deinit(alloc);
    }

    const max_batch = vertex_provider.maxEmbeddingBatchSize(entry.google_request_format, entry.model, entry.google_batch_size);
    var offset: usize = 0;
    while (offset < texts.len) {
        const end = cappedEmbeddingBatchEnd(offset, texts.len, max_batch);
        try checkEntryDispatchDeadline(entry);
        var result = try provider.embedTextRequest(alloc, entry.model, texts[offset..end], .{
            .task_type = effectiveProviderTaskType(entry, task_type),
            .request_format = entry.google_request_format,
            .task_encoding = entry.google_task_encoding,
            .batch_size = entry.google_batch_size,
            .dimensions = if (dims > 0) dims else null,
            .timeout_ms = if (entry.bounded_http_request) try embeddingRemainingTimeoutMs(embeddingOperationDeadline(entry)) else null,
            .cancellation = embeddingHttpCancellation(entry),
        });
        errdefer result.deinit();
        try validateDenseBatch(result.vectors, end - offset, dims);
        try out.ensureUnusedCapacity(alloc, result.vectors.len);
        const vectors = try adoptDenseBatchResult(alloc, &result);
        for (vectors) |vector| out.appendAssumeCapacity(vector);
        alloc.free(vectors);
        offset = end;
    }
    return try out.toOwnedSlice(alloc);
}

fn embedBatchWithCohere(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    texts: []const []const u8,
    dims: u32,
    task_type: EmbeddingTaskType,
) ![]const []const f32 {
    var out = std.ArrayListUnmanaged([]const f32).empty;
    errdefer {
        for (out.items) |vector| alloc.free(vector);
        out.deinit(alloc);
    }

    var offset: usize = 0;
    while (offset < texts.len) {
        const end = cappedEmbeddingBatchEnd(
            offset,
            texts.len,
            provider_defaults.cohere_max_embedding_batch_size,
        );
        const vectors = try embedBatchWithCohereRequest(alloc, entry, texts[offset..end], dims, task_type);
        errdefer db_embedder.freeDenseEmbeddingBatch(alloc, vectors);
        try out.ensureUnusedCapacity(alloc, vectors.len);
        for (vectors) |vector| out.appendAssumeCapacity(vector);
        alloc.free(vectors);
        offset = end;
    }
    return try out.toOwnedSlice(alloc);
}

fn embedBatchWithCohereRequest(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    texts: []const []const u8,
    dims: u32,
    task_type: EmbeddingTaskType,
) ![]const []const f32 {
    const Request = struct {
        model: []const u8,
        texts: []const []const u8,
        input_type: []const u8,
        embedding_types: []const []const u8 = &.{"float"},
        output_dimension: ?u32 = null,
        truncate: ?[]const u8 = null,
    };
    const Response = struct {
        embeddings: struct { float: []const []const f32 = &.{} },
    };
    const body = try std.json.Stringify.valueAlloc(alloc, Request{
        .model = entry.model,
        .texts = texts,
        .input_type = effectiveInputType(entry, task_type),
        .output_dimension = if (dims > 0 and std.mem.indexOf(u8, entry.model, "v4") != null) dims else null,
        .truncate = if (entry.truncate.len > 0) entry.truncate else null,
    }, .{ .emit_null_optional_fields = false });
    defer alloc.free(body);
    const url = try std.fmt.allocPrint(alloc, "{s}/embed", .{entry.base_url});
    defer alloc.free(url);
    const api_key_ref = if (entry.api_key) |*value| value else return error.MissingEmbeddingApiKey;
    const auth_header = (try optionalBearerAuthHeaderOwned(@constCast(entry), alloc, api_key_ref)) orelse
        return error.MissingEmbeddingApiKey;
    defer alloc.free(auth_header);
    const headers = [_][2][]const u8{
        .{ "content-type", "application/json" },
        .{ "authorization", auth_header },
    };
    try checkEntryDispatchDeadline(entry);
    var fallback_http: ?httpx.Client = null;
    defer if (fallback_http) |*client| client.deinit();
    const client = try entry.httpClient(alloc, &fallback_http);
    var response = try client.post(url, .{
        .follow_redirects = false,
        .attempt_observer = embeddingAttemptObserver(entry),
        .json = body,
        .headers = &headers,
        .cancellation = embeddingHttpCancellation(entry),
    });
    defer response.deinit();
    if (!response.ok()) return mapEmbedStatus(response.status.code);
    var parsed = try record_reader.parseFromSlice(Response, alloc, response.body orelse return error.EmptyEmbeddingResponse, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    try validateDenseBatch(parsed.value.embeddings.float, texts.len, dims);
    const vectors = try alloc.alloc([]const f32, texts.len);
    var initialized: usize = 0;
    errdefer {
        for (vectors[0..initialized]) |vector| alloc.free(vector);
        alloc.free(vectors);
    }
    for (parsed.value.embeddings.float, 0..) |vector, i| {
        vectors[i] = try alloc.dupe(f32, vector);
        initialized += 1;
    }
    return vectors;
}

fn embedBatchWithBedrock(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    texts: []const []const u8,
    dims: u32,
    task_type: EmbeddingTaskType,
) ![]const []const f32 {
    const max_batch = bedrock_provider.maxBatchSizeForFormat(entry.bedrock_request_format);
    var out = std.ArrayListUnmanaged([]const f32).empty;
    errdefer {
        for (out.items) |vector| alloc.free(vector);
        out.deinit(alloc);
    }

    var offset: usize = 0;
    while (offset < texts.len) {
        const end = @min(texts.len, offset + max_batch);
        const vectors = try embedBatchWithBedrockRequest(alloc, entry, texts[offset..end], dims, task_type);
        errdefer db_embedder.freeDenseEmbeddingBatch(alloc, vectors);
        try out.ensureUnusedCapacity(alloc, vectors.len);
        for (vectors) |vector| out.appendAssumeCapacity(vector);
        alloc.free(vectors);
        offset = end;
    }
    return try out.toOwnedSlice(alloc);
}

fn embedBatchWithBedrockRequest(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    texts: []const []const u8,
    dims: u32,
    task_type: EmbeddingTaskType,
) ![]const []const f32 {
    try checkEntryDispatchDeadline(entry);
    var fallback_http: ?httpx.Client = null;
    defer if (fallback_http) |*client| client.deinit();
    const http = try entry.httpClient(alloc, &fallback_http);
    const bearer = if (entry.api_key) |*key| try key.resolveOwned(alloc, entry.secret_store) else null;
    defer if (bearer) |value| alloc.free(value);
    var provider = bedrock_provider.Provider.initWithCredentialCache(alloc, http, .{
        .embedding_bearer_token = bearer,
        .region = entry.region,
        .endpoint = entry.base_url,
        .request_format = entry.bedrock_request_format,
        .attempt_observer = embeddingAttemptObserver(entry),
        .input_type = effectiveInputType(entry, task_type),
        .truncate = entry.truncate,
        .dimension = dims,
        .cancellation = entry.cancellation,
        .timeout_ms = try embeddingRemainingTimeoutMs(embeddingOperationDeadline(entry)),
    }, entry.bedrock_credentials orelse return error.MissingBedrockCredentialCache);
    defer provider.deinit();
    var result = try provider.embedText(alloc, entry.model, texts);
    errdefer result.deinit();
    try validateDenseBatch(result.vectors, texts.len, dims);
    return try adoptDenseBatchResult(alloc, &result);
}

/// Keep the planned callback within a single paced provider request.
fn openAiCompatiblePacedBatchLimit(entry: *const ManagedEmbeddingEntry) ?usize {
    const burst = @max(@as(usize, 1), @as(usize, @intCast(entry.burst)));
    return switch (entry.provider) {
        .cloudflare => if (entry.requests_per_minute > 0) @min(100, burst) else 100,
        .openai, .openrouter, .ollama => if (entry.requests_per_minute > 0) burst else null,
        else => null,
    };
}

fn embedBatchWithOpenAiCompatiblePacedChunks(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    texts: []const []const u8,
    dims: u32,
    task_type: EmbeddingTaskType,
) ![]const []const f32 {
    const chunk_size = openAiCompatiblePacedBatchLimit(entry) orelse unreachable;
    var out = std.ArrayListUnmanaged([]const f32).empty;
    errdefer {
        for (out.items) |vector| alloc.free(vector);
        out.deinit(alloc);
    }

    var offset: usize = 0;
    while (offset < texts.len) {
        const end = @min(texts.len, offset + chunk_size);
        const vectors = try embedBatchWithOpenAiCompatible(alloc, entry, texts[offset..end], dims, task_type);
        errdefer db_embedder.freeDenseEmbeddingBatch(alloc, vectors);
        try out.ensureUnusedCapacity(alloc, vectors.len);
        for (vectors) |vector| out.appendAssumeCapacity(vector);
        alloc.free(vectors);
        offset = end;
    }
    return try out.toOwnedSlice(alloc);
}

fn embedBatchWithOpenAiCompatible(
    alloc: std.mem.Allocator,
    entry: *const ManagedEmbeddingEntry,
    texts: []const []const u8,
    dims: u32,
    task_type: EmbeddingTaskType,
) ![]const []const f32 {
    _ = task_type;
    const Request = openai_api.types.CreateEmbeddingRequest;
    const Response = struct {
        data: []const struct {
            embedding: []const f32,
            index: ?usize = null,
        },
    };

    var input_array = std.json.Array.init(alloc);
    defer input_array.deinit();
    for (texts) |text| try input_array.append(.{ .string = text });

    const url = try std.fmt.allocPrint(alloc, "{s}/embeddings", .{entry.base_url});
    defer alloc.free(url);
    const json_body = try httpx.json.Json.stringify(alloc, Request{
        .model = .{ .string = entry.model },
        .input = .{ .array = input_array },
        .dimensions = if (entry.provider != .cloudflare and dims > 0) dims else null,
    });
    defer alloc.free(json_body);

    const auth_header = if (entry.api_key) |*api_key_ref|
        try optionalBearerAuthHeaderOwned(@constCast(entry), alloc, api_key_ref)
    else
        null;
    defer if (auth_header) |value| alloc.free(value);

    var headers_buf: [3][2][]const u8 = undefined;
    headers_buf[0] = .{ "content-type", "application/json" };
    var header_count: usize = if (auth_header != null) 2 else 1;
    if (auth_header) |value| {
        headers_buf[1] = .{ "authorization", value };
    }

    if (entry.gateway_id) |id| {
        headers_buf[header_count] = .{ "cf-aig-gateway-id", id };
        header_count += 1;
    }
    try checkEntryDispatchDeadline(entry);

    var fallback_http: ?httpx.Client = null;
    defer if (fallback_http) |*client| client.deinit();
    const client = try entry.httpClient(alloc, &fallback_http);

    var response = try client.post(url, .{
        .follow_redirects = false,
        .attempt_observer = embeddingAttemptObserver(entry),
        .json = json_body,
        .headers = headers_buf[0..header_count],
        .timeout_ms = try embeddingRemainingTimeoutMs(embeddingOperationDeadline(entry)),
        .cancellation = if (entry.cancellation) |token|
            httpx.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn)
        else
            null,
    });
    defer response.deinit();
    if (!response.ok()) return mapEmbedStatus(response.status.code);
    const response_body = response.body orelse return error.EmptyEmbeddingResponse;

    var parsed = record_reader.parseFromSlice(Response, alloc, response_body, .{ .ignore_unknown_fields = true }) catch |err| return err;
    defer parsed.deinit();

    if (parsed.value.data.len == 0) return error.EmptyEmbeddingResponse;
    if (parsed.value.data.len != texts.len) return error.InvalidEmbeddingResponse;

    const vectors = try alloc.alloc([]const f32, parsed.value.data.len);
    @memset(vectors, &.{});
    errdefer {
        for (vectors) |vector| if (vector.len > 0) alloc.free(vector);
        alloc.free(vectors);
    }
    for (parsed.value.data, 0..) |item, i| {
        const index = item.index orelse if (entry.provider == .cloudflare) return error.InvalidEmbeddingResponse else i;
        if (index >= vectors.len or vectors[index].len != 0) return error.InvalidEmbeddingResponse;
        try validateDenseVector(item.embedding, dims);
        vectors[index] = try alloc.dupe(f32, item.embedding);
    }
    return vectors;
}

fn optionalBearerAuthHeaderOwned(
    entry: *ManagedEmbeddingEntry,
    alloc: std.mem.Allocator,
    api_key_ref: *const common_secrets.SecretValue,
) !?[]u8 {
    return entry.auth_header_cache.getOwned(entry.alloc, alloc, api_key_ref, entry.secret_store) catch |err| switch (err) {
        error.SecretNotFound => switch (api_key_ref.*) {
            .env_var, .provider_default => return null,
            else => return err,
        },
        else => return err,
    };
}

fn mapEmbedStatus(status: u16) anyerror {
    return switch (status) {
        401, 403 => error.InferenceEndpointAccessDenied,
        429 => error.EmbedRateLimited,
        408,
        502,
        503,
        504,
        => error.EmbedTransientFailure,
        else => if (status >= 500 and status < 600) error.EmbedTransientFailure else error.EmbedRequestFailed,
    };
}

fn cappedEmbeddingBatchEnd(offset: usize, total: usize, maximum: usize) usize {
    std.debug.assert(offset <= total);
    std.debug.assert(maximum > 0);
    return offset + @min(total - offset, maximum);
}

pub fn testCohereBatchLimit() !void {
    const maximum = provider_defaults.cohere_max_embedding_batch_size;
    try std.testing.expectEqual(@as(usize, 96), cappedEmbeddingBatchEnd(0, 97, maximum));
    try std.testing.expectEqual(@as(usize, 97), cappedEmbeddingBatchEnd(96, 97, maximum));
    try std.testing.expectEqual(@as(usize, 12), cappedEmbeddingBatchEnd(0, 12, maximum));
}

test "Cohere embedding batches respect the provider request limit" {
    try testCohereBatchLimit();
}

pub fn testVertexEmbeddingRequestPlanning() !void {
    try std.testing.expectEqual(
        @as(usize, 2),
        vertexEmbeddingRequestCount("gemini-embedding-001", 2),
    );
    try std.testing.expectEqual(
        @as(usize, 2),
        vertexEmbeddingRequestCount("text-embedding-005", 251),
    );
    try std.testing.expectEqual(
        @as(usize, 0),
        vertexEmbeddingRequestCount("gemini-embedding-001", 0),
    );
}

test "Vertex embedding request planning matches model-specific wire limits" {
    try testVertexEmbeddingRequestPlanning();
}

pub fn testManagedVertexCredentialManagerLifetime() !void {
    const indexes_json =
        \\{"semantic":{"type":"embeddings","field":"body","dimension":3072,"embedder":{"provider":"vertex","model":"gemini-embedding-001","project_id":"test-project","location":"us-central1"}}}
    ;
    var provider_runtime = ProviderRuntime.init(
        std.testing.allocator,
        std.Io.Threaded.global_single_threaded.io(),
    );
    defer provider_runtime.deinit();

    var first_request = try ManagedEmbedder.initFromIndexesJsonWithOptions(
        std.testing.allocator,
        indexes_json,
        .{ .provider_runtime = &provider_runtime },
    );
    defer first_request.deinit();
    var second_request = try ManagedEmbedder.initFromIndexesJsonWithOptions(
        std.testing.allocator,
        indexes_json,
        .{ .provider_runtime = &provider_runtime },
    );
    defer second_request.deinit();

    try std.testing.expect(first_request.owned_google_credentials == null);
    try std.testing.expect(second_request.owned_google_credentials == null);
    try std.testing.expect(first_request.owned_http_client == null);
    try std.testing.expect(second_request.owned_http_client == null);
    try std.testing.expect(first_request.entries[0].google_credentials == &provider_runtime.google_credentials);
    try std.testing.expect(second_request.entries[0].google_credentials == &provider_runtime.google_credentials);
    var first_fallback: ?httpx.Client = null;
    var second_fallback: ?httpx.Client = null;
    const first_client = try first_request.entries[0].httpClient(std.testing.allocator, &first_fallback);
    const second_client = try second_request.entries[0].httpClient(std.testing.allocator, &second_fallback);
    try std.testing.expect(first_client == second_client);
    try std.testing.expect(first_fallback == null);
    try std.testing.expect(second_fallback == null);
}

test "request-scoped managed Vertex embedders borrow the service credential manager" {
    try testManagedVertexCredentialManagerLifetime();
}

test "request-scoped managed Bedrock embedders borrow region-scoped credential caches" {
    const indexes_json =
        \\{"semantic":{"type":"embeddings","field":"body","dimension":1024,"embedder":{"provider":"bedrock","model":"cohere.embed-v4:0","request_format":"cohere_v4","region":"us-east-1"}}}
    ;
    var provider_runtime = ProviderRuntime.init(
        std.testing.allocator,
        std.Io.Threaded.global_single_threaded.io(),
    );
    defer provider_runtime.deinit();

    var first_request = try ManagedEmbedder.initFromIndexesJsonWithOptions(
        std.testing.allocator,
        indexes_json,
        .{ .provider_runtime = &provider_runtime },
    );
    defer first_request.deinit();
    var second_request = try ManagedEmbedder.initFromIndexesJsonWithOptions(
        std.testing.allocator,
        indexes_json,
        .{ .provider_runtime = &provider_runtime },
    );
    defer second_request.deinit();

    const east_cache = first_request.entries[0].bedrock_credentials.?;
    try std.testing.expect(east_cache == second_request.entries[0].bedrock_credentials.?);
    try std.testing.expect(!first_request.entries[0].owns_bedrock_credentials);
    try std.testing.expect(!second_request.entries[0].owns_bedrock_credentials);
    const west_cache = try provider_runtime.bedrock_credentials.cacheForRegion("us-west-2");
    try std.testing.expect(east_cache != west_cache);
}

test "standalone managed Bedrock embedders own their credential cache" {
    const indexes_json =
        \\{"semantic":{"type":"embeddings","field":"body","dimension":1024,"embedder":{"provider":"bedrock","model":"cohere.embed-v4:0","request_format":"cohere_v4","region":"us-east-1"}}}
    ;
    var embedder = try ManagedEmbedder.initFromIndexesJson(std.testing.allocator, indexes_json);
    defer embedder.deinit();

    try std.testing.expect(embedder.entries[0].bedrock_credentials != null);
    try std.testing.expect(embedder.entries[0].owns_bedrock_credentials);
}

fn vertexEmbeddingRequestCount(model: []const u8, input_count: usize) usize {
    if (input_count == 0) return 0;
    const maximum = provider_defaults.vertexMaxEmbeddingBatchSize(model);
    return input_count / maximum + @intFromBool(input_count % maximum != 0);
}

fn adoptDenseBatchResult(
    alloc: std.mem.Allocator,
    result: *inference_types.EmbedResult,
) ![]const []const f32 {
    const vectors = try alloc.alloc([]const f32, result.vectors.len);
    for (result.vectors, 0..) |vector, i| vectors[i] = vector;
    result.allocator.free(result.vectors);
    result.vectors = &.{};
    return vectors;
}

fn appendJsonString(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), value: []const u8) !void {
    const encoded = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(value, .{})});
    defer alloc.free(encoded);
    try out.appendSlice(alloc, encoded);
}

fn appendCoveragePolicyIfPresent(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    policy: ?indexes_openapi.DerivedCoveragePolicy,
) !void {
    const value = policy orelse return;
    try out.appendSlice(alloc, ",\"coverage_policy\":");
    try appendJsonString(alloc, out, @tagName(value));
}

fn appendPublicationPolicy(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    policy: indexes_openapi.IndexPublicationPolicy,
) !void {
    try out.appendSlice(alloc, ",\"publication_policy\":");
    try appendJsonString(alloc, out, @tagName(policy));
}

fn appendExecutionObjectIfPresent(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    root: std.json.ObjectMap,
) !void {
    const execution = root.get("execution") orelse return;
    if (execution != .object) return error.InvalidCreateTableRequest;
    // Reject unsupported namespaces and policy fields with the public domain
    // error before the generated parser can expose an incidental JSON error.
    try validateIndexExecutionObjectForCreateTable(execution);
    var parsed = try record_reader.parseFromValue(indexes_openapi.IndexExecutionConfig, alloc, execution, .{ .allocate = .alloc_always });
    defer parsed.deinit();
    const encoded = try std.json.Stringify.valueAlloc(alloc, execution, .{});
    defer alloc.free(encoded);
    try out.appendSlice(alloc, ",\"execution\":");
    try out.appendSlice(alloc, encoded);
}

fn validateIndexExecutionObjectForCreateTable(execution: std.json.Value) !void {
    if (execution != .object) return error.InvalidCreateTableRequest;
    var iter = execution.object.iterator();
    while (iter.next()) |entry| {
        if (!isCreateTableIndexExecutionNamespace(entry.key_ptr.*)) return error.InvalidCreateTableRequest;
        _ = enrichment_types.parseExecutionPolicyValue(entry.value_ptr.*) catch return error.InvalidCreateTableRequest;
    }
}

fn isCreateTableIndexExecutionNamespace(name: []const u8) bool {
    return std.mem.eql(u8, name, "chunking") or
        std.mem.eql(u8, name, "embedding");
}

fn stringifyManagedEmbedderConfigAlloc(
    alloc: std.mem.Allocator,
    cfg: embeddings_types.Config,
    raw_value: std.json.Value,
    semantic_producer_json: ?[]const u8,
    inference_api_url: ?[]const u8,
    inference_api_key: ?[]const u8,
) ![]u8 {
    const base_json = try embeddings_types.stringifyAlloc(alloc, cfg);
    defer alloc.free(base_json);

    const requests_per_minute = configObjectU32(raw_value, "requests_per_minute");
    const burst = configObjectU32(raw_value, "burst");
    // The node credential belongs to the node endpoint. Scope it by the
    // effective endpoint this index executes against: its durable
    // semantic_producer identity when present (an older index stays pinned to
    // the endpoint it was created with), otherwise its own URL. An index that
    // names another (possibly third-party) endpoint, or is pinned to a former
    // default, never inherits the current key.
    const default_inference_api_key = if (cfg.api_key == null and isAntflyProvider(try parseEmbedderProvider(cfg)) and
        try effectiveEndpointIsDefault(alloc, cfg, semantic_producer_json, inference_api_url))
        inference_api_key
    else
        null;
    if (requests_per_minute == null and burst == null and default_inference_api_key == null) return try alloc.dupe(u8, base_json);

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.appendSlice(alloc, base_json[0 .. base_json.len - 1]);
    if (default_inference_api_key) |api_key| {
        try out.appendSlice(alloc, ",\"api_key\":");
        try appendJsonString(alloc, &out, api_key);
    }
    if (requests_per_minute) |rpm| {
        try out.appendSlice(alloc, ",\"requests_per_minute\":");
        const rpm_json = try std.fmt.allocPrint(alloc, "{d}", .{rpm});
        defer alloc.free(rpm_json);
        try out.appendSlice(alloc, rpm_json);
    }
    if (burst) |burst_value| {
        try out.appendSlice(alloc, ",\"burst\":");
        const burst_json = try std.fmt.allocPrint(alloc, "{d}", .{burst_value});
        defer alloc.free(burst_json);
        try out.appendSlice(alloc, burst_json);
    }
    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

const TestLocalDenseProvider = struct {
    dimensions: u32,
    calls: usize = 0,
    sparse_calls: usize = 0,

    fn provider(self: *@This()) AntflyProvider {
        return .{
            .ptr = self,
            .embed_dense_texts = dense,
            .embed_sparse_texts = sparse,
            .owns_invocation_admission = true,
        };
    }

    fn dense(ptr: *anyopaque, alloc: std.mem.Allocator, _: []const u8, texts: []const []const u8) ![][]f32 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.calls += 1;
        const vectors = try alloc.alloc([]f32, texts.len);
        errdefer alloc.free(vectors);
        var initialized: usize = 0;
        errdefer {
            for (vectors[0..initialized]) |vector| alloc.free(vector);
        }
        for (texts, 0..) |_, i| {
            vectors[i] = try alloc.alloc(f32, self.dimensions);
            @memset(vectors[i], 0.25);
            initialized += 1;
        }
        return vectors;
    }

    fn sparse(ptr: *anyopaque, alloc: std.mem.Allocator, _: []const u8, texts: []const []const u8) ![]db_embedder.SparseEmbedding {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.sparse_calls += 1;
        const embeddings = try alloc.alloc(db_embedder.SparseEmbedding, texts.len);
        errdefer alloc.free(embeddings);
        var initialized: usize = 0;
        errdefer {
            for (embeddings[0..initialized]) |*embedding| embedding.deinit(alloc);
        }
        for (texts, 0..) |_, i| {
            embeddings[i] = .{
                .indices = try alloc.dupe(u32, &.{0}),
                .values = try alloc.dupe(f32, &.{1.0}),
            };
            initialized += 1;
        }
        return embeddings;
    }
};

test "managed embedder owned numeric lease executes without cache residency and rejects scope rotation" {
    const alloc = std.testing.allocator;
    const App = struct {
        calls: std.atomic.Value(usize) = .init(0),
        fn execute(ptr: *anyopaque, a: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.calls.fetchAdd(1, .monotonic);
            // Any accidental catalog discovery fails this regression.
            try std.testing.expectEqual(http_common.Method.POST, req.method);
            try std.testing.expectEqualStrings("owned-route", req.header(remote_capabilities.capability_token_header) orelse return error.MissingLease);
            try std.testing.expectEqualStrings(httpx.numeric_response.content_type, req.header("Accept") orelse return error.MissingAccept);
            const frame = try httpx.numeric_response.allocFrame(a, .dense, 1, 2);
            errdefer a.free(frame);
            try httpx.numeric_response.setValue(frame, 0, 0.25);
            try httpx.numeric_response.setValue(frame, 1, 0.75);
            return .{ .status = 200, .content_type = try a.dupe(u8, httpx.numeric_response.content_type), .body = frame };
        }
    };
    var app = App{};
    var listener = std_http_listener.StdHttpListener.init(alloc, .{}, .{ .ptr = &app, .vtable = &.{ .execute = App.execute } });
    defer listener.deinit();
    try listener.start();
    const url = try listener.baseUri(alloc);
    defer alloc.free(url);
    var cache = remote_capabilities.Cache.init(alloc, std.testing.io);
    defer cache.deinit();
    var entries = [_]ManagedEmbeddingEntry{.{
        .alloc = alloc,
        .index_name = @constCast("visual"),
        .provider = .antfly,
        .model = @constCast("clipclap"),
        .base_url = url,
        .dimensions = 2,
        .declared_inputs = .{ .text = true, .image = true },
        .io = std.testing.io,
        .shared_remote_capability_cache = &cache,
    }};
    var managed = ManagedEmbedder{ .alloc = alloc, .entries = &entries };
    var placement: remote_capabilities.DiscoveryHeaders = .{};
    const shaped_headers = try placement.withShape(&.{.{ "X-Antfly-Inference-Workload-Type", "write-heavy" }}, .{ .items = 1, .modalities = .{ .image = true }, .output_tokens = 0 });
    const lease = inference_work.CapabilityLease{
        .capabilities = .{
            .task = .embed,
            .input_modalities = .{ .image = true },
            .accepted_mime_types = .{ .image_png = true },
            .input_granularity = .page,
            .output = .embedding,
            .framed_attachments = true,
            .numeric_responses_v1 = true,
            .batch = .{ .max_media_parts_per_item = 1 },
        },
        .routing_token = try remote_capabilities.RoutingToken.init("owned-route"),
        .descriptor_revision = try remote_capabilities.CapabilityRevision.init("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"),
        .scope_digest = try remote_capabilities.scopeDigest(alloc, url, "clipclap", .embed, shaped_headers),
    };
    const planned = managed.denseInterface().withPartLease(lease);
    const items = [_]template_mod.ContentPart{.{ .binary = .{
        .mime_type = "image/png",
        .data = &.{ 0x89, 'P', 'N', 'G', 13, 10, 26, 10, 0, 0, 0, 0, 'I', 'H', 'D', 'R', 0, 0, 0, 2, 0, 0, 0, 3 },
    } }};
    const vectors = try planned.embedDensePartItems(alloc, "visual", &items, 2);
    defer db_embedder.freeDenseEmbeddingBatch(alloc, vectors);
    try std.testing.expectEqualSlices(f32, &.{ 0.25, 0.75 }, vectors[0]);
    var media_window = lease;
    media_window.scope_digest = try remote_capabilities.scopeDigest(alloc, url, "clipclap", .embed, &.{.{ "X-Antfly-Inference-Workload-Type", "write-heavy" }});
    media_window.media_placement_items = 4;
    const page_vectors = try managed.denseInterface().withPartLease(media_window).embedDensePartItems(alloc, "visual", &items, 2);
    defer db_embedder.freeDenseEmbeddingBatch(alloc, page_vectors);
    try std.testing.expectEqualSlices(f32, &.{ 0.25, 0.75 }, page_vectors[0]);
    entries[0].source_table = @constCast("rotated-scope");
    try std.testing.expectError(error.InferenceCapabilitiesStale, planned.embedDensePartItems(alloc, "visual", &items, 2));
    try std.testing.expectEqual(@as(usize, 2), app.calls.load(.acquire));
}

test "managed embedder media planning is pure and typed results avoid JSON reservations" {
    const alloc = std.testing.allocator;
    var local = TestLocalDenseProvider{ .dimensions = 384 };
    var entry = [_]ManagedEmbeddingEntry{.{
        .alloc = alloc,
        .index_name = @constCast("visual"),
        .provider = .antfly,
        .model = @constCast("clipclap"),
        .base_url = @constCast("http://unreachable.invalid"),
        .dimensions = 384,
    }};
    // No HTTP executor, cache, or discovery allocator exists. Memory planning
    // is arithmetic over the coordinator's immutable capability snapshot.
    var managed = ManagedEmbedder{ .alloc = alloc, .entries = &entry };
    const caps = inference_work.InferenceCapabilities{
        .task = .embed,
        .input_modalities = .{ .image = true },
        .input_granularity = .page,
        .output = .embedding,
        .framed_attachments = true,
    };
    const shape = db_embedder.DensePartInvocationShape{ .item_count = 4 };
    const remote = try ManagedEmbedder.densePartInvocationMemory(&managed, "visual", shape, 384, caps);
    try std.testing.expectEqual(inference_work.AttachmentTransport.segmented_framed_binary, remote.attachment_transport);
    const page_bytes = 64 << 20;
    try std.testing.expectEqual(@as(usize, page_bytes), try remote.attachment_transport.batchPeakResidentSize(page_bytes, 9, 4));
    try std.testing.expectEqual(@as(usize, page_bytes * 2), try inference_work.AttachmentTransport.framed_binary.batchPeakResidentSize(page_bytes, 9, 4));
    var numeric_caps = caps;
    numeric_caps.numeric_responses_v1 = true;
    const numeric = try ManagedEmbedder.densePartInvocationMemory(&managed, "visual", shape, 384, numeric_caps);
    try std.testing.expectEqual(remote_embedding_max_response_bytes * remote_embedding_response_resident_multiplier - try numericDenseResponseLimit(4, 384) * remote_numeric_response_resident_multiplier, remote.allocator_limit_bytes - numeric.allocator_limit_bytes);
    try std.testing.expectEqual(@as(usize, 127), try httpx.numeric_response.maxRows(8192));
    var large_caps = numeric_caps;
    large_caps.batch.max_items = 128;
    large_caps.batch.preferred_items = 128;
    const large = managed.denseInterface().withPartLease(.{ .capabilities = large_caps });
    try std.testing.expectEqual(@as(usize, 127), try large.partBatchLimit("visual", 8192, 128));
    _ = try large.partInvocationMemoryForMime("visual", 127, "image/png", 8192);
    try std.testing.expectError(error.NumericResponseTooLarge, large.partInvocationMemoryForMime("visual", 128, "image/png", 8192));
    try std.testing.expect(numeric.allocator_limit_bytes < 384 * 1024);
    try std.testing.expectEqual(@as(usize, 4096), try numericDenseResponseLimit(1, 384));
    try std.testing.expectError(error.NumericResponseTooLarge, numericDenseResponseLimit(1024, 4096));
    const unknown = try ManagedEmbedder.densePartInvocationMemory(&managed, "visual", shape, 0, numeric_caps);
    const unknown_json = try ManagedEmbedder.densePartInvocationMemory(&managed, "visual", shape, 0, caps);
    try std.testing.expectEqual(unknown_json.allocator_limit_bytes, unknown.allocator_limit_bytes);
    try std.testing.expectError(error.EmbeddingCapabilitiesUnavailable, ManagedEmbedder.densePartInvocationMemory(&managed, "visual", shape, 384, null));
    entry[0].antfly_provider = local.provider();
    // A local typed executor does not inherit the HTTP frame ceiling.
    try std.testing.expectEqual(@as(usize, 128), try large.partBatchLimit("visual", 8192, 128));
    const json = try ManagedEmbedder.densePartInvocationMemory(&managed, "visual", shape, 384, caps);
    entry[0].antfly_provider.?.typed_dense_results = true;
    const typed = try ManagedEmbedder.densePartInvocationMemory(&managed, "visual", shape, 384, caps);
    try std.testing.expectEqual(@as(usize, 32 << 20), json.allocator_limit_bytes - typed.allocator_limit_bytes);
    try std.testing.expectEqual(@as(usize, 4 * 384 * @sizeOf(f32)), typed.max_result_bytes);
    try std.testing.expect(typed.allocator_limit_bytes < 64 * 1024);
}

test "managed embedder numeric response budget covers non-resizable HTTP buffer growth" {
    const NoResize = struct {
        fn allocate(_: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
            return std.testing.allocator.rawAlloc(len, alignment, ret_addr);
        }
        fn free(_: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
            std.testing.allocator.rawFree(bytes, alignment, ret_addr);
        }
    };
    var context: u8 = 0;
    const backing = std.mem.Allocator{ .ptr = &context, .vtable = &.{ .alloc = NoResize.allocate, .free = NoResize.free, .resize = std.mem.Allocator.noResize, .remap = std.mem.Allocator.noRemap } };
    // Match HTTP's 16-KiB append loop, with both encoded and decoded bodies
    // reaching their ceiling. Refusing resize/remap forces old+new buffers to
    // coexist; this must not rely on a favorable backing allocator.
    for ([_]usize{ 4096, try numericDenseResponseLimit(4, 384), try numericDenseResponseLimit(127, 8192) }) |body_limit| {
        var bounded = inference_work.BoundedInvocationAllocator.init(backing, body_limit * remote_numeric_response_resident_multiplier + remote_embedding_transport_control_bytes);
        const a = bounded.allocator();
        {
            var compressed = std.ArrayListUnmanaged(u8).empty;
            defer compressed.deinit(a);
            var decoded = std.ArrayListUnmanaged(u8).empty;
            defer decoded.deinit(a);
            for ([_]*std.ArrayListUnmanaged(u8){ &compressed, &decoded }) |buffer| {
                while (buffer.items.len < body_limit) {
                    const bytes = try buffer.addManyAsSlice(a, @min(16 * 1024, body_limit - buffer.items.len));
                    @memset(bytes, 0);
                }
            }
            compressed.deinit(a);
            compressed = .empty;
            const body = try decoded.toOwnedSlice(a);
            a.free(body);
        }
        try std.testing.expect(!bounded.limit_exceeded);
        try std.testing.expectEqual(@as(usize, 0), bounded.live_bytes);
    }
}

test "managed embedder parses local antfly and antfly entries from indexes metadata" {
    var local = TestLocalDenseProvider{ .dimensions = 3 };
    var managed = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator,
        \\{
        \\  "full_text_idx":{"type":"full_text"},
        \\  "semantic_idx":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/clipclap"}},
        \\  "chunk_idx":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/clipclap"}}
        \\}
    , local.provider());
    defer managed.deinit();

    try std.testing.expectEqual(@as(usize, 2), managed.entries.len);
    try std.testing.expectEqual(ProviderKind.antfly, managed.entries[0].provider);
    try std.testing.expectEqualStrings("", managed.entries[0].base_url);
    try std.testing.expectEqual(ProviderKind.antfly, managed.entries[1].provider);
    try std.testing.expectEqualStrings("", managed.entries[1].base_url);
}

test "managed embedder registers every multi-source embedding artifact name" {
    var local = TestLocalDenseProvider{ .dimensions = 3 };
    var managed = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator,
        \\{"document_vectors":{"type":"embeddings","dimension":3,"sources":[{"artifact":"document_dense_v1"},{"artifact":"document_chunk_dense_v1"}],"embedder":{"provider":"antfly","model":"antflydb/clipclap"}}}
    , local.provider());
    defer managed.deinit();

    try std.testing.expectEqual(@as(usize, 1), managed.entries.len);
    try std.testing.expectEqual(@as(usize, 2), managed.entries[0].embedding_names.len);
    try std.testing.expect(managed.findEntry("document_dense_v1") != null);
    try std.testing.expect(managed.findEntry("document_chunk_dense_v1") != null);

    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"dimension":3,"publication_policy":"atomic","sources":[{"artifact":"document_dense_v1"},{"artifact":"document_chunk_dense_v1"}],"embedder":{"provider":"antfly","model":"antflydb/clipclap"}}
    , .{});
    defer parsed.deinit();
    const translated = try translateEmbeddingsIndexConfigJsonWithOptions(std.testing.allocator, "document_vectors", parsed.value, .{ .antfly_provider = local.provider() });
    defer std.testing.allocator.free(translated);
    try std.testing.expect(std.mem.indexOf(u8, translated, "\"sources\":[{\"artifact\":\"document_dense_v1\"},{\"artifact\":\"document_chunk_dense_v1\"}]") != null);
    try std.testing.expect(std.mem.indexOf(u8, translated, "\"generator\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, translated, "\"semantic_producer\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, translated, "\"publication_policy\":\"atomic\"") != null);

    var sparse_parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"sparse":true,"sources":[{"artifact":"title_sparse_v1"},{"artifact":"body_sparse_v1"}],"embedder":{"provider":"antfly","model":"antflydb/sparse"}}
    , .{});
    defer sparse_parsed.deinit();
    const sparse_translated = try translateEmbeddingsIndexConfigJsonWithOptions(std.testing.allocator, "document_sparse", sparse_parsed.value, .{ .antfly_provider = local.provider() });
    defer std.testing.allocator.free(sparse_translated);
    try std.testing.expect(std.mem.indexOf(u8, sparse_translated, "\"sources\":[{\"artifact\":\"title_sparse_v1\"},{\"artifact\":\"body_sparse_v1\"}]") != null);
    try std.testing.expect(std.mem.indexOf(u8, sparse_translated, "\"generator\"") == null);
}

test "managed embedder binds execution to catalog semantic producer identity" {
    var local = TestLocalDenseProvider{ .dimensions = 3 };
    var remote = try ManagedEmbedder.initFromIndexesJsonWithOptions(std.testing.allocator,
        \\{"semantic":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"antfly","model":"model-a"},"semantic_producer":"{\"version\":2,\"provider\":\"antfly\",\"model\":\"model-a\",\"endpoint\":\"http://identity.example/ai/v1\",\"region\":\"\",\"request_format\":\"\",\"sparse\":false,\"multimodal\":false,\"input_type\":\"\",\"truncate\":\"\"}"}}
    , .{
        .antfly_provider = local.provider(),
        // Catalog loading must not parse this node-local default before it
        // selects the already-admitted durable endpoint.
        .inference_api_url = "http://runtime-default.example/wrong-path",
    });
    defer remote.deinit();
    try std.testing.expectEqualStrings("http://identity.example/ai/v1", remote.entries[0].base_url);
    try std.testing.expect(remote.entries[0].antfly_provider == null);

    const embedded_catalog =
        \\{"semantic":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"antfly","model":"model-a"},"semantic_producer":"{\"version\":2,\"provider\":\"antfly\",\"model\":\"model-a\",\"endpoint\":\"antfly:embedded\",\"region\":\"\",\"request_format\":\"\",\"sparse\":false,\"multimodal\":false,\"input_type\":\"\",\"truncate\":\"\"}"}}
    ;
    var embedded = try ManagedEmbedder.initFromIndexesJsonWithOptions(
        std.testing.allocator,
        embedded_catalog,
        .{
            .antfly_provider = local.provider(),
            .inference_api_url = "http://runtime-default.example/wrong-path",
        },
    );
    defer embedded.deinit();
    try std.testing.expectEqualStrings("", embedded.entries[0].base_url);
    try std.testing.expect(embedded.entries[0].antfly_provider != null);

    try std.testing.expectError(
        error.InvalidEmbeddingArtifactProducer,
        ManagedEmbedder.initFromIndexesJsonWithOptions(
            std.testing.allocator,
            embedded_catalog,
            .{ .inference_api_url = "http://runtime-default.example/wrong-path" },
        ),
    );
}

test "managed embedder reuses an executable owner for producerless artifact consumers" {
    var local = TestLocalDenseProvider{ .dimensions = 3 };
    const catalog =
        \\{"consumer":{"type":"embeddings","dimension":3,"sources":[{"artifact":"dense_v1"}]},"owner":{"type":"embeddings","field":"body","dimension":3,"embedding_name":"dense_v1","embedder":{"provider":"antfly","model":"model-a"},"semantic_producer":"{\"version\":2,\"provider\":\"antfly\",\"model\":\"model-a\",\"endpoint\":\"antfly:embedded\",\"region\":\"\",\"request_format\":\"\",\"sparse\":false,\"multimodal\":false,\"input_type\":\"\",\"truncate\":\"\"}"},"enrichments":[{"name":"dense_v1","kind":"embedding","field":"body","expected_dims":3}]}
    ;

    try validateEmbeddingProducerOwnershipJson(std.testing.allocator, catalog);
    var managed = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(
        std.testing.allocator,
        catalog,
        local.provider(),
    );
    defer managed.deinit();
    try std.testing.expectEqual(@as(usize, 1), managed.entries.len);
    try std.testing.expect(managed.findEntry("owner") != null);
    try std.testing.expect(managed.findEntry("consumer") != null);
    try std.testing.expect(managed.findEntry("dense_v1") != null);
}

pub fn testMultiSourceEmbeddingContracts() !void {
    var local = TestLocalDenseProvider{ .dimensions = 3 };

    var duplicate = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","sources":[{"artifact":"body_dense_v1"},{"artifact":"body_dense_v1"}],"dimension":3,"embedder":{"provider":"antfly","model":"antflydb/clipclap"}}
    , .{});
    defer duplicate.deinit();
    try std.testing.expectError(error.InvalidCreateTableRequest, translateEmbeddingsIndexConfigJsonWithOptions(
        std.testing.allocator,
        "document_vectors",
        duplicate.value,
        .{ .antfly_provider = local.provider() },
    ));
    var mixed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","field":"body","sources":[{"artifact":"body_dense_v1"}],"dimension":3,"embedder":{"provider":"antfly","model":"antflydb/clipclap"}}
    , .{});
    defer mixed.deinit();
    try std.testing.expectError(error.InvalidCreateTableRequest, translateEmbeddingsIndexConfigJsonWithOptions(
        std.testing.allocator,
        "document_vectors",
        mixed.value,
        .{ .antfly_provider = local.provider() },
    ));

    var equivalent = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator,
        \\{
        \\  "primary":{"type":"embeddings","sources":[{"artifact":"shared_dense_v1"}],"dimension":3,"embedder":{"provider":"antfly","model":"antflydb/model-a"}},
        \\  "secondary":{"type":"embeddings","sources":[{"artifact":"shared_dense_v1"}],"dimension":3,"embedder":{"provider":"antfly","model":"antflydb/model-a"}}
        \\}
    , local.provider());
    defer equivalent.deinit();
    try std.testing.expect(equivalent.findEntry("shared_dense_v1") != null);

    try std.testing.expectError(error.InvalidManagedEmbeddingIndex, ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator,
        \\{
        \\  "primary":{"type":"embeddings","sources":[{"artifact":"implicit_dense_v1"}],"dimension":3,"embedder":{"provider":"antfly","model":"antflydb/model-a"}},
        \\  "secondary":{"type":"embeddings","sources":[{"artifact":"implicit_dense_v1"}],"dimension":3,"embedder":{"provider":"antfly","model":"antflydb/model-b"}}
        \\}
    , local.provider()));

    var explicit = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator,
        \\{
        \\  "primary":{"type":"embeddings","sources":[{"artifact":"shared_dense_v1"}],"dimension":3,"embedder":{"provider":"antfly","model":"antflydb/model-a"},"enrichments":[{"name":"shared_dense_v1","kind":"embedding","field":"body","expected_dims":3,"vector_space":"acme:dense-v1"}]},
        \\  "secondary":{"type":"embeddings","sources":[{"artifact":"shared_dense_v1"}],"dimension":3,"embedder":{"provider":"antfly","model":"antflydb/model-b"},"enrichments":[{"name":"shared_dense_v1","kind":"embedding","field":"body","expected_dims":3,"vector_space":"acme:dense-v1"}]}
        \\}
    , local.provider());
    defer explicit.deinit();
    try std.testing.expect(explicit.findEntry("shared_dense_v1") != null);

    try std.testing.expectError(error.ConflictingEmbeddingArtifactDimensions, ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator,
        \\{
        \\  "primary":{"type":"embeddings","sources":[{"artifact":"shared_dense_v1"}],"dimension":3,"embedder":{"provider":"antfly","model":"antflydb/model-a"},"enrichments":[{"name":"shared_dense_v1","kind":"embedding","field":"body","expected_dims":3,"vector_space":"acme:dense-v1"}]},
        \\  "secondary":{"type":"embeddings","sources":[{"artifact":"shared_dense_v1"}],"dimension":4,"embedder":{"provider":"antfly","model":"antflydb/model-b"},"enrichments":[{"name":"shared_dense_v1","kind":"embedding","field":"body","expected_dims":4,"vector_space":"acme:dense-v1"}]}
        \\}
    , local.provider()));

    try std.testing.expectError(error.InvalidManagedEmbeddingIndex, ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator,
        \\{"combined":{"type":"embeddings","sources":[{"artifact":"title_dense_v1"},{"artifact":"body_dense_v1"}],"dimension":3,"embedder":{"provider":"antfly","model":"antflydb/model-a"},"enrichments":[{"name":"title_dense_v1","kind":"embedding","field":"title","expected_dims":3,"vector_space":"acme:dense-v1"},{"name":"body_dense_v1","kind":"embedding","field":"body","expected_dims":3}]}}
    , local.provider()));

    var aliased = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator,
        \\{
        \\  "aliased_vectors":{"type":"embeddings","sources":[{"artifact":"document_vectors"}],"dimension":3,"embedder":{"provider":"antfly","model":"antflydb/model-a"}},
        \\  "document_vectors":{"type":"embeddings","sources":[{"artifact":"document_vectors_v2"}],"dimension":3,"embedder":{"provider":"antfly","model":"antflydb/model-b"}}
        \\}
    , local.provider());
    defer aliased.deinit();
    try std.testing.expectEqualStrings("antflydb/model-b", aliased.findQueryEntry("document_vectors").?.model);
    try std.testing.expectEqualStrings("antflydb/model-a", aliased.findArtifactEntry("document_vectors").?.model);

    var producer = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","dimension":3,"embedder":{"provider":"openai","model":"embed-v1","url":"https://models.example/v1","api_key":"secret","requests_per_minute":10}}
    , .{});
    defer producer.deinit();
    const identity = try embeddingSemanticProducerJsonAlloc(std.testing.allocator, producer.value);
    defer std.testing.allocator.free(identity);
    try std.testing.expect(std.mem.indexOf(u8, identity, "https://models.example/v1") != null);
    try std.testing.expect(std.mem.indexOf(u8, identity, "secret") == null);
    try std.testing.expect(std.mem.indexOf(u8, identity, "requests_per_minute") == null);

    const credential_endpoints = [_][]const u8{
        "https://alice:password@models.example/v1",
        "https://models.example/v1?api_key=secret",
        "https://models.example/v1#access_token=secret",
        "${secret:openai.endpoint}",
    };
    for (credential_endpoints) |endpoint| {
        const raw = try std.fmt.allocPrint(
            std.testing.allocator,
            "{{\"type\":\"embeddings\",\"dimension\":3,\"embedder\":{{\"provider\":\"openai\",\"model\":\"embed-v1\",\"url\":\"{s}\"}}}}",
            .{endpoint},
        );
        defer std.testing.allocator.free(raw);
        var credential_endpoint = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, raw, .{});
        defer credential_endpoint.deinit();
        try std.testing.expectError(
            error.InvalidCreateTableRequest,
            embeddingSemanticProducerJsonAlloc(std.testing.allocator, credential_endpoint.value),
        );
    }
}

test "managed embedder enforces multi-source producer and vector-space contracts" {
    try testMultiSourceEmbeddingContracts();
}

pub fn testQueryEmbeddingCacheKeys() !void {
    var local = TestLocalDenseProvider{ .dimensions = 3 };
    const test_io = std.Io.Threaded.global_single_threaded.io();
    var managed = try ManagedEmbedder.initFromIndexesJsonWithOptions(std.testing.allocator,
        \\{
        \\  "first":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/clipclap"}},
        \\  "second":{"type":"embeddings","field":"title","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/clipclap"}}
        \\}
    , .{ .antfly_provider = local.provider(), .io = test_io });
    defer managed.deinit();

    try std.testing.expect(managed.entries[0].io.?.userdata == test_io.userdata);
    try std.testing.expect(managed.entries[0].io.?.vtable == test_io.vtable);

    const first = try managed.queryCacheKey("first", .principal, "alice", "exact input");
    const equivalent = try managed.queryCacheKey("second", .principal, "alice", "exact input");
    const other_principal = try managed.queryCacheKey("second", .principal, "bob", "exact input");
    const anonymous = try managed.queryCacheKey("second", .anonymous, "alice", "exact input");
    const changed_text = try managed.queryCacheKey("second", .principal, "alice", "exact input ");

    var first_credentials = try ManagedEmbedder.initFromIndexesJson(std.testing.allocator,
        \\{"dense":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"openai","model":"text-embedding-3-small","api_key":"credential-a"}}}
    );
    defer first_credentials.deinit();
    var second_credentials = try ManagedEmbedder.initFromIndexesJson(std.testing.allocator,
        \\{"dense":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"openai","model":"text-embedding-3-small","api_key":"credential-b"}}}
    );
    defer second_credentials.deinit();
    const credential_a = try first_credentials.queryCacheKey("dense", .principal, "alice", "exact input");
    const credential_b = try second_credentials.queryCacheKey("dense", .principal, "alice", "exact input");

    var vertex_project_a = try ManagedEmbedder.initFromIndexesJson(std.testing.allocator,
        \\{"dense":{"type":"embeddings","field":"body","dimension":3072,"embedder":{"provider":"vertex","model":"gemini-embedding-001","project_id":"project-a","location":"us-central1","credentials_path":"credentials-a.json"}}}
    );
    defer vertex_project_a.deinit();
    var vertex_project_b = try ManagedEmbedder.initFromIndexesJson(std.testing.allocator,
        \\{"dense":{"type":"embeddings","field":"body","dimension":3072,"embedder":{"provider":"vertex","model":"gemini-embedding-001","project_id":"project-b","location":"us-central1","credentials_path":"credentials-a.json"}}}
    );
    defer vertex_project_b.deinit();
    var vertex_credentials_b = try ManagedEmbedder.initFromIndexesJson(std.testing.allocator,
        \\{"dense":{"type":"embeddings","field":"body","dimension":3072,"embedder":{"provider":"vertex","model":"gemini-embedding-001","project_id":"project-a","location":"us-central1","credentials_path":"credentials-b.json"}}}
    );
    defer vertex_credentials_b.deinit();
    var vertex_default_credentials = try ManagedEmbedder.initFromIndexesJson(std.testing.allocator,
        \\{"dense":{"type":"embeddings","field":"body","dimension":3072,"embedder":{"provider":"vertex","model":"gemini-embedding-001","project_id":"project-a","location":"us-central1"}}}
    );
    defer vertex_default_credentials.deinit();
    var vertex_sentinel_credentials = try ManagedEmbedder.initFromIndexesJson(std.testing.allocator,
        \\{"dense":{"type":"embeddings","field":"body","dimension":3072,"embedder":{"provider":"vertex","model":"gemini-embedding-001","project_id":"project-a","location":"us-central1","credentials_path":"<default-adc>"}}}
    );
    defer vertex_sentinel_credentials.deinit();
    const vertex_a = try vertex_project_a.queryCacheKey("dense", .principal, "alice", "exact input");
    const vertex_b = try vertex_project_b.queryCacheKey("dense", .principal, "alice", "exact input");
    const vertex_credential_b = try vertex_credentials_b.queryCacheKey("dense", .principal, "alice", "exact input");
    const vertex_default = try vertex_default_credentials.queryCacheKey("dense", .principal, "alice", "exact input");
    const vertex_sentinel = try vertex_sentinel_credentials.queryCacheKey("dense", .principal, "alice", "exact input");

    const bedrock_profile = "arn:aws:bedrock:us-east-1:123456789012:application-inference-profile/team-embeddings";
    const bedrock_v3_json = try std.fmt.allocPrint(
        std.testing.allocator,
        "{{\"dense\":{{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":1024,\"embedder\":{{\"provider\":\"bedrock\",\"model\":\"{s}\",\"request_format\":\"cohere_v3\",\"region\":\"us-east-1\"}}}}}}",
        .{bedrock_profile},
    );
    defer std.testing.allocator.free(bedrock_v3_json);
    const bedrock_v4_json = try std.fmt.allocPrint(
        std.testing.allocator,
        "{{\"dense\":{{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":1024,\"embedder\":{{\"provider\":\"bedrock\",\"model\":\"{s}\",\"request_format\":\"cohere_v4\",\"region\":\"us-east-1\"}}}}}}",
        .{bedrock_profile},
    );
    defer std.testing.allocator.free(bedrock_v4_json);
    var bedrock_v3 = try ManagedEmbedder.initFromIndexesJson(std.testing.allocator, bedrock_v3_json);
    defer bedrock_v3.deinit();
    var bedrock_v4 = try ManagedEmbedder.initFromIndexesJson(std.testing.allocator, bedrock_v4_json);
    defer bedrock_v4.deinit();
    const bedrock_format_v3 = try bedrock_v3.queryCacheKey("dense", .principal, "alice", "exact input");
    const bedrock_format_v4 = try bedrock_v4.queryCacheKey("dense", .principal, "alice", "exact input");

    try std.testing.expectEqual(first, equivalent);
    try std.testing.expect(!std.mem.eql(u8, &first, &other_principal));
    try std.testing.expect(!std.mem.eql(u8, &first, &anonymous));
    try std.testing.expect(!std.mem.eql(u8, &first, &changed_text));
    try std.testing.expect(!std.mem.eql(u8, &credential_a, &credential_b));
    try std.testing.expect(!std.mem.eql(u8, &vertex_a, &vertex_b));
    try std.testing.expect(!std.mem.eql(u8, &vertex_a, &vertex_credential_b));
    try std.testing.expect(!std.mem.eql(u8, &vertex_default, &vertex_sentinel));
    try std.testing.expect(!std.mem.eql(u8, &bedrock_format_v3, &bedrock_format_v4));
}

test "query embedding cache keys share equivalent indexes and isolate security domains" {
    try testQueryEmbeddingCacheKeys();
}

test "managed embedder rejects legacy antfly api path" {
    try std.testing.expectError(error.InvalidAntflyInferenceBaseUrl, ManagedEmbedder.initFromIndexesJson(std.testing.allocator,
        \\{"semantic_idx":{"type":"embeddings","field":"body","dimension":768,"embedder":{"provider":"antfly","model":"bge-base-en-v1.5","api_url":"http://localhost:8082/api"}}}
    ));
}

test "managed embedder interface deinit uses owner allocator" {
    if (builtin.os.tag == .freestanding) return;

    var local = TestLocalDenseProvider{ .dimensions = 384 };
    const dense = (try ManagedEmbedder.createDenseEmbedderWithAntflyProvider(std.testing.allocator,
        \\{
        \\  "semantic_idx":{"type":"embeddings","field":"body","dimension":384,"embedder":{"provider":"antfly","model":"antflydb/clipclap"}}
        \\}
    , local.provider())) orelse return error.TestUnexpectedResult;
    dense.deinit(std.heap.page_allocator);
}

test "serverless managed embedder stage factories ignore unrelated provider construction" {
    var local = TestLocalDenseProvider{ .dimensions = 3 };

    var sparse_parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{
        \\  "sparse_idx":{"type":"embeddings","field":"body","sparse":true,"embedder":{"provider":"antfly","model":"antflydb/splade"}},
        \\  "broken_dense":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"openai","model":""}}
        \\}
    , .{});
    defer sparse_parsed.deinit();
    const sparse = (try ManagedEmbedder.createSparseEmbedderFromIndexValueWithOptions(
        std.testing.allocator,
        sparse_parsed.value,
        .{ .antfly_provider = local.provider() },
    )) orelse return error.TestUnexpectedResult;
    sparse.deinit(std.testing.allocator);

    var dense_parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{
        \\  "dense_idx":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/clipclap"}},
        \\  "broken_sparse":{"type":"embeddings","field":"body","sparse":true,"embedder":{"provider":"openai","model":""}}
        \\}
    , .{});
    defer dense_parsed.deinit();
    const dense = (try ManagedEmbedder.createDenseEmbedderFromIndexValueWithOptions(
        std.testing.allocator,
        dense_parsed.value,
        .{ .antfly_provider = local.provider() },
    )) orelse return error.TestUnexpectedResult;
    dense.deinit(std.testing.allocator);
}

test "serverless managed embedder stage selection includes producer validation and artifact consumers" {
    const alloc = std.testing.allocator;
    var local = TestLocalDenseProvider{ .dimensions = 3 };
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{
        \\  "dense_owner":{"type":"embeddings","field":"body","dimension":3,"embedding_name":"dense_v1","embedder":{"provider":"antfly","model":"test-model"}},
        \\  "sparse_owner":{"type":"embeddings","field":"body","sparse":true,"embedding_name":"sparse_v1","embedder":{"provider":"antfly","model":"test-model"}},
        \\  "dense_consumer":{"type":"embeddings","dimension":3,"sources":[{"artifact":"dense_v1"}]},
        \\  "sparse_consumer":{"type":"embeddings","sparse":true,"sources":[{"artifact":"sparse_v1"}]},
        \\  "enrichments":[
        \\    {"name":"dense_v1","kind":"embedding","field":"body","expected_dims":3,"producer_json":{"version":2,"provider":"antfly","model":"test-model","endpoint":"antfly:embedded","sparse":false}},
        \\    {"name":"sparse_v1","kind":"embedding","field":"body","producer_json":{"version":2,"provider":"antfly","model":"test-model","endpoint":"antfly:embedded","sparse":true}}
        \\  ]
        \\}
    , .{});
    defer parsed.deinit();
    for ([_]?bool{ null, false, true }) |kind| {
        var managed = try ManagedEmbedder.initFromIndexValueObjectWithOptionsAndKind(alloc, parsed.value, .{ .antfly_provider = local.provider() }, kind);
        defer managed.deinit();
        try std.testing.expectEqual(@as(usize, if (kind == null) 2 else 1), managed.entries.len);
        try std.testing.expectEqual(kind == null or !kind.?, managed.hasDenseEntries());
        try std.testing.expectEqual(kind == null or kind.?, managed.hasSparseEntries());
    }
    // In-stage validation must still reject an orphan; selecting a factory
    // must not disable ownership validation altogether.
    _ = parsed.value.object.swapRemove("dense_owner");
    try std.testing.expectError(error.InvalidEmbeddingArtifactProducer, ManagedEmbedder.initDenseFromIndexValueObjectWithOptions(alloc, parsed.value, .{ .antfly_provider = local.provider() }));
}

test "managed embedder uses embedder dimensions metadata at runtime" {
    var local = TestLocalDenseProvider{ .dimensions = 3 };
    var managed = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator,
        \\{
        \\  "semantic_idx":{"type":"embeddings","field":"body","embedder":{"provider":"antfly","model":"antflydb/clipclap","dimensions":3}}
        \\}
    , local.provider());
    defer managed.deinit();

    try std.testing.expectEqual(@as(usize, 1), managed.entries.len);
    try std.testing.expectEqual(@as(u32, 3), managed.entries[0].dimensions);
}

test "managed embedder translates managed embeddings config into db generator config" {
    var local = TestLocalDenseProvider{ .dimensions = 384 };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","field":"body","dimension":384,"embedder":{"provider":"antfly","model":"antflydb/clipclap"},"execution":{"chunking":{"batch_items":1024},"embedding":{"batch_items":16,"batch_bytes":262144}}}
    , .{});
    defer parsed.deinit();

    const config_json = try translateEmbeddingsIndexConfigJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{ .antfly_provider = local.provider() });
    defer std.testing.allocator.free(config_json);

    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"field\":\"body\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"dims\":384") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"embedding_name\":\"semantic_idx\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"publication_policy\":\"progressive\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"generator\":{\"kind\":\"dense_embedding\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"execution\":") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"embedding\":{\"batch_items\":16,\"batch_bytes\":262144}") != null);
}

test "managed embedder preserves atomic publication policy" {
    var local = TestLocalDenseProvider{ .dimensions = 3 };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","publication_policy":"atomic","field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/clipclap"}}
    , .{});
    defer parsed.deinit();

    const config_json = try translateEmbeddingsIndexConfigJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{ .antfly_provider = local.provider() });
    defer std.testing.allocator.free(config_json);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"publication_policy\":\"atomic\"") != null);
}

test "managed embedder rejects invalid execution batch policy" {
    var local = TestLocalDenseProvider{ .dimensions = 384 };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","field":"body","dimension":384,"embedder":{"provider":"antfly","model":"antflydb/clipclap"},"execution":{"embedding":{"batch_items":0}}}
    , .{});
    defer parsed.deinit();

    try std.testing.expectError(error.InvalidCreateTableRequest, translateEmbeddingsIndexConfigJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{ .antfly_provider = local.provider() }));
}

test "managed embedder translates explicit strict direct vectors without a producer" {
    const a = std.testing.allocator;
    var parsed = try std.json.parseFromSlice(std.json.Value, a,
        \\{"type":"embeddings","field":"embedding","dimension":2,"distance_metric":"cosine","coverage_policy":"strict"}
    , .{});
    defer parsed.deinit();
    const raw = try translateEmbeddingsIndexConfigJson(a, "dense", parsed.value);
    defer a.free(raw);
    try std.testing.expectEqualStrings(
        \\{"field":"embedding","dims":2,"metric":"cosine","retain_primary_field":true,"coverage_policy":"strict"}
    , raw);
    _ = parsed.value.object.orderedRemove("coverage_policy");
    try std.testing.expectError(error.InvalidCreateTableRequest, translateEmbeddingsIndexConfigJson(a, "dense", parsed.value));
}

test "managed embedder preserves direct HBC settings and validates execution options" {
    const a = std.testing.allocator;
    var parsed = try std.json.parseFromSlice(std.json.Value, a,
        \\{"type":"embeddings","field":"embedding","dimension":8,"coverage_policy":"strict","algorithm":"hbc","quantization_bits":4,"quantization_refine":"all","execution":{"embedding":{"batch_items":8}}}
    , .{});
    defer parsed.deinit();
    const raw = try translateEmbeddingsIndexConfigJson(a, "dense", parsed.value);
    defer a.free(raw);
    try ant_json.testing.expectSubsetJsonText(a,
        \\{"retain_primary_field":true,"quantization_bits":4,"quantization_refine":"all","execution":{"embedding":{"batch_items":8}}}
    , raw);
    for ([_][]const u8{
        \\{"type":"embeddings","field":"embedding","dimension":1,"coverage_policy":"strict","quantization_bits":4}
        ,
        \\{"type":"embeddings","field":"embedding","dimension":8,"coverage_policy":"strict","execution":{"indexing":{}}}
    }) |invalid| {
        var bad = try std.json.parseFromSlice(std.json.Value, a, invalid, .{});
        defer bad.deinit();
        try std.testing.expectError(error.InvalidCreateTableRequest, translateEmbeddingsIndexConfigJson(a, "dense", bad.value));
    }
}

test "managed embedder preserves coverage policy in storage config" {
    var local = TestLocalDenseProvider{ .dimensions = 384 };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","coverage_policy":"partial","template":"{{#if image_url}}{{remoteMedia url=image_url}}{{/if}}","dimension":384,"embedder":{"provider":"antfly","model":"antflydb/clipclap"}}
    , .{});
    defer parsed.deinit();

    const config_json = try translateEmbeddingsIndexConfigJsonWithOptions(
        std.testing.allocator,
        "thumbnail",
        parsed.value,
        .{ .antfly_provider = local.provider() },
    );
    defer std.testing.allocator.free(config_json);

    try ant_json.testing.expectSubsetJsonText(
        std.testing.allocator,
        \\{"field":"body","dims":384,"metric":"l2_squared","embedding_name":"thumbnail","coverage_policy":"partial"}
    ,
        config_json,
    );
    var external_config = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, "{\"type\":\"embeddings\",\"external\":true,\"dimension\":3,\"external_vector_space\":\"recipe-v1\"}", .{});
    defer external_config.deinit();
    const physical = try translateEmbeddingsIndexConfigJsonWithOptions(std.testing.allocator, "authored", external_config.value, .{});
    defer std.testing.allocator.free(physical);
    try ant_json.testing.expectSubsetJsonText(std.testing.allocator, "{\"external\":true,\"external_vector_space\":\"recipe-v1\"}", physical);
    for ([_][]const u8{
        "{\"external\":false,\"dimension\":3,\"external_vector_space\":\"recipe-v1\"}",
        "{\"external\":true,\"sparse\":true,\"external_vector_space\":\"recipe-v1\"}",
        "{\"external\":true,\"dimension\":3,\"external_vector_space\":\"\"}",
    }) |raw| {
        var invalid = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, raw, .{});
        defer invalid.deinit();
        try std.testing.expectError(error.InvalidCreateTableRequest, translateEmbeddingsIndexConfigJsonWithOptions(std.testing.allocator, "invalid", invalid.value, .{}));
    }
}

test "managed embedder rejects unsupported execution namespaces" {
    var local = TestLocalDenseProvider{ .dimensions = 384 };
    for ([_][]const u8{
        \\{"indexing":{"batch_items":8}}
        ,
        \\{"embedding":{"batch_items":8},"indexing":{}}
        ,
        \\{"embedding":{"unknown_option":8}}
        ,
    }) |execution| {
        const json = try std.fmt.allocPrint(std.testing.allocator,
            \\{{"type":"embeddings","field":"body","dimension":384,"embedder":{{"provider":"antfly","model":"antflydb/clipclap"}},"execution":{s}}}
        , .{execution});
        defer std.testing.allocator.free(json);
        var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, json, .{});
        defer parsed.deinit();
        try std.testing.expectError(error.InvalidCreateTableRequest, translateEmbeddingsIndexConfigJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{ .antfly_provider = local.provider() }));
    }
}

pub fn testArtifactBackedEmbeddingRequestsWithoutIndexEmbedder() !void {
    const cases = [_]struct {
        name: []const u8,
        request: []const u8,
        expected_source: []const u8,
    }{
        .{
            .name = "document_vectors",
            .request =
            \\{"type":"embeddings","dimension":384,"sources":[{"artifact":"document_chunk_dense_v1"}]}
            ,
            .expected_source = "\"sources\":[{\"artifact\":\"document_chunk_dense_v1\"}]",
        },
        .{
            .name = "document_vectors_compat",
            .request =
            \\{"type":"embeddings","embedding_name":"document_chunk_dense_v1","dimension":384,"distance_metric":"cosine"}
            ,
            .expected_source = "\"embedding_name\":\"document_chunk_dense_v1\"",
        },
    };

    for (cases) |case| {
        var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, case.request, .{});
        defer parsed.deinit();

        const config_json = try translateEmbeddingsIndexConfigJson(std.testing.allocator, case.name, parsed.value);
        defer std.testing.allocator.free(config_json);

        try std.testing.expect(std.mem.indexOf(u8, config_json, "\"field\":\"embedding\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, config_json, "\"dims\":384") != null);
        try std.testing.expect(std.mem.indexOf(u8, config_json, case.expected_source) != null);
        try std.testing.expect(std.mem.indexOf(u8, config_json, "\"embedder\"") == null);
        try std.testing.expect(std.mem.indexOf(u8, config_json, "\"generator\"") == null);
    }

    var catalog = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{
        \\  "enrichments":[{"name":"document_chunk_dense_v1","kind":"embedding","field":"body","expected_dims":384,"producer_json":"{\"provider\":\"antfly\",\"model\":\"BAAI/bge-small-en-v1.5\"}"}],
        \\  "existing":{"type":"full_text","field":"body"}
        \\}
    , .{});
    defer catalog.deinit();
    var dimensionless = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","sources":[{"artifact":"document_chunk_dense_v1"}]}
    , .{});
    defer dimensionless.deinit();
    const inferred = (try normalizeEmbeddingsIndexDimensionJsonForCatalogWithOptions(
        std.testing.allocator,
        "document_vectors_inferred",
        dimensionless.value,
        catalog.value,
        .{},
    )) orelse return error.TestUnexpectedResult;
    defer std.testing.allocator.free(inferred);
    try std.testing.expect(std.mem.indexOf(u8, inferred, "\"dimension\":384") != null);

    var sparse = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","sparse":true,"embedding_name":"document_chunk_sparse_v1"}
    , .{});
    defer sparse.deinit();
    try std.testing.expect((try normalizeEmbeddingsIndexDimensionJsonWithOptions(
        std.testing.allocator,
        "document_sparse",
        sparse.value,
        .{},
    )) == null);
    const sparse_config_json = try translateEmbeddingsIndexConfigJson(std.testing.allocator, "document_sparse", sparse.value);
    defer std.testing.allocator.free(sparse_config_json);
    try std.testing.expect(std.mem.indexOf(u8, sparse_config_json, "\"embedding_name\":\"document_chunk_sparse_v1\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, sparse_config_json, "\"embedder\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, sparse_config_json, "\"generator\"") == null);

    var local = TestLocalDenseProvider{ .dimensions = 384 };
    var managed = try ManagedEmbedder.initFromIndexesJsonWithOptions(std.testing.allocator,
        \\{
        \\  "enrichments":[
        \\    {"name":"document_chunks_v1","kind":"chunk","field":"body","chunk_size":128},
        \\    {"name":"document_chunk_dense_v1","kind":"embedding","field":"body","source_artifact_name":"document_chunks_v1","expected_dims":384,"producer_json":"{\"provider\":\"antfly\",\"model\":\"BAAI/bge-small-en-v1.5\"}"}
        \\  ],
        \\  "document_vectors":{"type":"embeddings","dimension":384,"sources":[{"artifact":"document_chunk_dense_v1"}]},
        \\  "document_vectors_compat":{"type":"embeddings","dimension":384,"embedding_name":"document_chunk_dense_v1"}
        \\}
    , .{ .antfly_provider = local.provider() });
    defer managed.deinit();
    try std.testing.expectEqual(@as(usize, 1), managed.entries.len);
    try std.testing.expectEqualStrings("document_vectors", managed.entries[0].index_name);
    try std.testing.expectEqualStrings("document_chunk_dense_v1", managed.entries[0].embedding_name);
    try std.testing.expectEqual(@as(usize, 1), managed.entries[0].lookup_aliases.len);
    try std.testing.expectEqualStrings("document_vectors_compat", managed.entries[0].lookup_aliases[0]);

    const query_vector = try managed.embedQuery(std.testing.allocator, "document_vectors_compat", "hello");
    defer std.testing.allocator.free(query_vector);
    try std.testing.expectEqual(@as(usize, 384), query_vector.len);
    try std.testing.expectEqual(@as(usize, 1), local.calls);

    // Different artifact producers may serve one query index when the catalog
    // explicitly asserts that their vector spaces are compatible.
    var multi_source = try ManagedEmbedder.initFromIndexesJsonWithOptions(std.testing.allocator,
        \\{
        \\  "enrichments":[
        \\    {"name":"title_dense_v1","kind":"embedding","field":"title","expected_dims":384,"vector_space":"acme:dense-v1","producer_json":"{\"provider\":\"antfly\",\"model\":\"title-model\"}"},
        \\    {"name":"body_dense_v1","kind":"embedding","field":"body","expected_dims":384,"vector_space":"acme:dense-v1","producer_json":"{\"provider\":\"antfly\",\"model\":\"body-model\"}"}
        \\  ],
        \\  "combined_vectors":{"type":"embeddings","dimension":384,"sources":[{"artifact":"title_dense_v1"},{"artifact":"body_dense_v1"}]}
        \\}
    , .{ .antfly_provider = local.provider() });
    defer multi_source.deinit();
    try std.testing.expectEqual(@as(usize, 2), multi_source.entries.len);
    try std.testing.expectEqualStrings("title-model", multi_source.findQueryEntry("combined_vectors").?.model);
    try std.testing.expectEqualStrings("title-model", multi_source.findArtifactEntry("title_dense_v1").?.model);
    try std.testing.expectEqualStrings("body-model", multi_source.findArtifactEntry("body_dense_v1").?.model);

    // Query index names and durable artifact names are separate namespaces.
    // A direct index may share a name with an artifact without hijacking the
    // producer selected for that artifact's enrichment runtime.
    var colliding = try ManagedEmbedder.initFromIndexesJsonWithOptions(std.testing.allocator,
        \\{
        \\  "shared_name":{"type":"embeddings","field":"body","dimension":384,"embedder":{"provider":"antfly","model":"direct-model"}},
        \\  "enrichments":[
        \\    {"name":"shared_name","kind":"embedding","field":"body","expected_dims":384,"producer_json":"{\"provider\":\"antfly\",\"model\":\"artifact-model\",\"multimodal\":true}"},
        \\    {"name":"reference_artifact","kind":"embedding","field":"body","expected_dims":384,"producer_json":"{\"provider\":\"antfly\",\"model\":\"artifact-model\",\"multimodal\":true}"}
        \\  ],
        \\  "artifact_consumer":{"type":"embeddings","dimension":384,"sources":[{"artifact":"shared_name"}]},
        \\  "reference_consumer":{"type":"embeddings","dimension":384,"sources":[{"artifact":"reference_artifact"}]}
        \\}
    , .{ .antfly_provider = local.provider() });
    defer colliding.deinit();
    try std.testing.expectEqual(@as(usize, 3), colliding.entries.len);
    try std.testing.expectEqualStrings("direct-model", colliding.findQueryEntry("shared_name").?.model);
    try std.testing.expectEqualStrings("artifact-model", colliding.findArtifactEntry("shared_name").?.model);
    try std.testing.expectEqual(@as(?usize, 1), ManagedEmbedder.denseMediaPartLimit(&colliding, "shared_name"));
    const colliding_plan = try ManagedEmbedder.densePartInvocationMemory(&colliding, "shared_name", .{ .item_count = 1 }, 384, null);
    const reference_plan = try ManagedEmbedder.densePartInvocationMemory(&colliding, "reference_artifact", .{ .item_count = 1 }, 384, null);
    try std.testing.expectEqual(reference_plan, colliding_plan);

    // Public query aliases outrank every legacy artifact name globally, not
    // merely within whichever registry entry is encountered first.
    var alias_collision = try ManagedEmbedder.initFromIndexesJsonWithOptions(std.testing.allocator,
        \\{
        \\  "other_owner":{"type":"embeddings","dimension":384,"embedding_name":"artifact_consumer","embedder":{"provider":"antfly","model":"wrong-model"}},
        \\  "actual_owner":{"type":"embeddings","dimension":384,"embedding_name":"actual_artifact","embedder":{"provider":"antfly","model":"right-model"}},
        \\  "enrichments":[
        \\    {"name":"artifact_consumer","kind":"embedding","field":"body","expected_dims":384,"producer_json":"{\"version\":2,\"provider\":\"antfly\",\"model\":\"wrong-model\",\"endpoint\":\"antfly:embedded\",\"region\":\"\",\"request_format\":\"\",\"sparse\":false,\"multimodal\":false,\"input_type\":\"\",\"truncate\":\"\"}"},
        \\    {"name":"actual_artifact","kind":"embedding","field":"body","expected_dims":384,"producer_json":"{\"version\":2,\"provider\":\"antfly\",\"model\":\"right-model\",\"endpoint\":\"antfly:embedded\",\"region\":\"\",\"request_format\":\"\",\"sparse\":false,\"multimodal\":false,\"input_type\":\"\",\"truncate\":\"\"}"}
        \\  ],
        \\  "artifact_consumer":{"type":"embeddings","dimension":384,"sources":[{"artifact":"actual_artifact"}]}
        \\}
    , .{ .antfly_provider = local.provider() });
    defer alias_collision.deinit();
    try std.testing.expectEqualStrings("right-model", alias_collision.findQueryEntry("artifact_consumer").?.model);
    try std.testing.expectEqualStrings("wrong-model", alias_collision.findArtifactEntry("artifact_consumer").?.model);

    var semantic_identity = try ManagedEmbedder.initFromIndexesJsonWithOptions(std.testing.allocator,
        \\{
        \\  "enrichments":[{"name":"semantic_artifact","kind":"embedding","field":"body","expected_dims":384,"producer_json":"{\"version\":2,\"provider\":\"antfly\",\"model\":\"semantic-model\",\"endpoint\":\"antfly:embedded\",\"region\":\"\",\"request_format\":\"\",\"sparse\":false,\"multimodal\":false,\"input_type\":\"\",\"truncate\":\"\"}"}],
        \\  "semantic_owner":{"type":"embeddings","dimension":384,"embedding_name":"semantic_artifact","embedder":{"provider":"antfly","model":"semantic-model"}},
        \\  "semantic_consumer":{"type":"embeddings","dimension":384,"sources":[{"artifact":"semantic_artifact"}]}
        \\}
    , .{ .antfly_provider = local.provider() });
    defer semantic_identity.deinit();
    try std.testing.expectEqualStrings("semantic-model", semantic_identity.findArtifactEntry("semantic_artifact").?.model);

    try std.testing.expectError(
        error.InvalidEmbeddingArtifactProducer,
        ManagedEmbedder.initFromIndexesJsonWithOptions(std.testing.allocator,
            \\{
            \\  "enrichments":[{"name":"orphan_identity","kind":"embedding","field":"body","expected_dims":384,"producer_json":"{\"version\":2,\"provider\":\"antfly\",\"model\":\"semantic-model\",\"endpoint\":\"antfly:embedded\",\"region\":\"\",\"request_format\":\"\",\"sparse\":false,\"multimodal\":false,\"input_type\":\"\",\"truncate\":\"\"}"}]
            \\}
        , .{ .antfly_provider = local.provider() }),
    );
    try std.testing.expectError(
        error.InvalidEmbeddingArtifactProducer,
        ManagedEmbedder.initFromIndexesJsonWithOptions(std.testing.allocator,
            \\{
            \\  "enrichments":[{"name":"claimed_artifact","kind":"embedding","field":"body","expected_dims":384,"producer_json":"{\"version\":2,\"provider\":\"antfly\",\"model\":\"authoritative-model\",\"endpoint\":\"antfly:embedded\",\"region\":\"\",\"request_format\":\"\",\"sparse\":false,\"multimodal\":false,\"input_type\":\"\",\"truncate\":\"\"}"}],
            \\  "legacy_claim":{"type":"embeddings","dimension":384,"embedding_name":"claimed_artifact","embedder":{"provider":"antfly","model":"different-model"}}
            \\}
        , .{ .antfly_provider = local.provider() }),
    );
    try std.testing.expectError(
        error.InvalidEmbeddingArtifactProducer,
        ManagedEmbedder.initFromIndexesJsonWithOptions(std.testing.allocator,
            \\{"enrichments":[{"name":"unused_invalid","kind":"embedding","field":"body","expected_dims":384,"producer_json":"{\"provider\":false}"}]}
        , .{ .antfly_provider = local.provider() }),
    );

    try std.testing.expectError(
        error.EmbeddingArtifactDimensionRequired,
        ManagedEmbedder.initFromIndexesJsonWithOptions(std.testing.allocator,
            \\{
            \\  "enrichments":[{"name":"wrong_shape","kind":"embedding","field":"body","producer_json":"{\"version\":2,\"provider\":\"antfly\",\"model\":\"dense-model\",\"endpoint\":\"antfly:embedded\",\"sparse\":false}"}],
            \\  "sparse_consumer":{"type":"embeddings","sparse":true,"sources":[{"artifact":"wrong_shape"}]}
            \\}
        , .{ .antfly_provider = local.provider() }),
    );
    try std.testing.expectError(
        error.InvalidEmbeddingArtifactProducer,
        ManagedEmbedder.initFromIndexesJsonWithOptions(std.testing.allocator,
            \\{
            \\  "enrichments":[{"name":"future_producer","kind":"embedding","field":"body","expected_dims":384,"producer_json":"{\"version\":3,\"provider\":\"antfly\",\"model\":\"future-model\",\"endpoint\":\"antfly:embedded\",\"sparse\":false}"}],
            \\  "future_consumer":{"type":"embeddings","dimension":384,"sources":[{"artifact":"future_producer"}]}
            \\}
        , .{ .antfly_provider = local.provider() }),
    );
    try std.testing.expectError(
        error.EmbeddingArtifactDimensionRequired,
        validateEmbeddingEnrichmentProducerJsonWithOptions(
            std.testing.allocator,
            "{\"name\":\"dense_without_dims\",\"kind\":\"embedding\",\"field\":\"body\",\"producer_json\":\"{\\\"version\\\":2,\\\"provider\\\":\\\"antfly\\\",\\\"model\\\":\\\"dense-model\\\",\\\"endpoint\\\":\\\"antfly:embedded\\\",\\\"sparse\\\":false}\"}",
            .{ .antfly_provider = local.provider() },
        ),
    );
    try std.testing.expectError(
        error.InvalidEmbeddingArtifactProducer,
        validateEmbeddingEnrichmentProducerJsonWithOptions(
            std.testing.allocator,
            "{\"name\":\"credential_bearing_identity\",\"kind\":\"embedding\",\"field\":\"body\",\"expected_dims\":384,\"producer_json\":\"{\\\"version\\\":2,\\\"provider\\\":\\\"antfly\\\",\\\"model\\\":\\\"dense-model\\\",\\\"endpoint\\\":\\\"antfly:embedded\\\",\\\"sparse\\\":false,\\\"api_key\\\":\\\"must-not-be-provenance\\\"}\"}",
            .{ .antfly_provider = local.provider() },
        ),
    );
    try std.testing.expectError(
        error.InvalidEmbeddingArtifactProducer,
        validateEmbeddingEnrichmentProducerJsonWithOptions(
            std.testing.allocator,
            "{\"name\":\"credential_endpoint_identity\",\"kind\":\"embedding\",\"field\":\"body\",\"expected_dims\":384,\"producer_json\":\"{\\\"version\\\":2,\\\"provider\\\":\\\"openai\\\",\\\"model\\\":\\\"dense-model\\\",\\\"endpoint\\\":\\\"https://models.example/v1?api_key=secret\\\",\\\"sparse\\\":false}\"}",
            .{ .antfly_provider = local.provider() },
        ),
    );

    var dormant = try ManagedEmbedder.initFromIndexesJsonWithOptions(std.testing.allocator,
        \\{"enrichments":[{"name":"staged_producer","kind":"embedding","field":"body","expected_dims":384}]}
    , .{ .antfly_provider = local.provider() });
    defer dormant.deinit();
    try std.testing.expect(!dormant.hasEntries());

    try std.testing.expectError(
        error.MissingEmbeddingArtifactProducer,
        ManagedEmbedder.initFromIndexesJsonWithOptions(std.testing.allocator,
            \\{"enrichments":[{"name":"missing_producer","kind":"embedding","field":"body","expected_dims":384}],"vectors":{"type":"embeddings","dimension":384,"embedding_name":"missing_producer"}}
        , .{ .antfly_provider = local.provider() }),
    );

    var owned = try ManagedEmbedder.initFromIndexesJsonWithOptions(std.testing.allocator,
        \\{"vectors":{"type":"embeddings","dimension":384,"embedding_name":"owned_producer","embedder":{"provider":"antfly","model":"dense-model"},"enrichments":[{"name":"owned_producer","kind":"embedding","field":"body","expected_dims":384}]}}
    , .{ .antfly_provider = local.provider() });
    defer owned.deinit();
    try std.testing.expect(owned.findEntry("owned_producer") != null);
}

pub fn testArtifactBackedEmbeddingTranslation() !void {
    var local = TestLocalDenseProvider{ .dimensions = 384 };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","field":"embedding","embedding_name":"document_chunk_dense_v1","source_artifact_name":"document_chunks_v1","dimension":384,"embedder":{"provider":"antfly","model":"antflydb/clipclap"}}
    , .{});
    defer parsed.deinit();

    const config_json = try translateEmbeddingsIndexConfigJsonWithOptions(std.testing.allocator, "document_vectors", parsed.value, .{ .antfly_provider = local.provider() });
    defer std.testing.allocator.free(config_json);

    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"field\":\"embedding\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"dims\":384") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"embedding_name\":\"document_chunk_dense_v1\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"embedder\":") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"generator\"") == null);

    var managed = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator,
        \\{"document_vectors":{"type":"embeddings","field":"embedding","embedding_name":"document_chunk_dense_v1","source_artifact_name":"document_chunks_v1","dimension":384,"embedder":{"provider":"antfly","model":"antflydb/clipclap"}}}
    , local.provider());
    defer managed.deinit();
    try std.testing.expect(managed.findEntry("document_vectors") != null);
    try std.testing.expect(managed.findEntry("document_chunk_dense_v1") != null);
}

pub fn testArtifactBackedSparseEmbeddingTranslation() !void {
    var local = TestLocalDenseProvider{ .dimensions = 384 };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","sparse":true,"field":"embedding","embedding_name":"document_chunk_sparse_v1","source_artifact_name":"document_chunks_v1","embedder":{"provider":"antfly","model":"antflydb/sparse"}}
    , .{});
    defer parsed.deinit();

    const config_json = try translateEmbeddingsIndexConfigJsonWithOptions(std.testing.allocator, "document_sparse", parsed.value, .{ .antfly_provider = local.provider() });
    defer std.testing.allocator.free(config_json);

    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"field\":\"embedding\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"embedding_name\":\"document_chunk_sparse_v1\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"embedder\":") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"generator\"") == null);

    var managed = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator,
        \\{"document_sparse":{"type":"embeddings","sparse":true,"field":"embedding","embedding_name":"document_chunk_sparse_v1","source_artifact_name":"document_chunks_v1","embedder":{"provider":"antfly","model":"antflydb/sparse"}}}
    , local.provider());
    defer managed.deinit();
    try std.testing.expect(managed.findEntry("document_sparse") != null);
    try std.testing.expect(managed.findEntry("document_chunk_sparse_v1") != null);

    var missing_output = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","sparse":true,"field":"embedding","source_artifact_name":"document_chunks_v1","embedder":{"provider":"antfly","model":"antflydb/sparse"}}
    , .{});
    defer missing_output.deinit();
    try std.testing.expectError(error.InvalidCreateTableRequest, translateEmbeddingsIndexConfigJsonWithOptions(std.testing.allocator, "document_sparse", missing_output.value, .{ .antfly_provider = local.provider() }));

    var conflicting_generator = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","sparse":true,"template":"{{body}}","embedding_name":"document_sparse_v1","embedder":{"provider":"antfly","model":"antflydb/sparse"}}
    , .{});
    defer conflicting_generator.deinit();
    try std.testing.expectError(error.InvalidCreateTableRequest, translateEmbeddingsIndexConfigJsonWithOptions(std.testing.allocator, "document_sparse", conflicting_generator.value, .{ .antfly_provider = local.provider() }));
}

test "managed embedder translates artifact backed embeddings config without generator" {
    try testArtifactBackedEmbeddingTranslation();
}

test "managed embedder translates artifact backed sparse embeddings config without generator" {
    try testArtifactBackedSparseEmbeddingTranslation();
}

test "managed embedder allows equivalent embedding name aliases" {
    var local = TestLocalDenseProvider{ .dimensions = 384 };
    var managed = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator,
        \\{
        \\  "document_vectors_primary":{"type":"embeddings","field":"embedding","embedding_name":"document_chunk_dense_v1","source_artifact_name":"document_chunks_v1","dimension":384,"embedder":{"provider":"antfly","model":"antflydb/clipclap"}},
        \\  "document_vectors_secondary":{"type":"embeddings","field":"embedding","embedding_name":"document_chunk_dense_v1","source_artifact_name":"document_chunks_v1","dimension":384,"embedder":{"provider":"antfly","model":"antflydb/clipclap"}}
        \\}
    , local.provider());
    defer managed.deinit();

    try std.testing.expect(managed.findEntry("document_vectors_primary") != null);
    try std.testing.expect(managed.findEntry("document_vectors_secondary") != null);
    try std.testing.expect(managed.findEntry("document_chunk_dense_v1") != null);
}

test "managed embedder rejects conflicting embedding name aliases" {
    var local = TestLocalDenseProvider{ .dimensions = 384 };
    try std.testing.expectError(error.InvalidManagedEmbeddingIndex, ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator,
        \\{
        \\  "document_vectors_primary":{"type":"embeddings","field":"embedding","embedding_name":"document_chunk_dense_v1","source_artifact_name":"document_chunks_v1","dimension":384,"embedder":{"provider":"antfly","model":"antflydb/clipclap"}},
        \\  "document_vectors_secondary":{"type":"embeddings","field":"embedding","embedding_name":"document_chunk_dense_v1","source_artifact_name":"document_chunks_v1","dimension":384,"embedder":{"provider":"antfly","model":"antflydb/other"}}
        \\}
    , local.provider()));
}

test "managed embedder separates index and artifact lookup namespaces with different configs" {
    var local = TestLocalDenseProvider{ .dimensions = 384 };
    var managed = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator,
        \\{
        \\  "aliased_vectors":{"type":"embeddings","field":"embedding","embedding_name":"document_vectors","source_artifact_name":"document_chunks_v1","dimension":384,"embedder":{"provider":"antfly","model":"antflydb/clipclap"}},
        \\  "document_vectors":{"type":"embeddings","field":"embedding","embedding_name":"document_vectors_v2","source_artifact_name":"document_chunks_v1","dimension":384,"embedder":{"provider":"antfly","model":"antflydb/other"}}
        \\}
    , local.provider());
    defer managed.deinit();

    // Neither namespace may depend on the catalog's insertion order.
    for (0..2) |_| {
        try std.testing.expectEqualStrings("antflydb/other", managed.findQueryEntry("document_vectors").?.model);
        try std.testing.expectEqualStrings("antflydb/clipclap", managed.findArtifactEntry("document_vectors").?.model);
        try std.testing.expectEqualStrings("antflydb/clipclap", managed.findQueryEntry("aliased_vectors").?.model);
        try std.testing.expectEqualStrings("antflydb/other", managed.findArtifactEntry("document_vectors_v2").?.model);
        std.mem.reverse(ManagedEmbeddingEntry, managed.entries);
    }
}

test "managed embedder decision functions embedding grant covers local discovery, text and media" {
    const Gate = struct {
        remaining: usize = 0,

        fn check(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.remaining == 0) return error.Forbidden;
            self.remaining -= 1;
        }

        fn parts(raw: *anyopaque, a: std.mem.Allocator, name: []const u8, _: []const template_mod.ContentPart) ![][]f32 {
            return TestLocalDenseProvider.dense(raw, a, name, &.{"media"});
        }

        fn raster(raw: *anyopaque, a: std.mem.Allocator, name: []const u8, _: []const antfly_image.BorrowedRasterAttachment, _: EmbeddingRequestContext) ![][]f32 {
            return TestLocalDenseProvider.dense(raw, a, name, &.{"image"});
        }

        fn discover(raw: *anyopaque, _: std.mem.Allocator, _: []const u8, _: inference_work.Task) !inference_work.InferenceCapabilities {
            const local: *TestLocalDenseProvider = @ptrCast(@alignCast(raw));
            local.calls += 1;
            return error.ResourceTemporarilyUnavailable;
        }
    };

    const t = std.testing;
    const a = t.allocator;
    var gate = Gate{};
    var local = TestLocalDenseProvider{ .dimensions = 2 };
    var provider = local.provider();
    provider.embed_dense_parts = Gate.parts;
    provider.embed_dense_rasters = Gate.raster;
    provider.model_capabilities = Gate.discover;
    var entries = [_]ManagedEmbeddingEntry{.{
        .alloc = a,
        .index_name = @constCast("private"),
        .provider = .antfly,
        .model = @constCast("model"),
        .base_url = @constCast("antfly:embedded"),
        .dimensions = 2,
        .io = t.io,
        .declared_inputs = .{ .text = true, .image = true },
        .antfly_provider = provider,
        .guarded_attempt = .{ .guard = .{ .ptr = &gate, .check = Gate.check }, .quota = null },
    }};
    var managed = ManagedEmbedder{ .alloc = a, .entries = &entries };
    const entry = &entries[0];
    const items = [_]template_mod.ContentPart{.{ .text = "private text" }};
    const rasters = [_]antfly_image.BorrowedRasterAttachment{.{ .width = 1, .height = 1, .stride_bytes = 4, .bytes = &.{ 1, 2, 3, 4 } }};

    // Zero permits must stop every callback. One permits the call but
    // withholds all results, including a provider's retryable failure.
    for ([_]usize{ 0, 1 }) |passes| {
        gate.remaining = passes;
        try t.expectError(error.Forbidden, ManagedEmbedder.discoveredEmbeddingLeaseForEntry(entry, a));
        gate.remaining = passes;
        try t.expectError(error.Forbidden, embedBatchWithEntryForTaskOnce(a, entry, &.{"private"}, 2, .retrieval_document));
        gate.remaining = passes;
        try t.expectError(error.Forbidden, embedSparseBatchForTask(a, entry, &.{"private"}, .retrieval_document));
        gate.remaining = passes;
        try t.expectError(error.Forbidden, embedWithEntryPartsForTaskOnce(a, entry, &items, 2, .retrieval_document));
        gate.remaining = passes;
        try t.expectError(error.Forbidden, embedPartItemsWithEntry(a, entry, &items, 2, ManagedEmbedder.serialEmbeddingPlan()));
        gate.remaining = passes;
        try t.expectError(error.Forbidden, ManagedEmbedder.embedDenseRasterItemsControlled(&managed, a, "private", &rasters, 2, null));
        try t.expectEqual(5 * passes, local.calls);
        try t.expectEqual(passes, local.sparse_calls);
    }
}

test "decision functions embedding grant applies before dimension probes" {
    const Gate = struct {
        fn deny(_: *anyopaque) !void {
            return error.Forbidden;
        }
    };
    var local = TestLocalDenseProvider{ .dimensions = 3 };
    try std.testing.expectError(error.Forbidden, ManagedEmbedder.initFromIndexesJsonWithOptions(std.testing.allocator,
        \\{"gateway":{"type":"embeddings","field":"text","embedder":{"provider":"antfly","model":"antflydb/clipclap"}}}
    , .{ .antfly_provider = local.provider(), .admission_guard = .{ .ptr = &local, .check = Gate.deny } }));
    try std.testing.expectEqual(@as(usize, 0), local.calls);
}

test "managed embedder translates managed embeddings config with probed dimension" {
    var local = TestLocalDenseProvider{ .dimensions = 3 };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","field":"body","embedder":{"provider":"antfly","model":"antflydb/clipclap"}}
    , .{});
    defer parsed.deinit();

    const config_json = try translateEmbeddingsIndexConfigJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{ .antfly_provider = local.provider() });
    defer std.testing.allocator.free(config_json);

    try std.testing.expectEqual(@as(usize, 1), local.calls);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"dims\":3") != null);
}

test "managed embedder normalizes missing dimension from probe result" {
    var local = TestLocalDenseProvider{ .dimensions = 3 };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","field":"body","embedder":{"provider":"antfly","model":"antflydb/clipclap"}}
    , .{});
    defer parsed.deinit();

    const normalized = (try normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{ .antfly_provider = local.provider() })) orelse return error.TestUnexpectedResult;
    defer std.testing.allocator.free(normalized);

    try std.testing.expectEqual(@as(usize, 1), local.calls);
    try std.testing.expect(std.mem.indexOf(u8, normalized, "\"dimension\":3") != null);

    var normalized_parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, normalized, .{});
    defer normalized_parsed.deinit();
    const config_json = try translateEmbeddingsIndexConfigJson(std.testing.allocator, "semantic_idx", normalized_parsed.value);
    defer std.testing.allocator.free(config_json);
    try std.testing.expectEqual(@as(usize, 1), local.calls);
}

test "managed embedder validates sparse config with probe during normalization" {
    var local = TestLocalDenseProvider{ .dimensions = 3 };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","field":"body","sparse":true,"embedder":{"provider":"antfly","model":"antflydb/clipclap"}}
    , .{});
    defer parsed.deinit();

    const normalized = try normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "sparse_idx", parsed.value, .{ .antfly_provider = local.provider() });
    defer if (normalized) |value| std.testing.allocator.free(value);
    try std.testing.expect(normalized != null);
    try std.testing.expect(std.mem.indexOf(u8, normalized.?, "\"semantic_producer\"") != null);
    try std.testing.expectEqual(@as(usize, 1), local.sparse_calls);
    var normalized_parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, normalized.?, .{});
    defer normalized_parsed.deinit();
    try std.testing.expect(normalized_parsed.value.object.get("dimension") == null);
    const identity = normalized_parsed.value.object.get("semantic_producer") orelse return error.TestUnexpectedResult;
    try ant_json.testing.expectSubsetJsonText(std.testing.allocator,
        \\{"provider":"antfly","model":"antflydb/clipclap","sparse":true,"endpoint":"antfly:embedded"}
    , identity.string);
    // A normalized catalog entry preserves its admitted identity on replay.
    const replay = try normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "sparse_idx", normalized_parsed.value, .{ .antfly_provider = local.provider() });
    defer if (replay) |owned| std.testing.allocator.free(owned);
    try std.testing.expect(replay == null);
}

test "managed embedder translates typed distance metric and embedder dimensions" {
    var local = TestLocalDenseProvider{ .dimensions = 3 };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","field":"body","distance_metric":"l2_squared","embedder":{"provider":"antfly","model":"antflydb/clipclap","dimensions":3}}
    , .{});
    defer parsed.deinit();

    const config_json = try translateEmbeddingsIndexConfigJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{ .antfly_provider = local.provider() });
    defer std.testing.allocator.free(config_json);

    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"dims\":3") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"metric\":\"l2_squared\"") != null);
}

test "managed embedder translates template-based embeddings config into db generator config" {
    var local = TestLocalDenseProvider{ .dimensions = 384 };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","template":"{{title}} {{body}}","dimension":384,"embedder":{"provider":"antfly","model":"antflydb/clipclap"}}
    , .{});
    defer parsed.deinit();

    const config_json = try translateEmbeddingsIndexConfigJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{ .antfly_provider = local.provider() });
    defer std.testing.allocator.free(config_json);

    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"source_template\":\"{{title}} {{body}}\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"source_field\":\"body\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"generator\":{\"kind\":\"dense_embedding\"") != null);
}

test "managed embedder translates external sparse embeddings config" {
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","external":true,"sparse":true}
    , .{});
    defer parsed.deinit();

    const config_json = try translateEmbeddingsIndexConfigJson(std.testing.allocator, "semantic_idx", parsed.value);
    defer std.testing.allocator.free(config_json);

    try std.testing.expectEqualStrings("{\"field\":\"embedding\",\"external\":true}", config_json);
}

test "managed embedder translates chunker config into db generator config" {
    var local = TestLocalDenseProvider{ .dimensions = 384 };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","field":"body","dimension":384,"embedder":{"provider":"antfly","model":"antflydb/clipclap"},"chunker":{"provider":"antfly","model":"fixed-bert-tokenizer","text":{"target_tokens":128,"overlap_tokens":16,"separator":"\n\n"}}}
    , .{});
    defer parsed.deinit();

    const config_json = try translateEmbeddingsIndexConfigJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{ .antfly_provider = local.provider() });
    defer std.testing.allocator.free(config_json);

    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"artifact_name\":\"semantic_idx_chunks\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"chunker\":") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"provider\":\"antfly\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"model\":\"fixed-bert-tokenizer\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"target_tokens\":128") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"overlap_tokens\":16") != null);
}

test "managed embedder preserves chunker full text config" {
    var local = TestLocalDenseProvider{ .dimensions = 384 };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator,
        \\{"type":"embeddings","field":"body","dimension":384,"embedder":{"provider":"antfly","model":"antflydb/clipclap"},"chunker":{"provider":"antfly","store_chunks":false,"full_text_index":{},"text":{"target_tokens":128,"overlap_tokens":16}}}
    , .{});
    defer parsed.deinit();

    const config_json = try translateEmbeddingsIndexConfigJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{ .antfly_provider = local.provider() });
    defer std.testing.allocator.free(config_json);

    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"chunker\":") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"full_text_index\":{}") != null);
}

test "managed embedder openrouter defaults and credential identity stay separate from openai" {
    const alloc = std.testing.allocator;
    var managed = try ManagedEmbedder.initFromIndexesJson(alloc,
        \\{"router":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"openrouter","model":"openai/text-embedding-3-small"}},"custom":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"openrouter","model":"openai/text-embedding-3-small","url":"https://gateway.example/api/v1/","api_key":"${secret:team.router}"}}}
    );
    defer managed.deinit();
    const router = managed.findQueryEntry("router") orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(ProviderKind.openrouter, router.provider);
    try std.testing.expectEqualStrings("https://openrouter.ai/api/v1", router.base_url);
    try std.testing.expectEqualStrings("openrouter.api_key", router.api_key.?.provider_default);
    const custom = managed.findQueryEntry("custom") orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("https://gateway.example/api/v1", custom.base_url);
    try std.testing.expectEqualStrings("team.router", custom.api_key.?.secret_ref);
    const identity = managedEmbeddingEndpointIdentity(custom);
    try std.testing.expectEqual(provider_limits.Provider.openrouter, identity.provider);
    var openai_entry = custom.requestOverlay(alloc);
    openai_entry.provider = .openai;
    const router_key = try managed.queryCacheKey("custom", .principal, "alice", "same query");
    const openai = ManagedEmbedder{ .alloc = alloc, .entries = (&openai_entry)[0..1] };
    const openai_key = try openai.queryCacheKey("custom", .principal, "alice", "same query");
    try std.testing.expect(!std.mem.eql(u8, &router_key, &openai_key));
}

test "managed embedder openrouter probes dimensions and embeds queries and document batches" {
    const alloc = std.testing.allocator;
    const FakeApp = struct {
        fn executor() http_common.RequestExecutor {
            return .{ .ptr = undefined, .vtable = &.{ .execute = execute } };
        }

        fn execute(_: *anyopaque, response_alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            try std.testing.expectEqual(http_common.Method.POST, req.method);
            try std.testing.expectEqualStrings("/openrouter/embeddings", req.uri);
            try std.testing.expectEqualStrings("Bearer router-test-key", req.authorization orelse req.header("authorization") orelse "");
            var body = try std.json.parseFromSlice(std.json.Value, response_alloc, req.body, .{});
            defer body.deinit();
            const object = body.value.object;
            try std.testing.expectEqualStrings("openai/text-embedding-3-small", object.get("model").?.string);
            const inputs = object.get("input").?.array.items;
            if (!std.mem.eql(u8, inputs[0].string, dimension_probe_text)) {
                try std.testing.expectEqual(@as(i64, 3), object.get("dimensions").?.integer);
            }
            var response = std.ArrayList(u8).empty;
            defer response.deinit(response_alloc);
            try response.appendSlice(response_alloc, "{\"data\":[");
            for (inputs, 0..) |_, i| {
                if (i > 0) try response.append(response_alloc, ',');
                try response.appendSlice(response_alloc, "{\"embedding\":[0.125,0.25,0.5]}");
            }
            try response.appendSlice(response_alloc, "]}");
            return .{
                .status = 200,
                .content_type = try response_alloc.dupe(u8, "application/json"),
                .body = try response.toOwnedSlice(response_alloc),
            };
        }
    };
    var listener = std_http_listener.StdHttpListener.init(alloc, .{}, FakeApp.executor());
    defer listener.deinit();
    try listener.start();
    const base_uri = try listener.baseUri(alloc);
    defer alloc.free(base_uri);
    const config = try std.fmt.allocPrint(alloc,
        \\{{"type":"embeddings","field":"body","embedder":{{"provider":"openrouter","model":"openai/text-embedding-3-small","url":"{s}/openrouter/","api_key":"router-test-key"}}}}
    , .{base_uri});
    defer alloc.free(config);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, config, .{});
    defer parsed.deinit();
    const normalized = (try normalizeEmbeddingsIndexDimensionJsonWithOptions(alloc, "semantic_idx", parsed.value, .{})) orelse return error.TestUnexpectedResult;
    defer alloc.free(normalized);
    var normalized_parsed = try std.json.parseFromSlice(std.json.Value, alloc, normalized, .{});
    defer normalized_parsed.deinit();
    try std.testing.expectEqual(@as(i64, 3), normalized_parsed.value.object.get("dimension").?.integer);
    const semantic = try embeddingSemanticProducerJsonAlloc(alloc, parsed.value);
    defer alloc.free(semantic);
    try validateCatalogOwnerSemanticIdentity(alloc, .{
        .sparse = false,
        .dimensions = 3,
        .semantic_producer_json = semantic,
        .index_value = normalized_parsed.value,
    });
    var identity = try std.json.parseFromSlice(std.json.Value, alloc, semantic, .{});
    defer identity.deinit();
    try std.testing.expectEqualStrings("openrouter", identity.value.object.get("provider").?.string);
    try std.testing.expect(std.mem.endsWith(u8, identity.value.object.get("endpoint").?.string, "/openrouter"));
    const indexes = try std.fmt.allocPrint(alloc, "{{\"semantic_idx\":{s}}}", .{normalized});
    defer alloc.free(indexes);
    var managed = try ManagedEmbedder.initFromIndexesJson(alloc, indexes);
    defer managed.deinit();
    const query = try managed.embedQuery(alloc, "semantic_idx", "alpha concept");
    defer alloc.free(query);
    try std.testing.expectEqualSlices(f32, &.{ 0.125, 0.25, 0.5 }, query);
    const entry = managed.findQueryEntry("semantic_idx") orelse return error.TestUnexpectedResult;
    const documents = try embedBatchWithEntryForTask(alloc, entry, &.{ "first document", "second document" }, 3, .retrieval_document);
    defer db_embedder.freeDenseEmbeddingBatch(alloc, documents);
    try std.testing.expectEqual(@as(usize, 2), documents.len);
    for (documents) |vector| try std.testing.expectEqualSlices(f32, &.{ 0.125, 0.25, 0.5 }, vector);
    try std.testing.expectError(error.UnsupportedEmbeddingProvider, embedSparseBatchWithEntry(alloc, entry, &.{"text"}));
}

test "managed embedder calls openai compatible embeddings endpoint" {
    const FakeApp = struct {
        fn executor() http_common.RequestExecutor {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            try std.testing.expectEqual(http_common.Method.POST, req.method);
            try std.testing.expect(std.mem.endsWith(u8, req.uri, "/v1/embeddings"));
            try std.testing.expect(std.mem.indexOf(u8, req.body, "\"model\":\"text-embedding-3-small\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, req.body, "\"dimensions\":3") != null);
            return .{
                .status = 200,
                .content_type = try alloc.dupe(u8, "application/json"),
                .body = try alloc.dupe(u8,
                    \\{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.125,0.25,0.5]}],"model":"text-embedding-3-small","usage":{"prompt_tokens":1,"total_tokens":1}}
                ),
            };
        }
    };

    var listener = std_http_listener.StdHttpListener.init(std.testing.allocator, .{}, FakeApp.executor());
    defer listener.deinit();
    try listener.start();

    const base_uri = try listener.baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_uri);

    const indexes_json = try std.fmt.allocPrint(std.testing.allocator,
        \\{{"semantic_idx":{{"type":"embeddings","field":"body","dimension":3,"embedder":{{"provider":"openai","model":"text-embedding-3-small","url":"{s}"}}}}}}
    , .{base_uri});
    defer std.testing.allocator.free(indexes_json);

    var managed = try ManagedEmbedder.initFromIndexesJson(std.testing.allocator, indexes_json);
    defer managed.deinit();

    const vector = try managed.embedQuery(std.testing.allocator, "semantic_idx", "alpha concept");
    defer std.testing.allocator.free(vector);

    try std.testing.expectEqual(@as(usize, 3), vector.len);
    try std.testing.expectEqual(@as(f32, 0.125), vector[0]);
    try std.testing.expectEqual(@as(f32, 0.5), vector[2]);
}

pub fn testRemoteEmbeddingCancellation() !void {
    const alloc = std.testing.allocator;
    const DelayedApp = struct {
        entered: std.atomic.Value(bool) = .init(false),
        release: std.atomic.Value(bool) = .init(false),
        completed: std.atomic.Value(bool) = .init(false),

        fn waitEntered(self: *@This(), done: *const std.atomic.Value(bool)) !void {
            const deadline = monotonicNowNs() + 5 * std.time.ns_per_s;
            while (!self.entered.load(.acquire)) {
                if (done.load(.acquire)) return error.InferenceFinishedBeforeDispatch;
                if (monotonicNowNs() >= deadline) return error.Timeout;
                std.atomic.spinLoopHint();
            }
        }

        fn executor(self: *@This()) http_common.RequestExecutor {
            return .{ .ptr = self, .vtable = &.{ .execute = execute } };
        }

        fn execute(ptr: *anyopaque, response_alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (req.method == .GET) return .{
                .status = 200,
                .content_type = try response_alloc.dupe(u8, "application/json"),
                .body = try response_alloc.dupe(u8, "{\"embedders\":{\"antflydb/clipclap\":{}}}"),
            };
            try std.testing.expectEqual(http_common.Method.POST, req.method);
            try std.testing.expect(
                std.mem.endsWith(u8, req.uri, "/v1/embeddings") or
                    std.mem.endsWith(u8, req.uri, "/embed"),
            );
            self.entered.store(true, .release);
            while (!self.release.load(.acquire)) std.atomic.spinLoopHint();
            self.completed.store(true, .release);
            return .{
                .status = 200,
                .content_type = try response_alloc.dupe(u8, "application/json"),
                .body = try response_alloc.dupe(u8,
                    \\{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.125,0.25,0.5]}]}
                ),
            };
        }
    };

    var app = DelayedApp{};
    var listener = std_http_listener.StdHttpListener.init(alloc, .{}, app.executor());
    defer {
        app.release.store(true, .release);
        listener.deinit();
    }
    try listener.start();
    const base_uri = try listener.baseUri(alloc);
    defer alloc.free(base_uri);

    const indexes_json = try std.fmt.allocPrint(alloc,
        \\{{"semantic_idx":{{"type":"embeddings","field":"body","dimension":3,"embedder":{{"provider":"openai","model":"text-embedding-3-small","url":"{s}"}}}}}}
    , .{base_uri});
    defer alloc.free(indexes_json);

    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var cancellation = std.atomic.Value(bool).init(false);
    var managed = try ManagedEmbedder.initFromIndexesJsonWithOptions(alloc, indexes_json, .{
        .io = io_impl.io(),
        .cancellation = CancellationToken.fromAtomic(&cancellation),
    });
    defer managed.deinit();

    const Worker = struct {
        fn run(target: *ManagedEmbedder, err_out: *?anyerror, done: *std.atomic.Value(bool)) void {
            defer done.store(true, .release);
            const vector = target.embedQuery(alloc, "semantic_idx", "alpha concept") catch |err| {
                err_out.* = err;
                return;
            };
            alloc.free(vector);
            err_out.* = error.TestUnexpectedResult;
        }
    };
    var err_out: ?anyerror = null;
    var done = std.atomic.Value(bool).init(false);
    var worker = try std.testing.io.concurrent(Worker.run, .{ &managed, &err_out, &done });
    app.waitEntered(&done) catch |err| {
        app.release.store(true, .release);
        worker.await(std.testing.io);
        return err_out orelse err;
    };

    const started_ns = monotonicNowNs();
    cancellation.store(true, .release);
    worker.await(std.testing.io);
    const elapsed_ns = monotonicNowNs() - started_ns;
    app.release.store(true, .release);
    while (!app.completed.load(.acquire)) std.atomic.spinLoopHint();

    try std.testing.expectEqual(error.Cancelled, err_out.?);
    try std.testing.expect(elapsed_ns < 250 * std.time.ns_per_ms);

    // Multimodal Antfly requests use a distinct provider path from dense text
    // batches. It must carry the same runtime lifecycle cancellation or a
    // ClipClap invocation can pin synchronous index activation until its full
    // transport deadline.
    app.entered.store(false, .release);
    app.release.store(false, .release);
    app.completed.store(false, .release);
    const antfly_indexes_json = try std.fmt.allocPrint(alloc,
        \\{{"visual_idx":{{"type":"embeddings","field":"image","dimension":3,"embedder":{{"provider":"antfly","model":"antflydb/clipclap","api_url":"{s}"}}}}}}
    , .{base_uri});
    defer alloc.free(antfly_indexes_json);
    var parts_cancellation = std.atomic.Value(bool).init(false);
    var multimodal = try ManagedEmbedder.initFromIndexesJsonWithOptions(alloc, antfly_indexes_json, .{
        .io = io_impl.io(),
        .cancellation = CancellationToken.fromAtomic(&parts_cancellation),
    });
    defer multimodal.deinit();

    const PartsWorker = struct {
        fn run(target: *ManagedEmbedder, err_out_ptr: *?anyerror, finished: *std.atomic.Value(bool)) void {
            defer finished.store(true, .release);
            const parts = [_]template_mod.ContentPart{.{
                .media_url = "data:image/png;base64,iVBORw0KGgoAAAAASUhEUgAAAAIAAAAD",
            }};
            const vector = target.denseInterface().embedDenseParts(
                alloc,
                "visual_idx",
                &parts,
                3,
            ) catch |err| {
                err_out_ptr.* = err;
                return;
            };
            alloc.free(vector);
            err_out_ptr.* = error.TestUnexpectedResult;
        }
    };
    err_out = null;
    done.store(false, .release);
    var parts_worker = try std.testing.io.concurrent(PartsWorker.run, .{ &multimodal, &err_out, &done });
    app.waitEntered(&done) catch |err| {
        app.release.store(true, .release);
        parts_worker.await(std.testing.io);
        return err_out orelse err;
    };

    const parts_started_ns = monotonicNowNs();
    parts_cancellation.store(true, .release);
    parts_worker.await(std.testing.io);
    const parts_elapsed_ns = monotonicNowNs() - parts_started_ns;
    app.release.store(true, .release);
    while (!app.completed.load(.acquire)) std.atomic.spinLoopHint();

    try std.testing.expectEqual(error.Cancelled, err_out.?);
    try std.testing.expect(parts_elapsed_ns < 250 * std.time.ns_per_ms);
}

pub fn testFileBackedApiKeyRotation() !void {
    const alloc = std.testing.allocator;
    const AuthCaptureApp = struct {
        alloc: std.mem.Allocator,
        mutex: std.atomic.Mutex = .unlocked,
        headers: [5]?[]u8 = @splat(null),
        count: usize = 0,

        pub fn deinit(self: *@This()) void {
            for (&self.headers) |*header| {
                if (header.*) |value| self.alloc.free(value);
                header.* = null;
            }
        }

        fn executor(self: *@This()) http_common.RequestExecutor {
            return .{
                .ptr = self,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        fn execute(ptr: *anyopaque, response_alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const auth = req.authorization orelse req.header("authorization") orelse "";
            platform_sync.lockYielding(&self.mutex);
            defer self.mutex.unlock();
            const index = self.count;
            if (index < self.headers.len) {
                if (self.headers[index]) |value| self.alloc.free(value);
                self.headers[index] = try self.alloc.dupe(u8, auth);
            }
            self.count += 1;

            return .{
                .status = 200,
                .content_type = try response_alloc.dupe(u8, "application/json"),
                .body = try response_alloc.dupe(u8,
                    \\{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.125,0.25,0.5]}],"model":"text-embedding-3-small","usage":{"prompt_tokens":1,"total_tokens":1}}
                ),
            };
        }

        fn expectHeader(self: *@This(), index: usize, expected: []const u8) !void {
            platform_sync.lockYielding(&self.mutex);
            defer self.mutex.unlock();
            try std.testing.expect(index < self.count);
            try std.testing.expectEqualStrings(expected, self.headers[index] orelse return error.TestUnexpectedResult);
        }
    };

    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const directory = try tmp.dir.realPathFileAlloc(io_impl.io(), ".", alloc);
    defer alloc.free(directory);
    const store_path = try std.fs.path.join(alloc, &.{ directory, "secrets.json" });
    defer alloc.free(store_path);

    try std.Io.Dir.cwd().writeFile(io_impl.io(), .{
        .sub_path = store_path,
        .data = "{\"secrets\":[{\"key\":\"openai.api_key\",\"value\":\"first-key\",\"created_at_ns\":1,\"updated_at_ns\":1}]}",
    });

    var secret_store = try common_secrets.FileStore.initWithIo(alloc, io_impl.io(), store_path);
    defer secret_store.deinit();

    var app = AuthCaptureApp{ .alloc = alloc };
    defer app.deinit();
    var listener = std_http_listener.StdHttpListener.init(alloc, .{}, app.executor());
    defer listener.deinit();
    try listener.start();

    const base_uri = try listener.baseUri(alloc);
    defer alloc.free(base_uri);

    const indexes_json = try std.fmt.allocPrint(alloc,
        \\{{"semantic_idx":{{"type":"embeddings","field":"body","dimension":3,"embedder":{{"provider":"openai","model":"text-embedding-3-small","url":"{s}","api_key":"${{secret:openai.api_key}}"}}}}}}
    , .{base_uri});
    defer alloc.free(indexes_json);

    var managed = try ManagedEmbedder.initFromIndexesJsonWithOptions(alloc, indexes_json, .{
        .secret_store = &secret_store,
        .deadline_ns = monotonicNowNs() + 30 * std.time.ns_per_s,
    });
    defer managed.deinit();
    const first_cache_key = try managed.queryCacheKey("semantic_idx", .principal, "alice", "same query");

    const env_indexes_json = try std.fmt.allocPrint(alloc,
        \\{{"semantic_idx":{{"type":"embeddings","field":"body","dimension":3,"embedder":{{"provider":"openai","model":"text-embedding-3-small","url":"{s}","api_key":"${{env:OPENAI_API_KEY}}"}}}}}}
    , .{base_uri});
    defer alloc.free(env_indexes_json);
    var env_managed = try ManagedEmbedder.initFromIndexesJsonWithOptions(alloc, env_indexes_json, .{
        .secret_store = &secret_store,
    });
    defer env_managed.deinit();
    const env_cache_key = try env_managed.queryCacheKey("semantic_idx", .principal, "alice", "same query");

    // Store rotation must not invalidate sources that do not use the store,
    // even if an unused api_key reference is configured for a cloud provider.
    const independent_sources = [_]struct {
        provider: ProviderKind,
        api_key: ?common_secrets.SecretValue,
        credentials_path: []const u8 = "",
    }{
        .{ .provider = .openai, .api_key = .{ .literal = @constCast("literal-key") } },
        .{ .provider = .openai, .api_key = null },
        .{ .provider = .vertex, .api_key = .{ .secret_ref = @constCast("unused") } },
        .{ .provider = .vertex, .api_key = null, .credentials_path = "credentials.json" },
        .{ .provider = .bedrock, .api_key = .{ .secret_ref = @constCast("unused") } },
        .{ .provider = .ollama, .api_key = .{ .secret_ref = @constCast("unused") } },
    };
    // These are borrowed, stack-owned entries: only query identity is tested.
    var independent_entries: [independent_sources.len]ManagedEmbeddingEntry = undefined;
    var independent_keys: [independent_sources.len][32]u8 = undefined;
    for (independent_sources, &independent_entries, &independent_keys) |source, *entry, *key| {
        entry.* = .{
            .alloc = alloc,
            .index_name = @constCast("semantic_idx"),
            .provider = source.provider,
            .model = @constCast("model"),
            .base_url = @constCast(base_uri),
            .dimensions = 3,
            .api_key = source.api_key,
            .credentials_path = @constCast(source.credentials_path),
            .secret_store = &secret_store,
        };
        const independent = ManagedEmbedder{ .alloc = alloc, .entries = entry[0..1] };
        key.* = try independent.queryCacheKey("semantic_idx", .principal, "alice", "same query");
    }

    const first = try managed.embedQuery(alloc, "semantic_idx", "alpha concept");
    defer alloc.free(first);
    try app.expectHeader(0, "Bearer first-key");
    const documents = try managed.denseInterface().embedDenseBatch(alloc, "semantic_idx", &.{"document"}, 3);
    defer db_embedder.freeDenseEmbeddingBatch(alloc, documents);
    try app.expectHeader(1, "Bearer first-key");

    // Planned calls own invocation-local authorization caches. Seed the
    // configured owner's cache explicitly so the rotation assertions below
    // still prove overlays never copy or mutate its storage or mutex.
    const owner_header = (try optionalBearerAuthHeaderOwned(&managed.entries[0], alloc, &managed.entries[0].api_key.?)).?;
    defer alloc.free(owner_header);
    try std.testing.expectEqualStrings("Bearer first-key", owner_header);

    try std.Io.Dir.cwd().writeFile(io_impl.io(), .{
        .sub_path = store_path,
        .data = "{\"secrets\":[{\"key\":\"openai.api_key\",\"value\":\"second-key-longer\",\"created_at_ns\":1,\"updated_at_ns\":2}]}",
    });

    _ = try secret_store.refreshIfChanged();
    const rotated_cache_key = try managed.queryCacheKey("semantic_idx", .principal, "alice", "same query");
    try std.testing.expect(!std.mem.eql(u8, &first_cache_key, &rotated_cache_key));
    const rotated_env_cache_key = try env_managed.queryCacheKey("semantic_idx", .principal, "alice", "same query");
    try std.testing.expectEqualSlices(u8, &env_cache_key, &rotated_env_cache_key);
    for (&independent_entries, &independent_keys) |*entry, *key| {
        const independent = ManagedEmbedder{ .alloc = alloc, .entries = entry[0..1] };
        const rotated = try independent.queryCacheKey("semantic_idx", .principal, "alice", "same query");
        try std.testing.expectEqualSlices(u8, key, &rotated);
    }

    const second = try managed.embedQuery(alloc, "semantic_idx", "beta concept");
    defer alloc.free(second);
    try app.expectHeader(2, "Bearer second-key-longer");

    // Context callbacks must not copy the owner's cached header or mutex.
    // A different request allocator also proves cache allocation and cleanup
    // stay in the same ownership domain across credential rotation.
    var request_arena = std.heap.ArenaAllocator.init(alloc);
    defer request_arena.deinit();
    const request_alloc = request_arena.allocator();
    const context: RequestContext = .{ .io = io_impl.io(), .deadline_ns = null, .cancellation = null };
    const batch = try managed.denseInterface().embedDenseBatchWithContext(request_alloc, "semantic_idx", &.{"updated document"}, 3, context);
    defer db_embedder.freeDenseEmbeddingBatch(request_alloc, batch);
    try app.expectHeader(3, "Bearer second-key-longer");
    const single = try managed.denseInterface().embedDenseWithContext(request_alloc, "semantic_idx", "another document", 3, context);
    defer request_alloc.free(single);
    try app.expectHeader(4, "Bearer second-key-longer");
    try std.testing.expectEqualStrings("Bearer first-key", managed.entries[0].auth_header_cache.header.?);
}

test "managed embedder query templates retry media capacity and do not multiply text retries" {
    const Harness = struct {
        parts_calls: usize = 0,
        text_calls: usize = 0,
        fn texts(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.text_calls += 1;
            return error.ResourceTemporarilyUnavailable;
        }
        fn sparse(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) ![]db_embedder.SparseEmbedding {
            return error.TestUnexpectedResult;
        }
        fn legacyParts(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const template_mod.ContentPart) ![][]f32 {
            return error.TestUnexpectedResult;
        }
        fn parts(ptr: *anyopaque, alloc: std.mem.Allocator, _: []const u8, _: []const template_mod.ContentPart, context: EmbeddingRequestContext) ![][]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try context.check();
            self.parts_calls += 1;
            if (self.parts_calls == 1) return error.ResourceTemporarilyUnavailable;
            const out = try alloc.alloc([]f32, 1);
            errdefer alloc.free(out);
            out[0] = try alloc.dupe(f32, &.{ 0.125, 0.25, 0.5 });
            return out;
        }
    };
    const alloc = std.testing.allocator;
    var harness = Harness{};
    var entries = [_]ManagedEmbeddingEntry{.{
        .alloc = alloc,
        .index_name = @constCast("semantic"),
        .provider = .antfly,
        .model = @constCast("model"),
        .base_url = @constCast("antfly:embedded"),
        .dimensions = 3,
        .io = std.testing.io,
        .deadline_ns = monotonicNowNs() + 8 * std.time.ns_per_s,
        .declared_inputs = .{ .text = true, .image = true },
        .antfly_provider = .{
            .ptr = &harness,
            .embed_dense_texts = Harness.texts,
            .embed_sparse_texts = Harness.sparse,
            .embed_dense_parts = Harness.legacyParts,
            .embed_dense_parts_with_context = Harness.parts,
        },
    }};
    const managed = ManagedEmbedder{ .alloc = alloc, .entries = &entries };
    const vector = try managed.embedQueryWithTemplate(alloc, "semantic", "ignored", "Maxwell");
    defer alloc.free(vector);
    try std.testing.expectEqualSlices(f32, &.{ 0.125, 0.25, 0.5 }, vector);
    try std.testing.expectEqual(@as(usize, 2), harness.parts_calls);
    try std.testing.expectEqual(@as(usize, 0), harness.text_calls);
    entries[0].declared_inputs = null;
    entries[0].deadline_ns = monotonicNowNs() + 8 * std.time.ns_per_s;
    try std.testing.expectError(error.EmbedTransientFailure, managed.embedQueryWithTemplate(alloc, "semantic", "ignored", "Maxwell"));
    try std.testing.expectEqual(@as(usize, 4), harness.text_calls);
}

test "managed embedder single query embeddings reject surplus vectors and release the response" {
    const alloc = std.testing.allocator;
    const vectors = try alloc.alloc([]const f32, 2);
    vectors[0] = try alloc.dupe(f32, &.{ 1, 2, 3 });
    vectors[1] = try alloc.dupe(f32, &.{ 4, 5, 6 });
    try std.testing.expectError(error.InvalidEmbeddingResponse, singleDenseVectorAlloc(alloc, vectors));
}

test "managed embedder surfaces rate-limited openai compatible responses as retryable" {
    const FakeApp = struct {
        fn executor() http_common.RequestExecutor {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            try std.testing.expectEqual(http_common.Method.POST, req.method);
            try std.testing.expect(std.mem.endsWith(u8, req.uri, "/v1/embeddings"));
            return .{
                .status = 429,
                .content_type = try alloc.dupe(u8, "application/json"),
                .body = try alloc.dupe(u8, "{\"error\":{\"message\":\"rate limited\"}}"),
            };
        }
    };

    var listener = std_http_listener.StdHttpListener.init(std.testing.allocator, .{}, FakeApp.executor());
    defer listener.deinit();
    try listener.start();

    const base_uri = try listener.baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_uri);

    const indexes_json = try std.fmt.allocPrint(std.testing.allocator,
        \\{{"semantic_idx":{{"type":"embeddings","field":"body","dimension":3,"embedder":{{"provider":"openai","model":"text-embedding-3-small","url":"{s}"}}}}}}
    , .{base_uri});
    defer std.testing.allocator.free(indexes_json);

    var managed = try ManagedEmbedder.initFromIndexesJson(std.testing.allocator, indexes_json);
    defer managed.deinit();

    try std.testing.expectError(error.EmbedRateLimited, managed.embedQuery(std.testing.allocator, "semantic_idx", "alpha concept"));
}

test "managed embedder retries query model capacity and keeps cancellation and deadline bounded" {
    const App = struct {
        calls: std.atomic.Value(usize) = .init(0),
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const first = self.calls.fetchAdd(1, .acq_rel) == 0;
            return .{
                .status = if (first) 503 else 200,
                .content_type = try alloc.dupe(u8, "application/json"),
                .body = try alloc.dupe(u8, if (first)
                    "{\"error\":\"MODEL_RESOURCE_BUSY\",\"retryable\":true,\"retry_after_ms\":1000}"
                else
                    "{\"data\":[{\"index\":0,\"embedding\":[0.125,0.25,0.5]}]}"),
            };
        }
    };
    var app = App{};
    const alloc = std.testing.allocator;
    var listener = std_http_listener.StdHttpListener.init(alloc, .{}, .{ .ptr = &app, .vtable = &.{ .execute = App.execute } });
    defer listener.deinit();
    try listener.start();
    const base = try listener.baseUri(alloc);
    defer alloc.free(base);
    const config = try std.fmt.allocPrint(alloc, "{{\"semantic\":{{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{{\"provider\":\"openai\",\"model\":\"model\",\"url\":\"{s}\"}}}}}}", .{base});
    defer alloc.free(config);
    var managed = try ManagedEmbedder.initFromIndexesJson(alloc, config);
    defer managed.deinit();
    const vector = try managed.embedQuery(alloc, "semantic", "Maxwell");
    defer alloc.free(vector);
    try std.testing.expectEqualSlices(f32, &.{ 0.125, 0.25, 0.5 }, vector);
    try std.testing.expectEqual(@as(usize, 2), app.calls.load(.acquire));
    var entry = managed.entries[0].requestOverlay(alloc);
    entry.deadline_ns = monotonicNowNs();
    try std.testing.expectError(error.Timeout, waitQueryEmbeddingRetry(&entry, entry.deadline_ns.?, 1, 0));
    var canceled = std.atomic.Value(bool).init(true);
    entry.deadline_ns = null;
    entry.cancellation = CancellationToken.fromAtomic(&canceled);
    try std.testing.expectError(error.Cancelled, waitQueryEmbeddingRetry(&entry, monotonicNowNs() + std.time.ns_per_s, 1, 0));
    entry.cancellation = null;
    try std.testing.expect(!try waitQueryEmbeddingRetry(&entry, monotonicNowNs() + std.time.ns_per_s, 1, 3000));
}

test "managed embedder paces repeated openai compatible requests" {
    const PaceState = struct {
        var mutex: std.atomic.Mutex = .unlocked;
        var count: usize = 0;
        var times_ns: [4]u64 = .{ 0, 0, 0, 0 };

        fn reset() void {
            lockAtomic(&mutex);
            defer mutex.unlock();
            count = 0;
            times_ns = .{ 0, 0, 0, 0 };
        }

        fn record() void {
            lockAtomic(&mutex);
            defer mutex.unlock();
            if (count < times_ns.len) {
                times_ns[count] = monotonicNowNs();
                count += 1;
            }
        }
    };

    const FakeApp = struct {
        fn executor() http_common.RequestExecutor {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            try std.testing.expectEqual(http_common.Method.POST, req.method);
            PaceState.record();
            return .{
                .status = 200,
                .content_type = try alloc.dupe(u8, "application/json"),
                .body = try alloc.dupe(u8,
                    \\{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.125,0.25,0.5]}],"model":"text-embedding-3-small","usage":{"prompt_tokens":1,"total_tokens":1}}
                ),
            };
        }
    };

    PaceState.reset();
    var listener = std_http_listener.StdHttpListener.init(std.testing.allocator, .{}, FakeApp.executor());
    defer listener.deinit();
    try listener.start();

    const base_uri = try listener.baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_uri);

    const indexes_json = try std.fmt.allocPrint(std.testing.allocator,
        \\{{"semantic_idx":{{"type":"embeddings","field":"body","dimension":3,"embedder":{{"provider":"openai","model":"text-embedding-3-small","url":"{s}","requests_per_minute":6000,"burst":1}}}}}}
    , .{base_uri});
    defer std.testing.allocator.free(indexes_json);

    var managed = try ManagedEmbedder.initFromIndexesJson(std.testing.allocator, indexes_json);
    defer managed.deinit();

    const first = try managed.embedQuery(std.testing.allocator, "semantic_idx", "alpha concept");
    defer std.testing.allocator.free(first);
    const second = try managed.embedQuery(std.testing.allocator, "semantic_idx", "beta architecture");
    defer std.testing.allocator.free(second);

    try std.testing.expectEqual(@as(usize, 2), PaceState.count);
    try std.testing.expect(PaceState.times_ns[1] >= PaceState.times_ns[0]);
    try std.testing.expect(PaceState.times_ns[1] - PaceState.times_ns[0] >= 8 * std.time.ns_per_ms);
}

test "managed embedder shares pacing across instances" {
    const PaceState = struct {
        var mutex: std.atomic.Mutex = .unlocked;
        var count: usize = 0;
        var times_ns: [4]u64 = .{ 0, 0, 0, 0 };

        fn reset() void {
            lockAtomic(&mutex);
            defer mutex.unlock();
            count = 0;
            times_ns = .{ 0, 0, 0, 0 };
        }

        fn record() void {
            lockAtomic(&mutex);
            defer mutex.unlock();
            if (count < times_ns.len) {
                times_ns[count] = monotonicNowNs();
                count += 1;
            }
        }
    };

    const FakeApp = struct {
        fn executor() http_common.RequestExecutor {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            try std.testing.expectEqual(http_common.Method.POST, req.method);
            PaceState.record();
            return .{
                .status = 200,
                .content_type = try alloc.dupe(u8, "application/json"),
                .body = try alloc.dupe(u8,
                    \\{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.125,0.25,0.5]}],"model":"text-embedding-3-small","usage":{"prompt_tokens":1,"total_tokens":1}}
                ),
            };
        }
    };

    PaceState.reset();
    var listener = std_http_listener.StdHttpListener.init(std.testing.allocator, .{}, FakeApp.executor());
    defer listener.deinit();
    try listener.start();

    const base_uri = try listener.baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_uri);

    const indexes_json = try std.fmt.allocPrint(std.testing.allocator,
        \\{{"semantic_idx":{{"type":"embeddings","field":"body","dimension":3,"embedder":{{"provider":"openai","model":"text-embedding-3-small","url":"{s}","requests_per_minute":6000,"burst":1}}}}}}
    , .{base_uri});
    defer std.testing.allocator.free(indexes_json);

    var first_managed = try ManagedEmbedder.initFromIndexesJson(std.testing.allocator, indexes_json);
    defer first_managed.deinit();
    var second_managed = try ManagedEmbedder.initFromIndexesJson(std.testing.allocator, indexes_json);
    defer second_managed.deinit();

    const first = try first_managed.embedQuery(std.testing.allocator, "semantic_idx", "alpha concept");
    defer std.testing.allocator.free(first);
    const second = try second_managed.embedQuery(std.testing.allocator, "semantic_idx", "beta architecture");
    defer std.testing.allocator.free(second);

    try std.testing.expectEqual(@as(usize, 2), PaceState.count);
    try std.testing.expect(PaceState.times_ns[1] >= PaceState.times_ns[0]);
    try std.testing.expect(PaceState.times_ns[1] - PaceState.times_ns[0] >= 8 * std.time.ns_per_ms);
}

test "managed embedder calls ollama compatible embeddings endpoint" {
    const FakeApp = struct {
        fn executor() http_common.RequestExecutor {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            try std.testing.expectEqual(http_common.Method.POST, req.method);
            try std.testing.expect(std.mem.endsWith(u8, req.uri, "/v1/embeddings"));
            try std.testing.expect(std.mem.indexOf(u8, req.body, "\"model\":\"all-minilm\"") != null);
            return .{
                .status = 200,
                .content_type = try alloc.dupe(u8, "application/json"),
                .body = try alloc.dupe(u8,
                    \\{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.2,0.4,0.8]}],"model":"all-minilm","usage":{"prompt_tokens":1,"total_tokens":1}}
                ),
            };
        }
    };

    var listener = std_http_listener.StdHttpListener.init(std.testing.allocator, .{}, FakeApp.executor());
    defer listener.deinit();
    try listener.start();

    const base_uri = try listener.baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_uri);

    const indexes_json = try std.fmt.allocPrint(std.testing.allocator,
        \\{{"semantic_idx":{{"type":"embeddings","field":"body","dimension":3,"embedder":{{"provider":"ollama","model":"all-minilm","url":"{s}"}}}}}}
    , .{base_uri});
    defer std.testing.allocator.free(indexes_json);

    var managed = try ManagedEmbedder.initFromIndexesJson(std.testing.allocator, indexes_json);
    defer managed.deinit();

    const vector = try managed.embedQuery(std.testing.allocator, "semantic_idx", "alpha concept");
    defer std.testing.allocator.free(vector);

    try std.testing.expectEqual(@as(usize, 3), vector.len);
    try std.testing.expectEqual(@as(f32, 0.2), vector[0]);
    try std.testing.expectEqual(@as(f32, 0.8), vector[2]);
}

test "managed embedder rejects embedding dimension mismatch" {
    try testManagedEmbedderRejectsEmbeddingDimensionMismatch();
}

fn testManagedEmbedderRejectsEmbeddingDimensionMismatch() !void {
    const FakeApp = struct {
        fn executor() http_common.RequestExecutor {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        fn execute(_: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
            return .{
                .status = 200,
                .content_type = try alloc.dupe(u8, "application/json"),
                .body = try alloc.dupe(u8,
                    \\{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.125,0.25]}],"model":"text-embedding-3-small","usage":{"prompt_tokens":1,"total_tokens":1}}
                ),
            };
        }
    };

    var listener = std_http_listener.StdHttpListener.init(std.testing.allocator, .{}, FakeApp.executor());
    defer listener.deinit();
    try listener.start();

    const base_uri = try listener.baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_uri);

    const index_json = try std.fmt.allocPrint(std.testing.allocator,
        \\{{"type":"embeddings","field":"body","dimension":3,"embedder":{{"provider":"openai","model":"text-embedding-3-small","url":"{s}"}}}}
    , .{base_uri});
    defer std.testing.allocator.free(index_json);
    var parsed = try std.json.parseFromSlice(
        std.json.Value,
        std.testing.allocator,
        index_json,
        .{},
    );
    defer parsed.deinit();

    try std.testing.expectError(error.InvalidCreateTableRequest, normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{}));
}

test "managed embedder defers operational dimension probe failure with explicit dimension" {
    try testManagedEmbedderDefersOperationalDimensionProbeFailure();
}

fn testChunkerOnlyDenseIndexPreservesDeclaredDimensions() !void {
    const alloc = std.testing.allocator;
    const index_json =
        \\{"type":"embeddings","field":"body","dimension":3,"chunker":{"provider":"antfly","store_chunks":false,"text":{"target_tokens":4,"separator":" "}}}
    ;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, index_json, .{});
    defer parsed.deinit();

    const normalized = (try normalizeEmbeddingsIndexDimensionJsonWithOptions(
        alloc,
        "semantic_chunked_idx",
        parsed.value,
        .{},
    )) orelse return error.TestUnexpectedResult;
    defer alloc.free(normalized);
    try ant_json.testing.expectEqualJsonText(
        alloc,
        \\{"type":"embeddings","field":"body","dimension":3,"chunker":{"provider":"antfly","model":"fixed","store_chunks":false,"text":{"target_tokens":4,"separator":" "}}}
    ,
        normalized,
    );

    var normalized_parsed = try std.json.parseFromSlice(std.json.Value, alloc, normalized, .{});
    defer normalized_parsed.deinit();

    const translated = try translateEmbeddingsIndexConfigJsonWithOptions(
        alloc,
        "semantic_chunked_idx",
        normalized_parsed.value,
        .{},
    );
    defer alloc.free(translated);
    try std.testing.expect(std.mem.indexOf(u8, translated, "\"dims\":3") != null);
    try std.testing.expect(std.mem.indexOf(u8, translated, "\"chunker\":") != null);
}

test "managed embedder strict dimension probe failure is retryable" {
    try testManagedEmbedderStrictDimensionProbeFailureIsRetryable();
}

test "managed embedder treats executor saturation as an operational probe failure" {
    try std.testing.expect(isOperationalEmbeddingProbeError(error.ConcurrencyUnavailable));
}

pub fn testDimensionProbeValidationModes() !void {
    try testManagedEmbedderRejectsEmbeddingDimensionMismatch();
    try testManagedEmbedderDefersOperationalDimensionProbeFailure();
    try testManagedEmbedderDeferProbeRequiresDeclaredDimension();
    try testManagedEmbedderStrictDimensionProbeFailureIsRetryable();
    try testChunkerOnlyDenseIndexPreservesDeclaredDimensions();
}

fn testManagedEmbedderDefersOperationalDimensionProbeFailure() !void {
    const FakeApp = struct {
        fn executor() http_common.RequestExecutor {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        fn execute(_: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
            return .{
                .status = 429,
                .content_type = try alloc.dupe(u8, "application/json"),
                .body = try alloc.dupe(u8, "{}"),
            };
        }
    };

    var listener = std_http_listener.StdHttpListener.init(std.testing.allocator, .{}, FakeApp.executor());
    defer listener.deinit();
    try listener.start();

    const base_uri = try listener.baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_uri);

    const index_json = try std.fmt.allocPrint(std.testing.allocator,
        \\{{"type":"embeddings","field":"body","dimension":3,"validation":"defer_probe","embedder":{{"provider":"openai","model":"text-embedding-3-small","url":"{s}"}}}}
    , .{base_uri});
    defer std.testing.allocator.free(index_json);
    var parsed = try std.json.parseFromSlice(
        std.json.Value,
        std.testing.allocator,
        index_json,
        .{},
    );
    defer parsed.deinit();

    const normalized = (try normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{})).?;
    defer std.testing.allocator.free(normalized);
    try std.testing.expect(std.mem.indexOf(u8, normalized, "\"dimension\":3") != null);
    try std.testing.expect(std.mem.indexOf(u8, normalized, "\"validation\"") == null);

    var normalized_parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, normalized, .{});
    defer normalized_parsed.deinit();
    const config_json = try translateEmbeddingsIndexConfigJsonWithOptions(std.testing.allocator, "semantic_idx", normalized_parsed.value, .{});
    defer std.testing.allocator.free(config_json);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"dims\":3") != null);
}

fn testManagedEmbedderDeferProbeRequiresDeclaredDimension() !void {
    const index_json =
        \\{"type":"embeddings","field":"body","validation":"defer_probe","embedder":{"provider":"openai","model":"text-embedding-3-small","url":"http://127.0.0.1:9"}}
    ;
    var parsed = try std.json.parseFromSlice(
        std.json.Value,
        std.testing.allocator,
        index_json,
        .{},
    );
    defer parsed.deinit();

    try std.testing.expectError(error.InvalidCreateTableRequest, normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{}));
}

fn testManagedEmbedderStrictDimensionProbeFailureIsRetryable() !void {
    const FakeApp = struct {
        fn executor() http_common.RequestExecutor {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        fn execute(_: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
            return .{
                .status = 429,
                .content_type = try alloc.dupe(u8, "application/json"),
                .body = try alloc.dupe(u8, "{}"),
            };
        }
    };

    var listener = std_http_listener.StdHttpListener.init(std.testing.allocator, .{}, FakeApp.executor());
    defer listener.deinit();
    try listener.start();

    const base_uri = try listener.baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_uri);

    const index_json = try std.fmt.allocPrint(std.testing.allocator,
        \\{{"type":"embeddings","field":"body","dimension":3,"embedder":{{"provider":"openai","model":"text-embedding-3-small","url":"{s}"}}}}
    , .{base_uri});
    defer std.testing.allocator.free(index_json);
    var parsed = try std.json.parseFromSlice(
        std.json.Value,
        std.testing.allocator,
        index_json,
        .{},
    );
    defer parsed.deinit();

    // A persistently rate-limited provider must still give up eventually.
    // Pin the retry budget to zero so this test does not pay for the real
    // backoff sleeps `probeEmbeddingDimensionsRetryingTransient` uses in
    // production.
    try std.testing.expectError(error.EmbeddingProbeUnavailable, normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{ .probe_retry_budget_ns = 0 }));
}

// Fakes a local `antfly` embedder the way it behaves right after `antfly
// inference pull`: the first calls refuse admission or report the model is
// still loading, then it serves normally once ready.
const FlakyLocalAntflyEmbedder = struct {
    failures_remaining: usize,
    calls: usize = 0,
    failure: anyerror = error.ResourceTemporarilyUnavailable,

    fn dense(ptr: *anyopaque, alloc: std.mem.Allocator, _: []const u8, texts: []const []const u8) anyerror![][]f32 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.calls += 1;
        if (self.failures_remaining > 0) {
            self.failures_remaining -= 1;
            return self.failure;
        }
        const vectors = try alloc.alloc([]f32, texts.len);
        errdefer alloc.free(vectors);
        for (texts, 0..) |_, i| vectors[i] = try alloc.dupe(f32, &.{ 0.25, 0.5, 0.75 });
        return vectors;
    }

    fn sparse(_: *anyopaque, alloc: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![]db_embedder.SparseEmbedding {
        return try alloc.alloc(db_embedder.SparseEmbedding, 0);
    }
};

const antfly_embeddinggemma_index_json =
    \\{"type":"embeddings","field":"body","embedder":{"provider":"antfly","model":"google/embeddinggemma-2:bf16-safetensors-bundle-v1"}}
;

test "managed embedder retries a local provider that is unavailable twice then succeeds" {
    // Reproduces the table-create bug: the local `antfly` provider refuses
    // admission (or the model is still loading) right after `antfly
    // inference pull`, and the create request must not surface
    // EmbeddingProbeUnavailable for a condition that clears on its own.
    var local = FlakyLocalAntflyEmbedder{ .failures_remaining = 2 };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, antfly_embeddinggemma_index_json, .{});
    defer parsed.deinit();

    const normalized = (try normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{
        .antfly_provider = .{ .ptr = &local, .embed_dense_texts = FlakyLocalAntflyEmbedder.dense, .embed_sparse_texts = FlakyLocalAntflyEmbedder.sparse, .owns_invocation_admission = true },
        // Short enough to keep the test fast (two retries: 500ms + 1s), long
        // enough to cover both backoff steps.
        .probe_retry_budget_ns = 5 * std.time.ns_per_s,
    })).?;
    defer std.testing.allocator.free(normalized);

    try std.testing.expectEqual(@as(usize, 3), local.calls);
    try std.testing.expect(std.mem.indexOf(u8, normalized, "\"dimension\":3") != null);
}

test "managed embedder dimension probe with a zero retry budget still succeeds on a healthy provider" {
    // Regression test: probe_retry_budget_ns = 0 must bound only retries,
    // never the first attempt. A healthy provider must still be called and
    // answer normally instead of the probe surfacing
    // EmbeddingProbeUnavailable without ever dispatching.
    var local = FlakyLocalAntflyEmbedder{ .failures_remaining = 0 };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, antfly_embeddinggemma_index_json, .{});
    defer parsed.deinit();

    const normalized = (try normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{
        .antfly_provider = .{ .ptr = &local, .embed_dense_texts = FlakyLocalAntflyEmbedder.dense, .embed_sparse_texts = FlakyLocalAntflyEmbedder.sparse, .owns_invocation_admission = true },
        .probe_retry_budget_ns = 0,
    })).?;
    defer std.testing.allocator.free(normalized);

    try std.testing.expectEqual(@as(usize, 1), local.calls);
    try std.testing.expect(std.mem.indexOf(u8, normalized, "\"dimension\":3") != null);
}

test "managed embedder dimension probe with a zero retry budget fails fast after one call" {
    // A transient failure with retries disabled (budget 0) must surface
    // EmbeddingProbeUnavailable immediately after the single attempt, with
    // no backoff sleep and no second call.
    var local = FlakyLocalAntflyEmbedder{ .failures_remaining = std.math.maxInt(usize) };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, antfly_embeddinggemma_index_json, .{});
    defer parsed.deinit();

    const started_ns = monotonicNowNs();
    try std.testing.expectError(error.EmbeddingProbeUnavailable, normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{
        .antfly_provider = .{ .ptr = &local, .embed_dense_texts = FlakyLocalAntflyEmbedder.dense, .embed_sparse_texts = FlakyLocalAntflyEmbedder.sparse, .owns_invocation_admission = true },
        .probe_retry_budget_ns = 0,
    }));
    try std.testing.expectEqual(@as(usize, 1), local.calls);
    // Comfortably below the first backoff step (500ms); see the permanent-
    // failure test below for why this isn't tighter.
    try std.testing.expect(monotonicNowNs() - started_ns < 400 * std.time.ns_per_ms);
}

test "managed embedder dimension probe with a zero retry budget reports the caller's timeout instead of EmbeddingProbeUnavailable" {
    // Regression test for the zero-budget path masking a caller timeout as
    // probe unavailability: disabling retries must still recheck the
    // caller's own deadline before applying the "no budget left" return.
    // Here the single attempt itself runs long enough (simulated via the
    // logical test clock, so this stays fast) to carry the caller's
    // deadline into the past before it reports a transient failure; that
    // must surface as `error.Timeout`, never the retryable
    // `EmbeddingProbeUnavailable`.
    TestClock.offset_ns.store(0, .monotonic);
    defer TestClock.offset_ns.store(0, .monotonic);

    const ClockAdvancingLocal = struct {
        calls: usize = 0,

        fn dense(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![][]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            // Simulate the attempt's own execution time carrying the clock
            // past the caller's deadline before the transient failure is
            // reported.
            _ = TestClock.offset_ns.fetchAdd(500 * std.time.ns_per_ms, .monotonic);
            return error.ResourceTemporarilyUnavailable;
        }

        fn sparse(_: *anyopaque, alloc: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![]db_embedder.SparseEmbedding {
            return try alloc.alloc(db_embedder.SparseEmbedding, 0);
        }
    };
    var local = ClockAdvancingLocal{};
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, antfly_embeddinggemma_index_json, .{});
    defer parsed.deinit();

    try std.testing.expectError(error.Timeout, normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{
        .antfly_provider = .{ .ptr = &local, .embed_dense_texts = ClockAdvancingLocal.dense, .embed_sparse_texts = ClockAdvancingLocal.sparse, .owns_invocation_admission = true },
        .probe_retry_budget_ns = 0,
        .deadline_ns = monotonicNowNs() + 100 * std.time.ns_per_ms,
    }));
    try std.testing.expectEqual(@as(usize, 1), local.calls);
}

test "managed embedder dimension probe with a zero retry budget surfaces cancellation during the attempt" {
    // Mirrors the deadline regression above for cancellation: a budget of
    // zero must still report the caller's own cancellation, flipped true
    // only during the single attempt, as `error.Cancelled` rather than
    // folding it into the probe's own retryable unavailability.
    const CancelingLocal = struct {
        calls: usize = 0,
        cancel_flag: *std.atomic.Value(bool),

        fn dense(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![][]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            self.cancel_flag.store(true, .monotonic);
            return error.ResourceTemporarilyUnavailable;
        }

        fn sparse(_: *anyopaque, alloc: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![]db_embedder.SparseEmbedding {
            return try alloc.alloc(db_embedder.SparseEmbedding, 0);
        }
    };
    var canceled = std.atomic.Value(bool).init(false);
    var local = CancelingLocal{ .cancel_flag = &canceled };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, antfly_embeddinggemma_index_json, .{});
    defer parsed.deinit();

    try std.testing.expectError(error.Cancelled, normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{
        .antfly_provider = .{ .ptr = &local, .embed_dense_texts = CancelingLocal.dense, .embed_sparse_texts = CancelingLocal.sparse, .owns_invocation_admission = true },
        .probe_retry_budget_ns = 0,
        .cancellation = CancellationToken.fromAtomic(&canceled),
    }));
    try std.testing.expectEqual(@as(usize, 1), local.calls);
}

test "managed embedder fails fast on a permanent local provider error without retrying" {
    // A permanent failure (here: an unsupported provider response) must not
    // pay for a single backoff sleep; it is not the condition the retry
    // loop exists for.
    var local = FlakyLocalAntflyEmbedder{ .failures_remaining = 1, .failure = error.UnsupportedEmbeddingProvider };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, antfly_embeddinggemma_index_json, .{});
    defer parsed.deinit();

    const started_ns = monotonicNowNs();
    try std.testing.expectError(error.UnsupportedCreateTableRequest, normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{
        .antfly_provider = .{ .ptr = &local, .embed_dense_texts = FlakyLocalAntflyEmbedder.dense, .embed_sparse_texts = FlakyLocalAntflyEmbedder.sparse, .owns_invocation_admission = true },
        .probe_retry_budget_ns = default_probe_retry_budget_ns,
    }));
    try std.testing.expectEqual(@as(usize, 1), local.calls);
    // Comfortably below the first backoff step (500ms) so this still
    // catches an accidental retry sleep without flaking under scheduling
    // delays on a loaded machine.
    try std.testing.expect(monotonicNowNs() - started_ns < 400 * std.time.ns_per_ms);

    // A named model-not-found failure is just as permanent and must not
    // retry either; the caller turns this into a 404 naming the model.
    var missing_model = FlakyLocalAntflyEmbedder{ .failures_remaining = 1, .failure = error.ModelNotFound };
    var missing_model_parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, antfly_embeddinggemma_index_json, .{});
    defer missing_model_parsed.deinit();
    const missing_model_started_ns = monotonicNowNs();
    try std.testing.expectError(error.ModelNotFound, normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "semantic_idx", missing_model_parsed.value, .{
        .antfly_provider = .{ .ptr = &missing_model, .embed_dense_texts = FlakyLocalAntflyEmbedder.dense, .embed_sparse_texts = FlakyLocalAntflyEmbedder.sparse, .owns_invocation_admission = true },
        .probe_retry_budget_ns = default_probe_retry_budget_ns,
    }));
    try std.testing.expectEqual(@as(usize, 1), missing_model.calls);
    try std.testing.expect(monotonicNowNs() - missing_model_started_ns < 400 * std.time.ns_per_ms);
}

test "managed embedder gives up with EmbeddingProbeUnavailable once the retry budget is spent" {
    // A persistently unavailable provider must still surface
    // EmbeddingProbeUnavailable (the handler layer turns this into a 503
    // with Retry-After), and must not wait past the configured budget.
    var local = FlakyLocalAntflyEmbedder{ .failures_remaining = std.math.maxInt(usize) };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, antfly_embeddinggemma_index_json, .{});
    defer parsed.deinit();

    const started_ns = monotonicNowNs();
    try std.testing.expectError(error.EmbeddingProbeUnavailable, normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{
        .antfly_provider = .{ .ptr = &local, .embed_dense_texts = FlakyLocalAntflyEmbedder.dense, .embed_sparse_texts = FlakyLocalAntflyEmbedder.sparse, .owns_invocation_admission = true },
        // Smaller than the first backoff step (500ms), so the budget is
        // spent before any sleep and this test stays fast.
        .probe_retry_budget_ns = 10 * std.time.ns_per_ms,
    }));
    try std.testing.expectEqual(@as(usize, 1), local.calls);
    // Comfortably below the first backoff step (500ms); see the permanent-
    // failure test above for why this isn't tighter.
    try std.testing.expect(monotonicNowNs() - started_ns < 400 * std.time.ns_per_ms);
}

test "managed embedder dimension probe treats a timed-out attempt as transient and keeps retrying" {
    // error.Timeout (what a spent deadline produces) must not be surfaced as
    // a permanent failure: it is exactly the condition one absolute deadline
    // is meant to retry while time remains.
    var local = FlakyLocalAntflyEmbedder{ .failures_remaining = 1, .failure = error.Timeout };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, antfly_embeddinggemma_index_json, .{});
    defer parsed.deinit();

    const normalized = (try normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{
        .antfly_provider = .{ .ptr = &local, .embed_dense_texts = FlakyLocalAntflyEmbedder.dense, .embed_sparse_texts = FlakyLocalAntflyEmbedder.sparse, .owns_invocation_admission = true },
        .probe_retry_budget_ns = 5 * std.time.ns_per_s,
    })).?;
    defer std.testing.allocator.free(normalized);

    try std.testing.expectEqual(@as(usize, 2), local.calls);
}

test "managed embedder dimension probe rejects an already-expired caller deadline without attempting" {
    // A deadline that is already in the past when the probe starts can never
    // be fixed by retrying. This must surface as the caller's own timeout
    // (whatever the create-table/add-index path already maps a request
    // deadline to), never as the retryable EmbeddingProbeUnavailable, and
    // without spending a single provider call on an attempt that cannot
    // possibly land before the deadline.
    var local = FlakyLocalAntflyEmbedder{ .failures_remaining = std.math.maxInt(usize) };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, antfly_embeddinggemma_index_json, .{});
    defer parsed.deinit();

    try std.testing.expectError(error.Timeout, normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{
        .antfly_provider = .{ .ptr = &local, .embed_dense_texts = FlakyLocalAntflyEmbedder.dense, .embed_sparse_texts = FlakyLocalAntflyEmbedder.sparse, .owns_invocation_admission = true },
        // A generous budget: if this is reached at all, something ignored
        // the already-expired deadline below.
        .probe_retry_budget_ns = 10 * std.time.ns_per_s,
        .deadline_ns = monotonicNowNs() -| std.time.ns_per_s,
    }));
    try std.testing.expectEqual(@as(usize, 0), local.calls);
}

test "managed embedder dimension probe reports the caller's timeout when its deadline expires mid-retry" {
    // The caller's deadline is fine at the start (unlike the test above) but
    // runs out after one retry, well before the much larger retry budget
    // would. Running out of *our own* budget while the caller still has
    // time returns EmbeddingProbeUnavailable (see the "once the retry
    // budget is spent" test above); running out of the *caller's* own time
    // must not — it has to surface as their timeout instead, exactly like
    // the already-expired case.
    var local = FlakyLocalAntflyEmbedder{ .failures_remaining = std.math.maxInt(usize) };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, antfly_embeddinggemma_index_json, .{});
    defer parsed.deinit();

    const started_ns = monotonicNowNs();
    try std.testing.expectError(error.Timeout, normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{
        .antfly_provider = .{ .ptr = &local, .embed_dense_texts = FlakyLocalAntflyEmbedder.dense, .embed_sparse_texts = FlakyLocalAntflyEmbedder.sparse, .owns_invocation_admission = true },
        // A retry budget this large would, by itself, keep retrying for
        // seconds; the much shorter caller deadline below must win instead.
        .probe_retry_budget_ns = 10 * std.time.ns_per_s,
        // Long enough to survive the first attempt and its 500ms backoff
        // step, short enough to be spent by the second attempt's check.
        .deadline_ns = monotonicNowNs() + 600 * std.time.ns_per_ms,
    }));
    // Two attempts: the first failure's backoff (capped short of the
    // deadline) still leaves a meaningful window, but the second failure
    // finds the caller's deadline already behind it.
    try std.testing.expectEqual(@as(usize, 2), local.calls);
    try std.testing.expect(monotonicNowNs() - started_ns < 1 * std.time.ns_per_s);
}

test "managed embedder dimension probe rejects already-cancelled caller without attempting" {
    // Mirrors the already-expired-deadline test: cancellation set before the
    // probe starts must surface as error.Cancelled with no attempt spent.
    var local = FlakyLocalAntflyEmbedder{ .failures_remaining = std.math.maxInt(usize) };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, antfly_embeddinggemma_index_json, .{});
    defer parsed.deinit();

    var canceled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.Cancelled, normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{
        .antfly_provider = .{ .ptr = &local, .embed_dense_texts = FlakyLocalAntflyEmbedder.dense, .embed_sparse_texts = FlakyLocalAntflyEmbedder.sparse, .owns_invocation_admission = true },
        .probe_retry_budget_ns = 10 * std.time.ns_per_s,
        .cancellation = CancellationToken.fromAtomic(&canceled),
    }));
    try std.testing.expectEqual(@as(usize, 0), local.calls);
}

test "managed embedder dimension probe surfaces caller cancellation mid-retry instead of EmbeddingProbeUnavailable" {
    // Cancellation is always the caller's own signal, exactly like their
    // deadline: it must never be folded into the probe's retryable
    // unavailability, whether it is set before the probe starts (the test
    // above) or, as here, flips true only once the first attempt fails.
    const CancelingLocal = struct {
        calls: usize = 0,
        cancel_flag: *std.atomic.Value(bool),

        fn dense(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![][]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            self.cancel_flag.store(true, .monotonic);
            return error.ResourceTemporarilyUnavailable;
        }

        fn sparse(_: *anyopaque, alloc: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![]db_embedder.SparseEmbedding {
            return try alloc.alloc(db_embedder.SparseEmbedding, 0);
        }
    };
    var canceled = std.atomic.Value(bool).init(false);
    var local = CancelingLocal{ .cancel_flag = &canceled };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, antfly_embeddinggemma_index_json, .{});
    defer parsed.deinit();

    try std.testing.expectError(error.Cancelled, normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{
        .antfly_provider = .{ .ptr = &local, .embed_dense_texts = CancelingLocal.dense, .embed_sparse_texts = CancelingLocal.sparse, .owns_invocation_admission = true },
        .probe_retry_budget_ns = 10 * std.time.ns_per_s,
        .cancellation = CancellationToken.fromAtomic(&canceled),
    }));
    // One attempt only: cancellation is checked (and wins) right after it
    // fails, before any backoff sleep is considered.
    try std.testing.expectEqual(@as(usize, 1), local.calls);
}

test "managed embedder dimension probe backoff wait is cancellable" {
    // Regression test: an unconditional sleep for the backoff would hold a
    // cancelled probe (and its worker) for up to the full backoff step --
    // four seconds at the cap -- before noticing. Cancelling partway into
    // the *first* backoff (500ms) must return error.Cancelled within about
    // one poll interval instead.
    var local = FlakyLocalAntflyEmbedder{ .failures_remaining = std.math.maxInt(usize) };
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, antfly_embeddinggemma_index_json, .{});
    defer parsed.deinit();

    var cancelled = std.atomic.Value(bool).init(false);
    var cancelled_at_ns = std.atomic.Value(u64).init(0);
    const Canceller = struct {
        fn run(flag: *std.atomic.Value(bool), at: *std.atomic.Value(u64)) void {
            platform_time.sleepNs(30 * std.time.ns_per_ms);
            at.store(monotonicNowNs(), .release);
            flag.store(true, .release);
        }
    };
    const canceller = try std.Thread.spawn(.{}, Canceller.run, .{ &cancelled, &cancelled_at_ns });
    defer canceller.join();

    try std.testing.expectError(error.Cancelled, normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{
        .antfly_provider = .{ .ptr = &local, .embed_dense_texts = FlakyLocalAntflyEmbedder.dense, .embed_sparse_texts = FlakyLocalAntflyEmbedder.sparse, .owns_invocation_admission = true },
        .probe_retry_budget_ns = 10 * std.time.ns_per_s,
        .cancellation = CancellationToken.fromAtomic(&cancelled),
    }));
    // An unconditional sleep cannot end early, so it would hold the probe
    // for the rest of the 500ms first backoff after cancellation. Measure
    // from the cancellation itself: sleeps can overrun badly under load
    // (macOS turns a 25ms poll into ~80ms), so a bound from the start of
    // the probe would test sleep accuracy rather than cancellation.
    try std.testing.expect(monotonicNowNs() - cancelled_at_ns.load(.acquire) < repair_failure.repairTransientBackoffNs(1));
}

test "managed embedder dimension probe spends slow provider attempts against the same deadline" {
    // Reproduces the regression this fix targets: a provider that always
    // eventually answers transient-failure, but takes real time to do so,
    // must not get a fresh timeout window on every retry. Advancing the
    // logical clock inside the fake response simulates that provider time
    // without paying for it in real test wall-clock.
    TestClock.offset_ns.store(0, .monotonic);
    defer TestClock.offset_ns.store(0, .monotonic);

    const FakeApp = struct {
        calls: std.atomic.Value(u32) = .init(0),

        fn executor(self: *@This()) http_common.RequestExecutor {
            return .{ .ptr = self, .vtable = &.{ .execute = execute } };
        }

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.calls.fetchAdd(1, .monotonic);
            // Each "attempt" costs 2s of logical time before the provider
            // answers 429 (rate limited, transient).
            _ = TestClock.offset_ns.fetchAdd(2 * std.time.ns_per_s, .monotonic);
            return .{
                .status = 429,
                .content_type = try alloc.dupe(u8, "application/json"),
                .body = try alloc.dupe(u8, "{}"),
            };
        }
    };
    var app = FakeApp{};

    var listener = std_http_listener.StdHttpListener.init(std.testing.allocator, .{}, app.executor());
    defer listener.deinit();
    try listener.start();

    const base_uri = try listener.baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_uri);

    const index_json = try std.fmt.allocPrint(std.testing.allocator,
        \\{{"type":"embeddings","field":"body","dimension":3,"embedder":{{"provider":"openai","model":"text-embedding-3-small","url":"{s}"}}}}
    , .{base_uri});
    defer std.testing.allocator.free(index_json);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, index_json, .{});
    defer parsed.deinit();

    // The first attempt alone (2s simulated execution) plus its backoff
    // sleep (500ms) already spends nearly all of the 3s budget. The second
    // attempt never reaches the network at all: `checkEntryDispatchDeadline`
    // finds the one shared deadline already passed and fails it with
    // `error.Timeout` before dispatch. With the old budget-minus-sleeps
    // accounting (no shared deadline, a fresh per-attempt timeout instead),
    // this provider's execution time would never count against the budget,
    // and it would keep hitting the network for several retries instead.
    try std.testing.expectError(error.EmbeddingProbeUnavailable, normalizeEmbeddingsIndexDimensionJsonWithOptions(std.testing.allocator, "semantic_idx", parsed.value, .{
        .probe_retry_budget_ns = 3 * std.time.ns_per_s,
    }));
    try std.testing.expectEqual(@as(u32, 1), app.calls.load(.monotonic));
}

test "managed embedder routes antfly model to local provider" {
    const Local = struct {
        calls: usize = 0,

        fn dense(ptr: *anyopaque, alloc: std.mem.Allocator, _: []const u8, texts: []const []const u8) ![][]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            const vectors = try alloc.alloc([]f32, texts.len);
            errdefer alloc.free(vectors);
            for (texts, 0..) |_, i| {
                vectors[i] = try alloc.dupe(f32, &.{ 0.25, 0.5, 0.75 });
            }
            return vectors;
        }

        fn sparse(_: *anyopaque, alloc: std.mem.Allocator, _: []const u8, _: []const []const u8) ![]db_embedder.SparseEmbedding {
            return try alloc.alloc(db_embedder.SparseEmbedding, 0);
        }
    };

    var local = Local{};
    const provider = AntflyProvider{
        .ptr = &local,
        .owns_invocation_admission = true,
        .embed_dense_texts = Local.dense,
        .embed_sparse_texts = Local.sparse,
    };

    const indexes_json =
        \\{"semantic_idx":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"antfly","model":"antflydb/clipclap"}}}
    ;
    var managed = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator, indexes_json, provider);
    defer managed.deinit();

    try std.testing.expectEqualStrings("", managed.entries[0].base_url);
    const vector = try managed.embedQuery(std.testing.allocator, "semantic_idx", "alpha concept");
    defer std.testing.allocator.free(vector);
    try std.testing.expectEqual(@as(usize, 1), local.calls);
    try std.testing.expectEqualSlices(f32, &.{ 0.25, 0.5, 0.75 }, vector);
}

pub fn testLocalAdmissionOverloadNormalization() !void {
    const Local = struct {
        failure: anyerror = error.QueueFull,

        fn dense(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn denseWithContext(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const []const u8,
            _: EmbeddingRequestContext,
        ) anyerror![][]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.failure;
        }

        fn sparse(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![]db_embedder.SparseEmbedding {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.failure;
        }

        fn parts(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const template_mod.ContentPart) anyerror![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn partsWithContext(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const template_mod.ContentPart,
            _: EmbeddingRequestContext,
        ) anyerror![][]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.failure;
        }
    };

    var local = Local{};
    const provider = AntflyProvider{
        .ptr = &local,
        .owns_invocation_admission = true,
        .embed_dense_texts = Local.dense,
        .embed_dense_texts_with_context = Local.denseWithContext,
        .embed_sparse_texts = Local.sparse,
        .embed_dense_parts = Local.parts,
        .embed_dense_parts_with_context = Local.partsWithContext,
    };
    var managed = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator,
        \\{
        \\  "dense_idx":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"antfly","model":"local-model"}},
        \\  "sparse_idx":{"type":"embeddings","field":"body","sparse":true,"embedder":{"provider":"antfly","model":"local-model"}},
        \\  "multimodal_idx":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"antfly","model":"local-model","inputs":["text","image"]}}
        \\}
    , provider);
    defer managed.deinit();

    const media_parts = [_]template_mod.ContentPart{.{ .media_url = "data:image/png;base64,YWFh" }};
    const sparse_entry = managed.findEntry("sparse_idx").?;
    const multimodal_entry = managed.findEntry("multimodal_idx").?;

    try std.testing.expectError(error.EmbedTransientFailure, managed.embedQuery(std.testing.allocator, "dense_idx", "query"));
    try std.testing.expectError(error.QueueFull, embedSparseWithEntry(std.testing.allocator, sparse_entry, "query"));
    try std.testing.expectError(error.QueueFull, embedWithEntryParts(std.testing.allocator, multimodal_entry, &media_parts, 3));

    local.failure = error.ResourceTemporarilyUnavailable;
    // A query retries an admission refusal exactly like a provider transient
    // failure and collapses the identity back once it gives up (see
    // withQueryEmbeddingRetry), so the dense query path still surfaces
    // EmbedTransientFailure here. Sparse and media document embedding never
    // go through that retry wrapper, so they surface the adapter's distinct
    // admission-refusal identity directly.
    try std.testing.expectError(error.EmbedTransientFailure, managed.embedQuery(std.testing.allocator, "dense_idx", "query"));
    try std.testing.expectError(error.EmbedAdmissionRefused, embedSparseWithEntry(std.testing.allocator, sparse_entry, "query"));
    try std.testing.expectError(error.EmbedAdmissionRefused, embedWithEntryParts(std.testing.allocator, multimodal_entry, &media_parts, 3));

    local.failure = error.ResourceLimitExceeded;
    try std.testing.expectError(error.ResourceLimitExceeded, managed.embedQuery(std.testing.allocator, "dense_idx", "query"));
    try std.testing.expectError(error.ResourceLimitExceeded, embedSparseWithEntry(std.testing.allocator, sparse_entry, "query"));
    try std.testing.expectError(error.ResourceLimitExceeded, embedWithEntryParts(std.testing.allocator, multimodal_entry, &media_parts, 3));

    local.failure = error.TestUnexpectedResult;
    // Default providers created and consumed in one runtime unit keep normal
    // Zig error semantics. Explicit foreign dispatchers still use the stable
    // status ABI, as covered by runtime_callback_abi's boundary tests.
    try std.testing.expectError(error.TestUnexpectedResult, managed.embedQuery(std.testing.allocator, "dense_idx", "query"));
    try std.testing.expectError(error.TestUnexpectedResult, embedSparseWithEntry(std.testing.allocator, sparse_entry, "query"));
    try std.testing.expectError(error.TestUnexpectedResult, embedWithEntryParts(std.testing.allocator, multimodal_entry, &media_parts, 3));
}

test "managed embedder routes antfly without api_url to local provider" {
    const Local = struct {
        calls: usize = 0,

        fn dense(ptr: *anyopaque, alloc: std.mem.Allocator, model: []const u8, texts: []const []const u8) ![][]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqualStrings("local-model", model);
            const vectors = try alloc.alloc([]f32, texts.len);
            errdefer alloc.free(vectors);
            for (texts, 0..) |_, i| {
                vectors[i] = try alloc.dupe(f32, &.{ 0.5, 0.25, 0.125 });
            }
            return vectors;
        }

        fn sparse(_: *anyopaque, alloc: std.mem.Allocator, _: []const u8, _: []const []const u8) ![]db_embedder.SparseEmbedding {
            return try alloc.alloc(db_embedder.SparseEmbedding, 0);
        }
    };

    var local = Local{};
    const provider = AntflyProvider{
        .ptr = &local,
        .embed_dense_texts = Local.dense,
        .embed_sparse_texts = Local.sparse,
    };

    const indexes_json =
        \\{"semantic_idx":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"antfly","model":"local-model"}}}
    ;
    // An omitted URL selects the embedded provider, but does not relax the
    // schema's independently required model field.
    try std.testing.expectError(error.MissingField, ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator,
        \\{"semantic_idx":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"antfly"}}}
    , provider));
    var managed = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator, indexes_json, provider);
    defer managed.deinit();

    try std.testing.expectEqualStrings("", managed.entries[0].base_url);
    const vector = try managed.embedQuery(std.testing.allocator, "semantic_idx", "alpha concept");
    defer std.testing.allocator.free(vector);
    try std.testing.expectEqual(@as(usize, 1), local.calls);
    try std.testing.expectEqualSlices(f32, &.{ 0.5, 0.25, 0.125 }, vector);
}

test "managed embedder routes antfly with api_url to antfly endpoint" {
    const Local = struct {
        fn dense(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn sparse(_: *anyopaque, alloc: std.mem.Allocator, _: []const u8, _: []const []const u8) ![]db_embedder.SparseEmbedding {
            return try alloc.alloc(db_embedder.SparseEmbedding, 0);
        }
    };

    const FakeApp = struct {
        fn executor() http_common.RequestExecutor {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            if (req.method == .GET) return .{
                .status = 200,
                .content_type = try alloc.dupe(u8, "application/json"),
                .body = try alloc.dupe(u8, "{\"embedders\":{\"remote-model\":{}}}"),
            };
            try std.testing.expectEqual(http_common.Method.POST, req.method);
            try std.testing.expect(std.mem.endsWith(u8, req.uri, "/ai/v1/embed"));
            try std.testing.expect(std.mem.indexOf(u8, req.body, "\"model\":\"remote-model\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, req.body, "\"input\":[\"alpha concept\"]") != null);
            return .{
                .status = 200,
                .content_type = try alloc.dupe(u8, "application/json"),
                .body = try alloc.dupe(u8,
                    \\{"data":[{"embedding":[0.125,0.25,0.5]}]}
                ),
            };
        }
    };

    var listener = std_http_listener.StdHttpListener.init(std.testing.allocator, .{}, FakeApp.executor());
    defer listener.deinit();
    try listener.start();

    const base_uri = try listener.baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_uri);

    var local = Local{};
    const provider = AntflyProvider{
        .ptr = &local,
        .embed_dense_texts = Local.dense,
        .embed_sparse_texts = Local.sparse,
    };

    const indexes_json = try std.fmt.allocPrint(std.testing.allocator,
        \\{{"semantic_idx":{{"type":"embeddings","field":"body","dimension":3,"embedder":{{"provider":"antfly","model":"remote-model","api_url":"{s}"}}}}}}
    , .{base_uri});
    defer std.testing.allocator.free(indexes_json);

    var managed = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator, indexes_json, provider);
    defer managed.deinit();

    const expected_base_url = try std.fmt.allocPrint(std.testing.allocator, "{s}/ai/v1", .{base_uri});
    defer std.testing.allocator.free(expected_base_url);
    try std.testing.expectEqualStrings(expected_base_url, managed.entries[0].base_url);

    const vector = try managed.embedQuery(std.testing.allocator, "semantic_idx", "alpha concept");
    defer std.testing.allocator.free(vector);
    try std.testing.expectEqualSlices(f32, &.{ 0.125, 0.25, 0.5 }, vector);
}

pub fn testConfiguredInferenceAPIURLPrecedence() !void {
    const Local = struct {
        fn dense(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn sparse(_: *anyopaque, alloc: std.mem.Allocator, _: []const u8, _: []const []const u8) ![]db_embedder.SparseEmbedding {
            return try alloc.alloc(db_embedder.SparseEmbedding, 0);
        }
    };

    const FakeApp = struct {
        fn executor() http_common.RequestExecutor {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            if (req.method == .GET) return .{
                .status = 200,
                .content_type = try alloc.dupe(u8, "application/json"),
                .body = try alloc.dupe(u8, "{\"embedders\":{\"remote-model\":{}}}"),
            };
            try std.testing.expectEqual(http_common.Method.POST, req.method);
            try std.testing.expect(std.mem.endsWith(u8, req.uri, "/ai/v1/embed"));
            try std.testing.expect(std.mem.indexOf(u8, req.body, "\"model\":\"remote-model\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, req.body, "\"input\":[\"alpha concept\"]") != null);
            return .{
                .status = 200,
                .content_type = try alloc.dupe(u8, "application/json"),
                .body = try alloc.dupe(u8,
                    \\{"data":[{"embedding":[0.125,0.25,0.5]}]}
                ),
            };
        }
    };

    var listener = std_http_listener.StdHttpListener.init(std.testing.allocator, .{}, FakeApp.executor());
    defer listener.deinit();
    try listener.start();

    const base_uri = try listener.baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_uri);

    var local = Local{};
    const provider = AntflyProvider{
        .ptr = &local,
        .embed_dense_texts = Local.dense,
        .embed_sparse_texts = Local.sparse,
    };

    const indexes_json =
        \\{"semantic_idx":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"antfly","model":"remote-model"}}}
    ;

    var managed = try ManagedEmbedder.initFromIndexesJsonWithOptions(std.testing.allocator, indexes_json, .{
        .antfly_provider = provider,
        .inference_api_url = base_uri,
    });
    defer managed.deinit();

    const expected_base_url = try std.fmt.allocPrint(std.testing.allocator, "{s}/ai/v1", .{base_uri});
    defer std.testing.allocator.free(expected_base_url);
    try std.testing.expectEqualStrings(expected_base_url, managed.entries[0].base_url);

    const vector = try managed.embedQuery(std.testing.allocator, "semantic_idx", "alpha concept");
    defer std.testing.allocator.free(vector);
    try std.testing.expectEqualSlices(f32, &.{ 0.125, 0.25, 0.5 }, vector);
}

test "managed embedder routes antfly with configured inference api url to antfly endpoint" {
    try testConfiguredInferenceAPIURLPrecedence();
}

pub fn testAntflyEmbedPartSelectionAndCardinality() !void {
    const Local = struct {
        saw_parts: bool = false,
        response_count: usize = 1,
        capability_calls: usize = 0,

        fn dense(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn sparse(_: *anyopaque, alloc: std.mem.Allocator, _: []const u8, _: []const []const u8) ![]db_embedder.SparseEmbedding {
            return try alloc.alloc(db_embedder.SparseEmbedding, 0);
        }

        fn capabilities(raw: *anyopaque, _: std.mem.Allocator, model: []const u8, task: inference_work.Task) !inference_work.InferenceCapabilities {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.capability_calls += 1;
            try std.testing.expectEqualStrings("local-model", model);
            try std.testing.expectEqual(inference_work.Task.embed, task);
            return .{
                .task = .embed,
                .input_modalities = .{ .text = true, .image = true },
                .accepted_mime_types = .{ .text_plain = true, .image_png = true, .image_jpeg = true },
                .input_granularity = .page,
                .batch = .{ .mode = .native, .preferred_items = 3, .max_items = 3, .max_media_parts_per_item = 1 },
                .output = .embedding,
                .borrowed_attachments = true,
            };
        }

        fn parts(ptr: *anyopaque, alloc: std.mem.Allocator, model: []const u8, parts_slice: []const template_mod.ContentPart) ![][]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("local-model", model);
            try std.testing.expectEqual(@as(usize, 3), parts_slice.len);
            try std.testing.expectEqualStrings("caption", parts_slice[0].text);
            try std.testing.expectEqualStrings("data:image/png;base64,iVBORw0KGgoAAAAASUhEUgAAAAIAAAAD", parts_slice[1].media_url);
            try std.testing.expectEqualStrings("image/png", parts_slice[2].binary.mime_type);
            self.saw_parts = true;

            const vectors = try alloc.alloc([]f32, self.response_count);
            errdefer alloc.free(vectors);
            var initialized: usize = 0;
            errdefer for (vectors[0..initialized]) |vector| alloc.free(vector);
            for (vectors) |*vector| {
                vector.* = try alloc.dupe(f32, &.{ 0.25, 0.5, 0.75 });
                initialized += 1;
            }
            return vectors;
        }
    };

    var local = Local{};
    const provider = AntflyProvider{
        .ptr = &local,
        .embed_dense_texts = Local.dense,
        .embed_sparse_texts = Local.sparse,
        .embed_dense_parts = Local.parts,
        .model_capabilities = Local.capabilities,
        .owns_invocation_admission = true,
    };

    const indexes_json =
        \\{"semantic_idx":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"antfly","model":"local-model","inputs":["text","image"]}}}
    ;
    var managed = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator, indexes_json, provider);
    defer managed.deinit();
    const dense_interface = managed.denseInterface();
    try std.testing.expectEqual(@as(?usize, 1), dense_interface.mediaPartLimit("semantic_idx"));
    try std.testing.expectEqual(@as(?usize, null), dense_interface.mediaPartLimit("missing"));

    var bedrock_managed = try ManagedEmbedder.initFromIndexesJson(std.testing.allocator,
        \\{"bedrock_idx":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"bedrock","model":"amazon.titan-embed-image-v1","region":"us-east-1","inputs":["text","image"]}}}
    );
    defer bedrock_managed.deinit();
    try std.testing.expectEqual(@as(?usize, null), bedrock_managed.denseInterface().mediaPartLimit("bedrock_idx"));

    const png_header = "\x89PNG\r\n\x1a\n\x00\x00\x00\x00IHDR\x00\x00\x00\x02\x00\x00\x00\x03";
    const parts = [_]template_mod.ContentPart{
        .{ .text = "caption" },
        .{ .media_url = "data:image/png;base64,iVBORw0KGgoAAAAASUhEUgAAAAIAAAAD" },
        .{ .binary = .{ .mime_type = "image/png", .data = png_header } },
    };
    const vector = try embedWithEntryParts(std.testing.allocator, &managed.entries[0], &parts, 3);
    defer std.testing.allocator.free(vector);
    try std.testing.expectEqualSlices(f32, &.{ 0.25, 0.5, 0.75 }, vector);
    try std.testing.expect(local.saw_parts);

    local.response_count = parts.len;
    const discoveries_before = local.capability_calls;
    const page_vectors = try dense_interface.embedDensePartItems(std.testing.allocator, "semantic_idx", &parts, 3);
    defer db_embedder.freeDenseEmbeddingBatch(std.testing.allocator, page_vectors);
    try std.testing.expectEqual(@as(usize, 3), page_vectors.len);
    for (page_vectors) |page_vector| {
        try std.testing.expectEqualSlices(f32, &.{ 0.25, 0.5, 0.75 }, page_vector);
    }
    try std.testing.expectEqual(discoveries_before + 1, local.capability_calls);
    const resolved = try dense_interface.resolvePartLease(std.testing.allocator, "semantic_idx");
    const discoveries_after_planning = local.capability_calls;
    var planned = dense_interface.withPartLease(resolved);
    planned.part_request_context = .{ .io = std.testing.io, .deadline_ns = null };
    const planned_vectors = try planned.embedDensePartItems(std.testing.allocator, "semantic_idx", &parts, 3);
    defer db_embedder.freeDenseEmbeddingBatch(std.testing.allocator, planned_vectors);
    try std.testing.expectEqual(discoveries_after_planning, local.capability_calls);
    planned.part_request_context.?.deadline_ns = 0;
    try std.testing.expectError(error.Timeout, planned.embedDensePartItems(std.testing.allocator, "semantic_idx", &parts, 3));
    try std.testing.expectEqual(discoveries_after_planning, local.capability_calls);

    local.response_count = 0;
    try std.testing.expectError(error.EmptyEmbeddingResponse, embedWithEntryParts(std.testing.allocator, &managed.entries[0], &parts, 3));
    local.response_count = 2;
    try std.testing.expectError(error.InvalidEmbeddingResponse, embedWithEntryParts(std.testing.allocator, &managed.entries[0], &parts, 3));

    try std.testing.expectError(error.EmptyEmbeddingResponse, embedWithEntryParts(std.testing.allocator, &managed.entries[0], &.{}, 3));
}

pub fn testBedrockCredentialTrafficBypassesModelQuota() !void {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var registry = provider_limits.Registry.init(alloc);
    defer registry.deinit();
    var runtime = ProviderRuntime.init(alloc, io);
    runtime.limits = &registry;
    defer runtime.deinit();
    var server = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .POST, .path = "/sts", .respond = .{ .body = "<Credentials><AccessKeyId>test-access</AccessKeyId><SecretAccessKey>test-secret</SecretAccessKey><SessionToken>test-session</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration></Credentials>" } },
        .{ .method = .POST, .path = "/model/amazon.titan-embed-text-v2%3A0/invoke", .respond = .{ .body = "{\"embedding\":[0.1,0.2]}" } },
    });
    defer server.deinit();
    const raw = try std.fmt.allocPrint(alloc,
        \\{{"i":{{"type":"embeddings","field":"body","dimension":2,"embedder":{{"provider":"bedrock","model":"amazon.titan-embed-text-v2:0","region":"us-east-1","url":{f},"rate_limit":{{"requests_per_minute":1}}}}}}}}
    , .{std.json.fmt(server.baseUrl(), .{})});
    defer alloc.free(raw);
    var managed = try ManagedEmbedder.initFromIndexesJsonWithOptions(alloc, raw, .{ .io = io, .provider_runtime = &runtime });
    defer managed.deinit();
    const entry = &managed.entries[0];
    var config = try embeddingHttpClientConfig(entry);
    try std.testing.expect(config.attempt_observer == null);
    config.timeouts = httpx.Timeouts.uniform(500);
    config.timeouts.request_ms = 500;
    var client = httpx.Client.initWithConfig(alloc, io, config);
    defer client.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "token", .data = "test-web-identity" });
    const token_path = try tmp.dir.realPathFileAlloc(io, "token", alloc);
    defer alloc.free(token_path);
    const sts = try std.fmt.allocPrint(alloc, "{s}/sts", .{server.baseUrl()});
    defer alloc.free(sts);
    var provider = bedrock_provider.Provider.init(alloc, &client, .{
        .region = "us-east-1",
        .endpoint = server.baseUrl(),
        .attempt_observer = embeddingAttemptObserver(entry),
        .credential_source = .{ .web_identity = .{ .role_arn = "test-role", .token_file = token_path, .sts_endpoint = sts } },
    });
    defer provider.deinit();
    const Run = struct {
        fn run(a: std.mem.Allocator, p: *bedrock_provider.Provider, err_out: *?anyerror) !void {
            runInner(a, p) catch |err| {
                err_out.* = err;
            };
        }
        fn runInner(a: std.mem.Allocator, p: *bedrock_provider.Provider) !void {
            var result = try p.embedText(a, "amazon.titan-embed-text-v2:0", &.{"hello"});
            defer result.deinit();
            try std.testing.expectEqual(@as(usize, 1), result.vectors.len);
            try std.testing.expectError(error.Timeout, p.embedText(a, "amazon.titan-embed-text-v2:0", &.{"again"}));
        }
    };
    var failure: ?anyerror = null;
    var group = std.Io.Group.init;
    defer group.cancel(io);
    try group.concurrent(io, Run.run, .{ alloc, &provider, &failure });
    try server.handleOne();
    try server.handleOne();
    try group.await(io);
    if (failure) |err| return err;
    try std.testing.expectEqual(@as(u32, 0), entry.quota.?.limiter().in_flight);
}

pub fn testBedrockRequestFormatConfiguration() !void {
    const alloc = std.testing.allocator;

    var system_profile = try ManagedEmbedder.initFromIndexesJson(alloc,
        \\{"bedrock_idx":{"type":"embeddings","field":"body","dimension":1024,"embedder":{"provider":"bedrock","model":"us.amazon.titan-embed-image-v1:0","region":"us-east-1"}}}
    );
    defer system_profile.deinit();
    try std.testing.expectEqual(bedrock_provider.RequestFormat.titan_multimodal, system_profile.entries[0].bedrock_request_format);

    var application_profile = try ManagedEmbedder.initFromIndexesJson(alloc,
        \\{"bedrock_idx":{"type":"embeddings","field":"body","dimension":1024,"embedder":{"provider":"bedrock","model":"arn:aws:bedrock:us-east-1:123456789012:application-inference-profile/team-embeddings","request_format":"titan_multimodal","region":"us-east-1"}}}
    );
    defer application_profile.deinit();
    try std.testing.expectEqual(bedrock_provider.RequestFormat.titan_multimodal, application_profile.entries[0].bedrock_request_format);

    try std.testing.expectError(
        error.BedrockRequestFormatRequired,
        ManagedEmbedder.initFromIndexesJson(alloc,
            \\{"bedrock_idx":{"type":"embeddings","field":"body","dimension":1024,"embedder":{"provider":"bedrock","model":"arn:aws:bedrock:us-east-1:123456789012:application-inference-profile/team-embeddings","region":"us-east-1"}}}
        ),
    );
}

test "managed embedder preserves antfly api_url path for shared antfly endpoint" {
    const Local = struct {
        fn dense(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn sparse(_: *anyopaque, alloc: std.mem.Allocator, _: []const u8, _: []const []const u8) ![]db_embedder.SparseEmbedding {
            return try alloc.alloc(db_embedder.SparseEmbedding, 0);
        }
    };

    const FakeApp = struct {
        fn executor() http_common.RequestExecutor {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            if (req.method == .GET) return .{
                .status = 200,
                .content_type = try alloc.dupe(u8, "application/json"),
                .body = try alloc.dupe(u8, "{\"embedders\":{\"remote-model\":{}}}"),
            };
            try std.testing.expectEqual(http_common.Method.POST, req.method);
            try std.testing.expect(std.mem.endsWith(u8, req.uri, "/ai/v1/embed"));
            try std.testing.expect(std.mem.indexOf(u8, req.body, "\"model\":\"remote-model\"") != null);
            return .{
                .status = 200,
                .content_type = try alloc.dupe(u8, "application/json"),
                .body = try alloc.dupe(u8,
                    \\{"data":[{"embedding":[0.75,0.5,0.25]}]}
                ),
            };
        }
    };

    var listener = std_http_listener.StdHttpListener.init(std.testing.allocator, .{}, FakeApp.executor());
    defer listener.deinit();
    try listener.start();

    const base_uri = try listener.baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_uri);
    const shared_antfly_uri = try std.fmt.allocPrint(std.testing.allocator, "{s}/ai/v1", .{base_uri});
    defer std.testing.allocator.free(shared_antfly_uri);

    var local = Local{};
    const provider = AntflyProvider{
        .ptr = &local,
        .embed_dense_texts = Local.dense,
        .embed_sparse_texts = Local.sparse,
    };

    const indexes_json = try std.fmt.allocPrint(std.testing.allocator,
        \\{{"semantic_idx":{{"type":"embeddings","field":"body","dimension":3,"embedder":{{"provider":"antfly","model":"remote-model","api_url":"{s}"}}}}}}
    , .{shared_antfly_uri});
    defer std.testing.allocator.free(indexes_json);

    var managed = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator, indexes_json, provider);
    defer managed.deinit();

    try std.testing.expectEqualStrings(shared_antfly_uri, managed.entries[0].base_url);

    const vector = try managed.embedQuery(std.testing.allocator, "semantic_idx", "alpha concept");
    defer std.testing.allocator.free(vector);
    try std.testing.expectEqualSlices(f32, &.{ 0.75, 0.5, 0.25 }, vector);
}

test "managed embedder query template supports remoteText and surfaces permanent helper failures" {
    const FakeApp = struct {
        fn executor() http_common.RequestExecutor {
            return .{
                .ptr = undefined,
                .vtable = &.{
                    .execute = execute,
                },
            };
        }

        fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            try std.testing.expectEqual(http_common.Method.GET, req.method);
            if (std.mem.endsWith(u8, req.uri, "/doc.txt")) {
                return .{
                    .status = 200,
                    .content_type = try alloc.dupe(u8, "text/plain"),
                    .body = try alloc.dupe(u8, "alpha concept"),
                };
            }
            if (std.mem.endsWith(u8, req.uri, "/missing.pdf")) {
                return .{
                    .status = 404,
                    .content_type = try alloc.dupe(u8, "application/pdf"),
                    .body = try alloc.dupe(u8, ""),
                };
            }
            return error.TestUnexpectedResult;
        }
    };

    var listener = std_http_listener.StdHttpListener.init(std.testing.allocator, .{}, FakeApp.executor());
    defer listener.deinit();
    try listener.start();

    const base_uri = try listener.baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_uri);

    const text_url = try std.fmt.allocPrint(std.testing.allocator, "{s}/doc.txt", .{base_uri});
    defer std.testing.allocator.free(text_url);
    const rendered_text = try renderQueryTemplate(std.testing.allocator, "{{remoteText url=this}}", text_url);
    defer std.testing.allocator.free(rendered_text);
    try validateRenderedTemplate(std.testing.allocator, rendered_text);
    try std.testing.expectEqualStrings("alpha concept", std.mem.trim(u8, rendered_text, &std.ascii.whitespace));

    const pdf_url = try std.fmt.allocPrint(std.testing.allocator, "{s}/missing.pdf", .{base_uri});
    defer std.testing.allocator.free(pdf_url);
    const rendered_pdf = try renderQueryTemplate(std.testing.allocator, "{{remotePDF url=this}}", pdf_url);
    defer std.testing.allocator.free(rendered_pdf);
    try std.testing.expectError(QueryTemplateError.PermanentPromptFailure, validateRenderedTemplate(std.testing.allocator, rendered_pdf));
}

fn testManagedBedrockDimensionProbeCache(validation: bool) !void {
    const alloc = std.testing.allocator;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"type":"embeddings","field":"body","embedder":{"provider":"bedrock","model":"amazon.titan-embed-text-v2:0","region":"us-east-1","url":"http://127.0.0.1:1","requests_per_minute":0}}
    , .{});
    defer parsed.deinit();
    var cfg = try parseEmbeddingsIndexConfigFromValue(alloc, parsed.value);
    defer cfg.deinit();
    var registry = provider_limits.Registry.init(alloc);
    defer registry.deinit();
    var runtime = ProviderRuntime.init(alloc, std.testing.io);
    runtime.limits = &registry;
    defer runtime.deinit();
    const cache = try runtime.bedrock_credentials.cacheForRegion("us-east-1");
    cache.deinit(alloc);
    const options = InitOptions{ .io = std.testing.io, .provider_runtime = &runtime };
    const embedder = parsed.value.object.get("embedder").?;
    for (0..2) |attempt| {
        std.debug.print("BEDROCK_PROBE_CACHE validation={} attempt={d} expects CredentialCacheClosed\n", .{ validation, attempt });
        const result = if (validation)
            resolveEmbeddingDimensionsForManagedConfigWithValidation(alloc, "probe", cfg.value, embedder, options, .strict)
        else
            resolveEmbeddingDimensionsForManagedConfig(alloc, "probe", cfg.value, embedder, options);
        try std.testing.expectError(error.CredentialCacheClosed, result);
        try std.testing.expect(runtime.http_client.load(.acquire) != null);
        try std.testing.expect(cache == try runtime.bedrock_credentials.cacheForRegion("us-east-1"));
        try std.testing.expectEqual(@as(usize, 1), runtime.bedrock_credentials.by_region.count());
    }
}

test "managed embedder temporary dimension probe reaches borrowed Bedrock cache" {
    try testManagedBedrockDimensionProbeCache(false);
}

test "managed embedder validating dimension probe reaches borrowed Bedrock cache" {
    try testManagedBedrockDimensionProbeCache(true);
}

fn testManagedBedrockCacheEntry(alloc: std.mem.Allocator, region: []const u8) !ManagedEmbeddingEntry {
    const index_name = try alloc.dupe(u8, "probe");
    errdefer alloc.free(index_name);
    const model = try alloc.dupe(u8, "amazon.titan-embed-text-v2:0");
    errdefer alloc.free(model);
    const base_url = try alloc.dupe(u8, "http://127.0.0.1:1");
    errdefer alloc.free(base_url);
    return .{
        .alloc = alloc,
        .io = std.testing.io,
        .index_name = index_name,
        .provider = .bedrock,
        .model = model,
        .base_url = base_url,
        .region = try alloc.dupe(u8, region),
        .dimensions = 2,
    };
}

fn testManagedBedrockOwnedCacheCleanup(alloc: std.mem.Allocator) !void {
    var entries = [_]ManagedEmbeddingEntry{try testManagedBedrockCacheEntry(alloc, "us-east-1")};
    defer entries[0].deinit(alloc);
    try attachManagedBedrockCredentialCaches(alloc, &entries, null);
    try std.testing.expect(entries[0].owns_bedrock_credentials);
    try std.testing.expect(!entries[0].bedrock_credentials.?.closed.load(.acquire));
    try std.testing.expect(entries[0].provider_runtime == null);
}

fn testManagedBedrockBorrowedCacheCleanup(alloc: std.mem.Allocator) !void {
    var runtime = ProviderRuntime.init(alloc, std.testing.io);
    defer runtime.deinit();
    var east: ?*bedrock_provider.CredentialCache = null;
    for ([_][]const u8{ "us-east-1", "us-west-2", "us-east-1" }) |region| {
        var entries = [_]ManagedEmbeddingEntry{try testManagedBedrockCacheEntry(alloc, region)};
        defer entries[0].deinit(alloc);
        try attachManagedBedrockCredentialCaches(alloc, &entries, &runtime);
        const cache = entries[0].bedrock_credentials.?;
        try std.testing.expect(!entries[0].owns_bedrock_credentials);
        try std.testing.expect(!cache.closed.load(.acquire));
        if (std.mem.eql(u8, region, "us-east-1")) {
            if (east) |previous| try std.testing.expect(previous == cache);
            east = cache;
        } else {
            try std.testing.expect(east.? != cache);
        }
    }
    try std.testing.expectEqual(@as(usize, 2), runtime.bedrock_credentials.by_region.count());
    try std.testing.expect(!east.?.closed.load(.acquire));
}

test "managed embedder probe cache owned allocation failures clean up" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, testManagedBedrockOwnedCacheCleanup, .{});
}

test "managed embedder probe cache borrowed allocation failures preserve region ownership" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, testManagedBedrockBorrowedCacheCleanup, .{});
}

test "managed embedder probe cache attachment leaves other providers unchanged" {
    const alloc = std.testing.allocator;
    var runtime = ProviderRuntime.init(alloc, std.testing.io);
    defer runtime.deinit();
    var entries = [_]ManagedEmbeddingEntry{try testManagedBedrockCacheEntry(alloc, "us-east-1")};
    defer entries[0].deinit(alloc);
    entries[0].provider = .openai;
    try attachManagedBedrockCredentialCaches(alloc, &entries, &runtime);
    try std.testing.expect(entries[0].bedrock_credentials == null);
    try std.testing.expect(!entries[0].owns_bedrock_credentials);
    try std.testing.expect(entries[0].provider_runtime == null);
    try std.testing.expectEqual(@as(usize, 0), runtime.bedrock_credentials.by_region.count());
}

test "managed embedder declared dimensions skip temporary Bedrock cache construction" {
    const alloc = std.testing.allocator;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"type":"embeddings","field":"body","dimension":2,"embedder":{"provider":"bedrock","model":"amazon.titan-embed-text-v2:0","region":"us-east-1","url":"http://127.0.0.1:1"}}
    , .{});
    defer parsed.deinit();
    var cfg = try parseEmbeddingsIndexConfigFromValue(alloc, parsed.value);
    defer cfg.deinit();
    var runtime = ProviderRuntime.init(alloc, std.testing.io);
    defer runtime.deinit();
    const dimensions = try resolveEmbeddingDimensionsForManagedConfig(
        alloc,
        "probe",
        cfg.value,
        parsed.value.object.get("embedder").?,
        .{ .io = std.testing.io, .provider_runtime = &runtime },
    );
    try std.testing.expectEqual(@as(u32, 2), dimensions);
    try std.testing.expectEqual(@as(usize, 0), runtime.bedrock_credentials.by_region.count());
    try std.testing.expect(runtime.http_client.load(.acquire) == null);
}

test "managed embedder propagates requested dimensions and pins across HTTP text and media transports" {
    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    const Probe = struct {
        const identity = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        fn request(req: httpx.testing_mod.RequestInfo) !void {
            var envelope: ?httpx.attachment_envelope.Envelope = null;
            defer if (envelope) |*owned| owned.deinit();
            const bytes = if (std.mem.eql(u8, req.header("Content-Type") orelse "", httpx.attachment_envelope.content_type)) blk: {
                envelope = try httpx.attachment_envelope.parseAlloc(std.testing.allocator, req.body, .{});
                break :blk envelope.?.metadata;
            } else req.body;
            const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, bytes, .{});
            defer parsed.deinit();
            try std.testing.expectEqual(@as(i64, 128), parsed.value.object.get("dimensions").?.integer);
            try std.testing.expectEqualStrings(identity, parsed.value.object.get("model_identity").?.string);
        }
        fn run(alloc: std.mem.Allocator, test_io: std.Io, base: []const u8, failure: *?anyerror) std.Io.Cancelable!void {
            var client = httpx.Client.initWithConfig(alloc, test_io, .{ .keep_alive = false });
            defer client.deinit();
            var provider = antfly_provider_mod.Provider.init(alloc, &client, base);
            defer provider.deinit();
            provider.model_identity = identity;
            provider.requested_dense_dimensions = 128;
            provider.numeric_dense_dimensions = 128;
            for (0..3) |kind| {
                provider.setFramedAttachments(kind == 2);
                var result = (if (kind == 0)
                    provider.embedWithTask(alloc, "embeddinggemma2", &.{"test"}, "RETRIEVAL_DOCUMENT", null)
                else
                    provider.embedParts(alloc, "embeddinggemma2", &.{.{ .binary = .{ .mime_type = "image/png", .data = "test" } }})) catch |err| {
                    failure.* = err;
                    return;
                };
                defer result.deinit();
                std.testing.expectEqual(@as(usize, 128), result.dimension) catch |err| {
                    failure.* = err;
                    return;
                };
            }
        }
    };
    var vector: [128]f32 = @splat(0);
    vector[0] = 1;
    const body = try std.json.Stringify.valueAlloc(a, .{ .model_identity = Probe.identity, .data = [_]struct { embedding: []const f32 }{.{ .embedding = &vector }} }, .{});
    defer a.free(body);
    var server = try httpx.TestServer.start(a, io, &.{.{ .method = .POST, .path = "/embed", .max_uses = 3, .assert_request = Probe.request, .respond = .{ .body = body } }});
    defer server.deinit();
    var failure: ?anyerror = null;
    var group = std.Io.Group.init;
    defer group.cancel(io);
    try group.concurrent(io, Probe.run, .{ a, io, server.baseUrl(), &failure });
    for (0..3) |_| try server.handleOne();
    try group.await(io);
    if (failure) |err| return err;
}

pub fn testSparseCacheRevision() !void {
    const Local = struct {
        fn dense(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![][]f32 {
            return error.TestUnexpectedResult;
        }
        fn sparse(_: *anyopaque, a: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![]db_embedder.SparseEmbedding {
            return a.alloc(db_embedder.SparseEmbedding, 0);
        }
        fn controlledSparse(ptr: *anyopaque, a: std.mem.Allocator, _: []const u8, texts: []const []const u8, context: EmbeddingRequestContext) ![]db_embedder.SparseEmbedding {
            try context.check();
            try std.testing.expectEqual(@as(?[32]u8, @as([32]u8, @splat(7))), context.model_revision);
            try std.testing.expectEqual(@as(usize, 1), texts.len);
            const calls: *u8 = @ptrCast(@alignCast(ptr));
            calls.* += 1;
            const out = try a.alloc(db_embedder.SparseEmbedding, 1);
            errdefer a.free(out);
            const indices = try a.dupe(u32, &.{7});
            errdefer a.free(indices);
            out[0] = .{ .indices = indices, .values = try a.dupe(f32, &.{7}) };
            return out;
        }
        fn controlledCapabilities(ptr: *anyopaque, a: std.mem.Allocator, name: []const u8, task: inference_work.Task, context: RequestContext) !inference_work.InferenceCapabilities {
            try context.check();
            try std.testing.expectEqual(@as(?u64, std.math.maxInt(u64)), context.deadline_ns);
            return capabilities(ptr, a, name, task);
        }
        fn capabilities(_: *anyopaque, _: std.mem.Allocator, _: []const u8, task: inference_work.Task) anyerror!inference_work.InferenceCapabilities {
            return .{ .task = task, .input_modalities = .{ .text = true }, .accepted_mime_types = .{ .text_plain = true }, .input_granularity = .item, .output = .embedding, .model_revision = @as([32]u8, @splat(7)) };
        }
    };
    var context: u8 = 0;
    var managed = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(std.testing.allocator, "{\"semantic_idx\":{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"local-model\"}}}", .{ .ptr = &context, .embed_dense_texts = Local.dense, .embed_sparse_texts = Local.sparse, .model_capabilities = Local.capabilities });
    defer managed.deinit();
    const dense_port = managed.denseInterface();
    const initial = (try dense_port.cache_revision_fn.?(dense_port.ptr, std.testing.allocator, "semantic_idx")).?;
    const derive = dense_port.cache_revision_from_model_fn.?;
    // Deriving the identity requires no provider capability callback.
    const namespace = dense_port.computation_namespace_fn.?;
    const alias = (try namespace(dense_port.ptr, std.testing.allocator, "semantic_idx", .{ .capabilities = null })).?;
    try std.testing.expect(!std.meta.eql(alias, initial));
    try std.testing.expect(!std.meta.eql(alias, (try derive(dense_port.ptr, std.testing.allocator, "semantic_idx", @splat(0))).?));
    managed.entries[0].antfly_provider.?.model_capabilities = null;
    try std.testing.expectEqual(initial, (try derive(dense_port.ptr, std.testing.allocator, "semantic_idx", @splat(7))).?);
    managed.entries[0].antfly_provider.?.model_capabilities = Local.capabilities;
    inline for (.{ "truncate", "query_instruction", "input_type", "document_input_type", "model_identity" }) |field| {
        @field(managed.entries[0], field) = try std.testing.allocator.dupe(u8, "different-setting");
        const changed = (try dense_port.cache_revision_fn.?(dense_port.ptr, std.testing.allocator, "semantic_idx")).?;
        try std.testing.expect(!std.mem.eql(u8, &initial, &changed));
        std.testing.allocator.free(@field(managed.entries[0], field));
        @field(managed.entries[0], field) = "";
    }
    const original_url = managed.entries[0].base_url;
    managed.entries[0].base_url = @constCast("https://other-endpoint.invalid");
    const moved = (try dense_port.cache_revision_fn.?(dense_port.ptr, std.testing.allocator, "semantic_idx")).?;
    try std.testing.expect(!std.mem.eql(u8, &initial, &moved));
    managed.entries[0].base_url = original_url;
    const original_api_key = managed.entries[0].api_key;
    managed.entries[0].api_key = .{ .literal = @constCast("tenant-a") };
    const tenant_a = (try dense_port.cache_revision_fn.?(dense_port.ptr, std.testing.allocator, "semantic_idx")).?;
    managed.entries[0].api_key = .{ .literal = @constCast("tenant-b") };
    const tenant_b = (try derive(dense_port.ptr, std.testing.allocator, "semantic_idx", @splat(7))).?;
    try std.testing.expect(!std.mem.eql(u8, &tenant_a, &tenant_b));
    managed.entries[0].api_key = original_api_key;
    managed.entries[0].sparse = true;
    const sparse = managed.sparseInterface();
    const revision = (try sparse.cache_revision_fn.?(sparse.ptr, std.testing.allocator, "semantic_idx")).?;
    try std.testing.expectEqual(@as([32]u8, @splat(7)), revision);
    const dense = managed.denseInterface();
    try std.testing.expect((try dense.cache_revision_fn.?(dense.ptr, std.testing.allocator, "semantic_idx")) == null);
    const control: RequestContext = .{ .io = std.testing.io, .deadline_ns = std.math.maxInt(u64) };
    managed.entries[0].antfly_provider.?.model_capabilities_with_context = Local.controlledCapabilities;
    const controlled_sparse = managed.sparseInterface().withRequestContext(control);
    try std.testing.expectEqual(@as(?[32]u8, @as([32]u8, @splat(7))), try controlled_sparse.captureRevision(std.testing.allocator, "semantic_idx"));
    managed.entries[0].antfly_provider.?.embed_sparse_texts_with_context = Local.controlledSparse;
    const generation = try controlled_sparse.captureGeneration(std.testing.allocator, "semantic_idx");
    const vectors = try controlled_sparse.withGeneration(generation).embedSparseBatch(std.testing.allocator, "semantic_idx", &.{ "first", "second" });
    defer db_embedder.freeSparseEmbeddingBatch(std.testing.allocator, vectors);
    try std.testing.expectEqual(@as(u8, 2), context);
    managed.entries[0].antfly_provider.?.model_capabilities_with_context = null;
    try std.testing.expectError(error.UncancellableInferenceProvider, controlled_sparse.captureRevision(std.testing.allocator, "semantic_idx"));
}

test "managed embedder endpoint access denial survives HTTP probing and runtime transport" {
    const a = std.testing.allocator;
    const Denied = struct {
        fn execute(_: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
            return .{ .status = 403, .content_type = try alloc.dupe(u8, "application/json"), .body = try alloc.dupe(u8, "{\"error\":\"forbidden\"}") };
        }
    };
    var marker: u8 = 0;
    var listener = std_http_listener.StdHttpListener.init(a, .{}, .{ .ptr = &marker, .vtable = &.{ .execute = Denied.execute } });
    defer listener.deinit();
    try listener.start();
    const base_uri = try listener.baseUri(a);
    defer a.free(base_uri);
    for ([_][]const u8{ "openai", "antfly" }) |provider| {
        const raw = try std.fmt.allocPrint(a, "{{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{{\"provider\":\"{s}\",\"model\":\"model\",\"api_url\":\"{s}\"}}}}", .{ provider, base_uri });
        defer a.free(raw);
        var parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
        defer parsed.deinit();
        try std.testing.expectError(error.InferenceEndpointAccessDenied, normalizeEmbeddingsIndexDimensionJsonWithOptions(a, "semantic", parsed.value, .{}));
    }
    const abi = @import("antfly_runtime_abi").error_abi;
    try std.testing.expectEqual(error.InferenceEndpointAccessDenied, abi.errorFromStatus(abi.statusFromError(error.InferenceEndpointAccessDenied)));
}

test "managed embedder rejects provider redirects without forwarding credentials or input" {
    const a = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    const Check = struct {
        fn request(req: httpx.testing_mod.RequestInfo) !void {
            try std.testing.expectEqualStrings("Bearer dummy-managed-provider-key", req.header("Authorization") orelse return error.MissingProviderCredential);
            try std.testing.expect(std.mem.indexOf(u8, req.body, "private-managed-embedding-input") != null);
        }

        fn serve(server: *httpx.TestServer, failure: *?anyerror) std.Io.Cancelable!void {
            server.handleOne() catch |err| switch (err) {
                error.Canceled => return error.Canceled,
                else => failure.* = err,
            };
        }
    };

    for ([_][]const u8{ "openai", "cohere" }) |provider| {
        for ([_]u16{ 307, 308 }) |status| {
            errdefer std.debug.print("managed embedding redirect: provider={s}, status={d}\n", .{ provider, status });
            var destination = try httpx.TestServer.start(a, io, &.{.{ .method = .POST, .path = "/capture", .respond = .{ .status = 400 } }});
            defer destination.deinit();
            const location = try destination.url("/capture");
            defer a.free(location);
            const response_headers: []const httpx.testing_mod.HeaderPair = &.{.{ .name = "Location", .value = location }};
            var origin = try httpx.TestServer.start(a, io, &.{.{
                .method = .POST,
                .path = if (std.mem.eql(u8, provider, "openai")) "/v1/embeddings" else "/v2/embed",
                .assert_request = Check.request,
                .respond = .{ .status = status, .headers = response_headers },
            }});
            defer origin.deinit();
            const config = try std.fmt.allocPrint(a,
                \\{{"semantic":{{"type":"embeddings","field":"body","dimension":2,"embedder":{{"provider":"{s}","model":"model","url":"{s}","api_key":"dummy-managed-provider-key"}}}}}}
            , .{ provider, origin.baseUrl() });
            defer a.free(config);
            var managed = try ManagedEmbedder.initFromIndexesJsonWithOptions(a, config, .{ .io = io, .bounded_http_request = true });
            defer managed.deinit();
            // Exercise the production managed path with its own permissive
            // client, independently of the direct OpenAI provider adapter.
            managed.owned_http_client.?.config.redirect_policy.follow_redirects = true;
            var origin_failure: ?anyerror = null;
            var destination_failure: ?anyerror = null;
            var group: std.Io.Group = .init;
            defer group.cancel(io);
            try group.concurrent(io, Check.serve, .{ &origin, &origin_failure });
            try group.concurrent(io, Check.serve, .{ &destination, &destination_failure });
            try std.testing.expectError(error.EmbedRequestFailed, managed.denseInterface().embedDenseBatchWithContext(
                a,
                "semantic",
                &.{"private-managed-embedding-input"},
                2,
                .{ .io = io, .deadline_ns = monotonicNowNs() + 5 * std.time.ns_per_s },
            ));
            group.cancel(io);
            if (origin_failure) |err| return err;
            if (destination_failure) |err| return err;
            try std.testing.expectEqual(@as(usize, 1), origin.route_hits[0]);
            try std.testing.expectEqual(@as(usize, 0), destination.route_hits[0]);
        }
    }
}

test "managed embedder Cloudflare compatibility preserves indexed results without resizing" {
    const a = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    const Check = struct {
        fn request(req: httpx.testing_mod.RequestInfo) !void {
            var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, req.body, .{});
            defer parsed.deinit();
            try std.testing.expect(!parsed.value.object.contains("dimensions"));
            try std.testing.expectEqualStrings("gateway", req.header("cf-aig-gateway-id").?);
        }
    };
    var server = try httpx.TestServer.start(a, io, &.{.{ .method = .POST, .path = "/embeddings", .assert_request = Check.request, .respond = .{ .body = "{\"data\":[{\"index\":1,\"embedding\":[0,1]},{\"index\":0,\"embedding\":[1,0]}]}" } }});
    defer server.deinit();
    var client = httpx.Client.init(a, io);
    defer client.deinit();
    var failure: ?anyerror = null;
    var group = std.Io.Group.init;
    const Fiber = struct {
        fn run(alloc: std.mem.Allocator, http: *httpx.Client, url: []const u8, out: *?anyerror) std.Io.Cancelable!void {
            var entry = ManagedEmbeddingEntry{ .alloc = alloc, .index_name = @constCast("test"), .provider = .cloudflare, .model = @constCast("@cf/test/embedding"), .base_url = @constCast(url), .gateway_id = "gateway", .dimensions = 2, .shared_http_client = http };
            defer entry.auth_header_cache.deinit(alloc);
            const vectors = embedBatchWithOpenAiCompatible(alloc, &entry, &.{ "first", "second" }, 2, .retrieval_document) catch |err| {
                out.* = err;
                return;
            };
            defer db_embedder.freeDenseEmbeddingBatch(alloc, vectors);
            std.testing.expectEqualSlices(f32, &.{ 1, 0 }, vectors[0]) catch |err| {
                out.* = err;
            };
            std.testing.expectEqualSlices(f32, &.{ 0, 1 }, vectors[1]) catch |err| {
                out.* = err;
            };
        }
    };
    group.concurrent(io, Fiber.run, .{ a, &client, server.baseUrl(), &failure }) catch return;
    try server.handleOne();
    group.await(io) catch {};
    if (failure) |err| return err;
}

test "managed embedder Cloudflare configuration survives every allocation failure" {
    const Check = struct {
        fn run(a: std.mem.Allocator) !void {
            var cfg = try embeddings_types.parseConfigFromSlice(a,
                \\{"provider":"cloudflare","account_id":"account","gateway_id":"gateway","model":"@cf/baai/bge-base-en-v1.5","dimensions":768,"api_key":"fixture"}
            );
            defer cfg.deinit(a);
            var copy = try cfg.clone(a);
            defer copy.deinit(a);
            try std.testing.expectEqualStrings("account", copy.account_id.?);
            try std.testing.expect(copy.account_id.?.ptr != cfg.account_id.?.ptr);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "managed embedder Cloudflare index declarations retain fixed dimensions" {
    for ([_]bool{ true, false }) |alias| {
        const config = EmbeddingRecipe{ .embedder = .{ .cloudflare_embedder_config = .{
            .provider = "cloudflare",
            .account_id = "account",
            .model = "@cf/baai/bge-base-en-v1.5",
            .dimensions = if (alias) null else 768,
            .dimension = if (alias) 768 else null,
        } } };
        try std.testing.expectEqual(@as(?u32, 768), try resolveDeclaredEmbeddingDimensions(config));
    }
}

test "new Google admission pins defaults and preserves explicit legacy execution" {
    const alloc = std.testing.allocator;
    var input = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"type":"embeddings","dimension":3072,"field":"body","embedder":{"provider":"vertex","project_id":"project"}}
    , .{});
    defer input.deinit();
    const normalized = (try normalizeGoogleEmbeddingDefaultsJson(alloc, input.value)).?;
    defer alloc.free(normalized);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, normalized, .{});
    defer parsed.deinit();
    const config = parsed.value.object.get("embedder").?.object;
    try std.testing.expectEqualStrings("gemini-embedding-2", config.get("model").?.string);
    try std.testing.expectEqualStrings("embed_content", config.get("request_format").?.string);
    try std.testing.expectEqualStrings("prompt", config.get("task_encoding").?.string);
    try std.testing.expectEqualStrings("global", config.get("location").?.string);
    try std.testing.expectEqual(@as(?[]u8, null), try normalizeGoogleEmbeddingDefaultsJson(alloc, parsed.value));
    var legacy = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"type":"embeddings","field":"body","dimension":3072,"embedder":{"provider":"vertex","project_id":"project","model":"gemini-embedding-001","request_format":"predict"}}
    , .{});
    defer legacy.deinit();
    const legacy_raw = (try normalizeGoogleEmbeddingDefaultsJson(alloc, legacy.value)).?;
    defer alloc.free(legacy_raw);
    var pinned = try std.json.parseFromSlice(std.json.Value, alloc, legacy_raw, .{});
    defer pinned.deinit();
    try std.testing.expectEqualStrings("task_type", pinned.value.object.get("embedder").?.object.get("task_encoding").?.string);
    const identity = try embeddingSemanticProducerJsonAlloc(alloc, parsed.value);
    defer alloc.free(identity);
    try std.testing.expect(std.mem.indexOf(u8, identity, "\"task_encoding\":\"prompt\"") != null);
    try parsed.value.object.put(parsed.arena.allocator(), "semantic_producer", .{ .string = identity });
    try std.testing.expectEqual(@as(?[]u8, null), try normalizeGoogleEmbeddingDefaultsJson(alloc, parsed.value));
}

test "admitted legacy Google catalogs keep absent protocol and task fields on migration" {
    const alloc = std.testing.allocator;
    var input = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"type":"embeddings","dimension":3072,"field":"body","embedder":{"provider":"vertex","project_id":"project","location":"us-central1","model":"gemini-embedding-001"}}
    , .{});
    defer input.deinit();
    const raw = (try normalizeAdmittedEmbeddingsIndexDimensionJsonForCatalogWithOptions(alloc, "dense", input.value, input.value, .{})).?;
    defer alloc.free(raw);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{});
    defer parsed.deinit();
    const config = parsed.value.object.get("embedder").?.object;
    try std.testing.expect(config.get("request_format") == null);
    try std.testing.expect(config.get("task_encoding") == null);
    const identity = parsed.value.object.get("semantic_producer").?.string;
    try std.testing.expect(std.mem.indexOf(u8, identity, "\"request_format\":\"\"") != null);
}

test "Google transport and task encoding bind execution and distinguish semantic identity" {
    const alloc = std.testing.allocator;
    var modern = try ManagedEmbedder.initFromIndexesJson(alloc,
        \\{"dense":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"vertex","project_id":"project","location":"global","model":"future-model","request_format":"embed_content","task_encoding":"prompt","batch_size":1}}}
    );
    defer modern.deinit();
    try std.testing.expectEqual(vertex_provider.RequestFormat.embed_content, modern.entries[0].google_request_format);
    try std.testing.expectEqual(vertex_provider.TaskEncoding.prompt, modern.entries[0].google_task_encoding);
    var legacy = try ManagedEmbedder.initFromIndexesJson(alloc,
        \\{"dense":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"vertex","project_id":"project","location":"global","model":"future-model"}}}
    );
    defer legacy.deinit();
    try std.testing.expectEqual(vertex_provider.RequestFormat.predict, legacy.entries[0].google_request_format);
    try std.testing.expectEqual(vertex_provider.TaskEncoding.task_type, legacy.entries[0].google_task_encoding);
    try std.testing.expect(!managedEmbeddingEntriesSemanticallyEquivalent(&modern.entries[0], &legacy.entries[0]));
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"vertex","project_id":"project","location":"global","model":"future-model","request_format":"embed_content","task_encoding":"prompt"}}
    , .{});
    defer parsed.deinit();
    const identity = try embeddingSemanticProducerJsonAlloc(alloc, parsed.value);
    defer alloc.free(identity);
    try parsed.value.object.put(parsed.arena.allocator(), "semantic_producer", .{ .string = identity });
    const stored = try embeddingCatalogSemanticProducerJsonAllocWithOptions(alloc, parsed.value, .{});
    defer alloc.free(stored);
    try std.testing.expectEqualStrings(identity, stored);
    try parsed.value.object.getPtr("embedder").?.object.put(parsed.arena.allocator(), "task_encoding", .{ .string = "none" });
    try std.testing.expectError(error.InvalidEmbeddingArtifactProducer, embeddingCatalogSemanticProducerJsonAllocWithOptions(alloc, parsed.value, .{}));
}

test "Google public admission resolves missing model before probing and persists modern defaults" {
    const alloc = std.testing.allocator;
    var input = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"type":"embeddings","dimension":3,"field":"body","validation":"defer_probe","embedder":{"provider":"gemini","api_key":"test-key","url":"http://127.0.0.1:1"}}
    , .{});
    defer input.deinit();
    const raw = (try normalizeEmbeddingsIndexDimensionJsonWithOptions(alloc, "dense", input.value, .{})).?;
    defer alloc.free(raw);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{});
    defer parsed.deinit();
    const config = parsed.value.object.get("embedder").?.object;
    try std.testing.expectEqualStrings("gemini-embedding-2", config.get("model").?.string);
    try std.testing.expectEqualStrings("embed_content", config.get("request_format").?.string);
    try std.testing.expectEqualStrings("prompt", config.get("task_encoding").?.string);
    const identity = try embeddingCatalogSemanticProducerJsonAllocWithOptions(alloc, parsed.value, .{});
    defer alloc.free(identity);
    try std.testing.expect(std.mem.indexOf(u8, identity, "test-key") == null);
    const replayed = try normalizeAdmittedEmbeddingsIndexDimensionJsonForCatalogWithOptions(alloc, "dense", parsed.value, parsed.value, .{});
    defer if (replayed) |value| alloc.free(value);
    try std.testing.expect(replayed == null);
}

pub fn testRetainedTextGenerationLease() !void {
    const a = std.testing.allocator;
    const Local = struct {
        revision: u8 = 7,
        calls: usize = 0,
        fn dense(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![][]f32 {
            return error.TestUnexpectedResult;
        }
        fn sparse(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![]db_embedder.SparseEmbedding {
            return error.TestUnexpectedResult;
        }
        fn capabilities(raw: *anyopaque, _: std.mem.Allocator, _: []const u8, task: inference_work.Task) anyerror!inference_work.InferenceCapabilities {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return .{ .task = task, .input_modalities = .{ .text = true }, .accepted_mime_types = .{ .text_plain = true }, .input_granularity = .item, .output = .embedding, .model_revision = @as([32]u8, @splat(self.revision)) };
        }
        fn controlled(raw: *anyopaque, alloc: std.mem.Allocator, _: []const u8, texts: []const []const u8, context: EmbeddingRequestContext) anyerror![][]f32 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as([32]u8, @splat(7)), context.model_revision.?);
            try std.testing.expect(context.model_identity == null);
            try std.testing.expectEqual(EmbeddingTaskType.retrieval_document, context.task_type);
            try std.testing.expectEqual(@as(?u32, 1), context.dimensions);
            try std.testing.expectEqualStrings("hello", texts[0]);
            if (self.revision != 7) return error.InferenceCapabilitiesStale;
            const rows = try alloc.alloc([]f32, 1);
            errdefer alloc.free(rows);
            rows[0] = try alloc.dupe(f32, &.{7});
            self.calls += 1;
            self.revision = 9;
            return rows;
        }
    };
    var local: Local = .{};
    var managed = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(a, "{\"semantic_idx\":{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":1,\"embedder\":{\"provider\":\"antfly\",\"model\":\"local-model\"}}}", .{ .ptr = &local, .embed_dense_texts = Local.dense, .embed_sparse_texts = Local.sparse, .embed_dense_texts_with_context = Local.controlled, .model_capabilities = Local.capabilities });
    defer managed.deinit();
    const provider = managed.denseInterface();
    const generation = try provider.captureTextGeneration(a, "semantic_idx");
    const leased = provider.withTextGeneration(generation);
    const vectors = try leased.embedDenseBatch(a, "semantic_idx", &.{"hello"}, 1);
    defer db_embedder.freeDenseEmbeddingBatch(a, vectors);
    try std.testing.expectEqual(@as(f32, 7), vectors[0][0]);
    try std.testing.expectError(error.EnrichmentSourceChanged, provider.requireTextGeneration(a, "semantic_idx", generation));
    try std.testing.expectError(error.InferenceCapabilitiesStale, leased.embedDenseBatch(a, "semantic_idx", &.{"hello"}, 1));
    try std.testing.expectEqual(@as(usize, 1), local.calls);
}

test "Google canonical Vertex artifact identities retain their pinned execution location" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "global", "us", "eu", "us-central1" }) |location| {
        var parsed = try std.json.parseFromSlice(std.json.Value, a,
            \\{"owner":{"type":"embeddings","field":"body","dimension":3072,"embedding_name":"dense","embedder":{"provider":"vertex","model":"gemini-embedding-2","project_id":"project","location":"global","request_format":"embed_content","task_encoding":"prompt"}},"enrichments":[{"name":"dense","kind":"embedding","field":"body","expected_dims":3072}]}
        , .{});
        defer parsed.deinit();
        const owner = parsed.value.object.getPtr("owner").?;
        try owner.object.getPtr("embedder").?.object.put(parsed.arena.allocator(), "location", .{ .string = location });
        if (std.mem.eql(u8, location, "us-central1")) {
            const config = &owner.object.getPtr("embedder").?.object;
            try config.put(parsed.arena.allocator(), "model", .{ .string = "gemini-embedding-001" });
            try config.put(parsed.arena.allocator(), "request_format", .{ .string = "predict" });
            try config.put(parsed.arena.allocator(), "task_encoding", .{ .string = "task_type" });
        }
        const identity = try embeddingSemanticProducerJsonAlloc(a, owner.*);
        defer a.free(identity);
        try owner.object.put(parsed.arena.allocator(), "semantic_producer", .{ .string = identity });
        try parsed.value.object.getPtr("enrichments").?.array.items[0].object.put(parsed.arena.allocator(), "producer_json", .{ .string = identity });
        const raw = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
        defer a.free(raw);
        var managed = try ManagedEmbedder.initFromIndexesJson(a, raw);
        defer managed.deinit();
        try std.testing.expectEqualStrings(location, managed.entries[0].location);
        var producer = try std.json.parseFromSlice(std.json.Value, a, identity, .{});
        defer producer.deinit();
        const comparison = (try semanticProducerComparisonConfigJsonAlloc(a, producer.value)).?;
        defer a.free(comparison);
        var config = try embeddings_types.parseConfigFromSlice(a, comparison);
        defer config.deinit(a);
        try std.testing.expectEqualStrings(location, config.location);
    }
}

test "managed embedder retries TLS transport reads within the query budget" {
    const Probe = struct {
        calls: usize = 0,
        failure: anyerror,

        fn embed(_: std.mem.Allocator, _: *const ManagedEmbeddingEntry, probe: *@This()) !usize {
            probe.calls += 1;
            if (probe.calls == 1) return probe.failure;
            return probe.calls;
        }
    };
    const a = std.testing.allocator;
    const entry: ManagedEmbeddingEntry = .{
        .alloc = a,
        .index_name = @constCast("semantic"),
        .provider = .openai,
        .model = @constCast("remote"),
        .base_url = @constCast("https://example.invalid"),
        .dimensions = 3,
        .io = std.testing.io,
        .deadline_ns = monotonicNowNs() + 5 * std.time.ns_per_s,
    };
    var transport = Probe{ .failure = error.TlsTransportReadFailed };
    const attempts = try withQueryEmbeddingRetry(usize, a, &entry, Probe.embed, .{&transport}, .retrieval_query, null);
    try std.testing.expectEqual(@as(usize, 2), attempts);

    var invalid_record = Probe{ .failure = error.TlsBadRecordMac };
    try std.testing.expectError(error.TlsBadRecordMac, withQueryEmbeddingRetry(usize, a, &entry, Probe.embed, .{&invalid_record}, .retrieval_query, null));
    try std.testing.expectEqual(@as(usize, 1), invalid_record.calls);
}

test "managed embedder capability refresh serves stale while one passive refresh runs" {
    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var server = httpx.TestServer.start(a, io, &.{
        .{ .method = .GET, .path = "/ai/v1/models", .max_uses = 1, .respond = .{
            .body = "{\"embedders\":{\"remote\":{\"inputs\":[\"text\"]}}}",
        } },
        .{ .method = .GET, .path = "/ai/v1/models", .max_uses = 1, .respond = .{
            .status = 503,
            .headers = &.{.{ .name = remote_capabilities.model_activation_header, .value = "supported" }},
        } },
    }) catch |err| switch (err) {
        error.Unexpected => return error.SkipZigTest,
        else => return err,
    };
    defer server.deinit();
    var http = httpx.Client.initWithConfig(a, io, .{ .keep_alive = false, .retry_policy = .{ .max_retries = 0 } });
    defer http.deinit();
    var cache = remote_capabilities.Cache.init(a, io);
    defer cache.deinit();

    const Prime = struct {
        fn run(c: *remote_capabilities.Cache, h: *httpx.Client, url: []const u8) !void {
            const lease = try c.getOrDiscoverLease(h, url, "remote", .embed, &.{});
            try std.testing.expect(lease.capabilities != null);
        }
    };
    var prime = try io.concurrent(Prime.run, .{ &cache, &http, server.baseUrl() });
    try server.handleOne();
    try prime.await(io);
    var entries = cache.entries.iterator();
    entries.next().?.value_ptr.expires_at_ns = 0;

    const context: remote_capabilities.WaitContext = .{ .refresh_in_background = true };
    for (0..3) |_| {
        const lease = try cache.getOrDiscoverLeaseWithContext(&http, server.baseUrl(), "remote", .embed, &.{}, context);
        try std.testing.expect(lease.capabilities.?.input_modalities.text);
    }
    try server.handleOne();
    try cache.refreshes.await(io);
    entries = cache.entries.iterator();
    try std.testing.expect(entries.next().?.value_ptr.refresh_not_before_ns > monotonicNowNs());
}

test "managed embedder stops document publication on discovery failure" {
    const a = std.testing.allocator;
    const Service = struct {
        attempts: std.atomic.Value(usize) = .init(0),

        fn execute(raw: *anyopaque, _: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(http_common.Method.GET, request.method);
            try std.testing.expectEqualStrings("write-heavy", request.header("X-Antfly-Inference-Workload-Type") orelse "");
            _ = self.attempts.fetchAdd(1, .monotonic);
            return .{ .status = 502 };
        }
    };
    var service = Service{};
    var listener = std_http_listener.StdHttpListener.init(a, .{}, .{ .ptr = &service, .vtable = &.{ .execute = Service.execute } });
    defer listener.deinit();
    try listener.start();
    const url = try listener.baseUri(a);
    defer a.free(url);
    var managed = try ManagedEmbedder.initFromIndexesJsonWithOptions(
        a,
        "{\"semantic\":{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"remote\"}}}",
        .{ .io = std.testing.io, .inference_api_url = url },
    );
    defer managed.deinit();
    try std.testing.expectError(error.InferenceCapacityUnavailable, managed.denseInterface().captureTextGeneration(a, "semantic"));
    try std.testing.expect(service.attempts.load(.monotonic) > 0);
}

test "managed embedder reuses query discovery across requests and retries hosted capacity" {
    const a = std.testing.allocator;
    const Service = struct {
        discoveries: std.atomic.Value(u32) = .init(0),
        embeds: std.atomic.Value(u32) = .init(0),

        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const request_id = request.header(remote_capabilities.parent_request_id_header) orelse return error.MissingRequestID;
            const document = std.mem.eql(u8, "document", request_id);
            try std.testing.expectEqualStrings(if (document) "write-heavy" else "read-heavy", request.header("X-Antfly-Inference-Workload-Type") orelse "");
            if (request.method == .GET) {
                try std.testing.expectEqualStrings(if (document) "document" else "first", request_id);
                try std.testing.expect(std.mem.endsWith(u8, request.uri, "/models?model=remote&task=embed&operation=embed"));
                _ = self.discoveries.fetchAdd(1, .monotonic);
                return .{ .status = 200, .body = try alloc.dupe(u8, "{\"embedders\":{\"remote\":{\"inputs\":[\"text\"]}}}") };
            }

            try std.testing.expect(std.mem.endsWith(u8, request.uri, "/embed"));
            try std.testing.expect(std.mem.indexOf(u8, request.body, if (document) "RETRIEVAL_DOCUMENT" else "RETRIEVAL_QUERY") != null);
            const attempt = self.embeds.fetchAdd(1, .monotonic);
            try std.testing.expectEqualStrings(if (document) "document" else if (attempt < 2) "first" else "second", request_id);
            if (attempt == 0) return .{ .status = 503, .body = try alloc.dupe(u8, "{\"reason\":\"inference_capacity\",\"retryable\":true}") };
            return .{ .status = 200, .body = try alloc.dupe(u8, "{\"model\":\"remote\",\"data\":[{\"embedding\":[1,0,0]}]}") };
        }
    };

    var service = Service{};
    var listener = std_http_listener.StdHttpListener.init(a, .{}, .{ .ptr = &service, .vtable = &.{ .execute = Service.execute } });
    defer listener.deinit();
    try listener.start();
    const address = try listener.baseUri(a);
    defer a.free(address);
    const url = try std.fmt.allocPrint(a, "{s}/ai/v1", .{address});
    defer a.free(url);
    var threaded = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer threaded.deinit();
    var runtime = ProviderRuntime.init(a, threaded.io());
    defer runtime.deinit();

    const indexes = "{\"semantic\":{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"remote\"}}}";
    for ([_][]const u8{ "first", "second", "document" }) |request_id| {
        var managed = try ManagedEmbedder.initFromIndexesJsonWithOptions(a, indexes, .{
            .io = threaded.io(),
            .inference_api_url = url,
            .provider_runtime = &runtime,
            .remote_capability_cache = &runtime.remote_capability_cache,
            .request_id = request_id,
        });
        defer managed.deinit();
        const entry = managed.findQueryEntry("semantic").?;
        const vector = if (std.mem.eql(u8, request_id, "document"))
            try embedWithEntryForTask(a, entry, request_id, entry.dimensions, .retrieval_document)
        else
            try managed.embedQuery(a, "semantic", request_id);
        defer a.free(vector);
        try std.testing.expectEqualSlices(f32, &.{ 1, 0, 0 }, vector);
    }
    try std.testing.expectEqual(@as(u32, 2), service.discoveries.load(.monotonic));
    try std.testing.expectEqual(@as(u32, 4), service.embeds.load(.monotonic));
}

test "managed embedder query cache keys follow the pinned remote generation and routing scope" {
    const a = std.testing.allocator;
    var managed = try ManagedEmbedder.initFromIndexesJsonWithOptions(
        a,
        "{\"semantic\":{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"mutable-alias\"}}}",
        .{ .inference_api_url = "https://inference.example" },
    );
    defer managed.deinit();
    var prepared: ManagedEmbedder.PreparedQueryEmbedding = .{ .entry = managed.findQueryEntry("semantic").?.requestOverlay(a) };
    defer prepared.deinit(a);
    prepared.entry.remote_query_workload = true;
    try std.testing.expectError(error.QueryEmbeddingNotCacheable, prepared.cacheKey(.principal, "alice", "same text"));
    prepared.entry.planned_embedding_lease = .{
        .scope_digest = @splat(1),
        .capabilities = .{
            .task = .embed,
            .input_modalities = .{ .text = true },
            .input_granularity = .chunk,
            .output = .embedding,
            .model_revision = @splat(2),
            .model_revision_pinning = true,
        },
    };
    const original = try prepared.cacheKey(.principal, "alice", "same text");
    prepared.entry.request_id = "different request";
    try std.testing.expectEqual(original, try prepared.cacheKey(.principal, "alice", "same text"));
    prepared.entry.planned_embedding_lease.?.capabilities.?.model_revision = @splat(3);
    const updated = try prepared.cacheKey(.principal, "alice", "same text");
    try std.testing.expect(!std.mem.eql(u8, &original, &updated));
    prepared.entry.planned_embedding_lease.?.scope_digest = @splat(4);
    const rerouted = try prepared.cacheKey(.principal, "alice", "same text");
    try std.testing.expect(!std.mem.eql(u8, &updated, &rerouted));
    prepared.entry.planned_embedding_lease.?.capabilities.?.model_revision = null;
    prepared.entry.planned_embedding_lease.?.capabilities.?.model_revision_pinning = false;
    const alias = try prepared.cacheKey(.principal, "alice", "same text");
    try std.testing.expect(!std.mem.eql(u8, &rerouted, &alias));
    try std.testing.expectEqual(alias, try prepared.cacheKey(.principal, "alice", "same text"));
    prepared.entry.planned_embedding_lease.?.capabilities.?.observed_model_revision = @splat(1);
    const observed = try prepared.cacheKey(.principal, "alice", "same text");
    try std.testing.expect(prepared.cacheHasFixedExpiration() and !std.meta.eql(alias, observed));
    prepared.entry.planned_embedding_lease.?.capabilities.?.observed_model_revision = @splat(2);
    try std.testing.expect(!std.meta.eql(observed, try prepared.cacheKey(.principal, "alice", "same text")));
    try std.testing.expect(prepared.entry.planned_embedding_lease.?.capabilities.?.model_revision == null);
    prepared.entry.planned_embedding_lease = .{ .capabilities = null, .scope_digest = @splat(4) };
    const legacy = try prepared.cacheKey(.principal, "alice", "same text");
    try std.testing.expect(prepared.cacheHasFixedExpiration() and !std.meta.eql(alias, legacy));
    try std.testing.expectEqual(legacy, try prepared.cacheKey(.principal, "alice", "same text"));
    try std.testing.expect(!std.meta.eql(legacy, try prepared.cacheKey(.principal, "bob", "same text")));
    prepared.entry.planned_embedding_lease.?.scope_digest = null;
    try std.testing.expectError(error.QueryEmbeddingNotCacheable, prepared.cacheKey(.principal, "alice", "same text"));
}

test "managed embedder cold activation precedes default probe and query inference budgets" {
    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    TestClock.offset_ns.store(0, .monotonic);
    defer TestClock.offset_ns.store(0, .monotonic);
    const Service = struct {
        loaded: bool = false,
        delay: u64 = 31 * std.time.ns_per_s,
        activations: std.atomic.Value(u32) = .init(0),
        embeddings: std.atomic.Value(u32) = .init(0),
        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const body: []const u8 = if (std.mem.indexOf(u8, request.uri, "/models/instances") != null) loading: {
                try std.testing.expectEqual(http_common.Method.POST, request.method);
                const load = try std.json.parseFromSlice(struct { model: []const u8, task: []const u8 }, alloc, request.body, .{});
                defer load.deinit();
                try std.testing.expectEqualStrings("cold", load.value.model);
                try std.testing.expectEqualStrings("embedder", load.value.task);
                // Cross the real inference-only default in logical time.
                // Keep real HTTP framing and the unchanged production budget.
                _ = TestClock.offset_ns.fetchAdd(self.delay, .monotonic);
                self.loaded = true;
                _ = self.activations.fetchAdd(1, .monotonic);
                break :loading "{\"state\":\"loaded\"}";
            } else if (std.mem.indexOf(u8, request.uri, "/models") != null)
                (if (self.loaded) "{\"embedders\":{\"cold\":{\"inputs\":[\"text\"]}}}" else "{\"embedders\":{}}")
            else embedding: {
                try std.testing.expect(std.mem.endsWith(u8, request.uri, "/embed"));
                _ = self.embeddings.fetchAdd(1, .monotonic);
                break :embedding "{\"model\":\"cold\",\"data\":[{\"embedding\":[1,0,0]}]}";
            };
            var response = http_common.HttpResponse{ .status = 200, .body = try alloc.dupe(u8, body) };
            errdefer response.deinit(alloc);
            const name = try alloc.dupe(u8, remote_capabilities.model_activation_header);
            errdefer alloc.free(name);
            const value = try alloc.dupe(u8, "supported");
            errdefer alloc.free(value);
            response.headers = try alloc.alloc(http_common.Header, 1);
            response.headers[0] = .{ .name = name, .value = value };
            return response;
        }
    };
    for ([_]struct { query: bool, bounded: bool }{
        .{ .query = false, .bounded = false }, .{ .query = true, .bounded = false },
        .{ .query = false, .bounded = true },  .{ .query = true, .bounded = true },
    }) |case| {
        var service = Service{ .delay = if (case.bounded) 100 * std.time.ns_per_ms else 31 * std.time.ns_per_s };
        var listener = std_http_listener.StdHttpListener.init(a, .{}, .{ .ptr = &service, .vtable = &.{ .execute = Service.execute } });
        defer listener.deinit();
        try listener.start();
        const root = try listener.baseUri(a);
        defer a.free(root);
        const index = try std.fmt.allocPrint(a, "{{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{{\"provider\":\"antfly\",\"model\":\"cold\",\"api_url\":\"{s}/ai/v1\"}}}}", .{root});
        defer a.free(index);
        const options = InitOptions{
            .io = io,
            .bounded_http_request = true,
            .deadline_ns = if (case.bounded) monotonicNowNs() + 20 * std.time.ns_per_ms else null,
        };
        if (case.query) {
            const indexes = try std.fmt.allocPrint(a, "{{\"semantic\":{s}}}", .{index});
            defer a.free(indexes);
            var managed = try ManagedEmbedder.initFromIndexesJsonWithOptions(a, indexes, options);
            defer managed.deinit();
            const result = managed.embedQuery(a, "semantic", "test");
            if (case.bounded) {
                try std.testing.expectError(error.Timeout, result);
            } else {
                const vector = try result;
                defer a.free(vector);
                try std.testing.expectEqualSlices(f32, &.{ 1, 0, 0 }, vector);
            }
        } else {
            const parsed = try std.json.parseFromSlice(std.json.Value, a, index, .{});
            defer parsed.deinit();
            const result = normalizeEmbeddingsIndexDimensionJsonWithOptions(a, "semantic", parsed.value, options);
            if (case.bounded) {
                // The caller's own 20ms deadline is what ran out here, not the
                // probe's much larger retry budget, so this must match the
                // query path above: error.Timeout, never the retryable
                // EmbeddingProbeUnavailable.
                try std.testing.expectError(error.Timeout, result);
            } else {
                const normalized = try result;
                defer if (normalized) |value| a.free(value);
            }
        }
        if (!case.bounded) try std.testing.expectEqual(@as(u32, 1), service.activations.load(.monotonic));
        try std.testing.expectEqual(@as(u32, if (case.bounded) 0 else 1), service.embeddings.load(.monotonic));
    }
}

test "managed embedder forwards dense quantization settings" {
    const alloc = std.testing.allocator;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"type":"embeddings","dimension":8,"external":true,"quantization_bits":4,"quantization_refine":"all"}
    , .{});
    defer parsed.deinit();
    const config_json = try translateEmbeddingsIndexConfigJson(alloc, "dense_q", parsed.value);
    defer alloc.free(config_json);
    try ant_json.testing.expectSubsetJsonText(alloc,
        \\{"quantization_bits":4,"quantization_refine":"all"}
    , config_json);

    // One-bit codes still work at one dimension.
    var one_dim = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"type":"embeddings","dimension":1,"external":true,"quantization_bits":1}
    , .{});
    defer one_dim.deinit();
    const one_dim_json = try translateEmbeddingsIndexConfigJson(alloc, "dense_q", one_dim.value);
    alloc.free(one_dim_json);

    for ([_][]const u8{
        \\{"type":"embeddings","dimension":8,"external":true,"quantization_bits":9}
        ,
        \\{"type":"embeddings","dimension":8,"external":true,"quantization_refine":"some"}
        ,
        // Extended codes need at least two dimensions.
        \\{"type":"embeddings","dimension":1,"external":true,"quantization_bits":4}
    }) |raw| {
        var bad = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{});
        defer bad.deinit();
        // Rejected either here or by the generated config parser.
        if (translateEmbeddingsIndexConfigJson(alloc, "dense_q", bad.value)) |unexpected| {
            alloc.free(unexpected);
            return error.TestUnexpectedResult;
        } else |_| {}
    }
}

test "managed embedder retains normalized admission refusal classification" {
    const normalized = normalizeLocalEmbeddingError(error.ResourceTemporarilyUnavailable);
    try std.testing.expect(repair_failure.isAdmissionRefusal(normalized));
}

test "managed embedder text batch limits follow provider model and format contracts" {
    const Case = struct {
        provider: ProviderKind,
        model: []const u8 = "model",
        google_format: vertex_provider.RequestFormat = .predict,
        google_batch: ?u32 = null,
        bedrock_format: bedrock_provider.RequestFormat = .titan_text,
        maximum: usize,
    };
    for ([_]Case{
        .{ .provider = .ollama, .maximum = 2048 },
        .{ .provider = .openai, .maximum = 2048 },
        .{ .provider = .openrouter, .maximum = 2048 },
        .{ .provider = .cloudflare, .maximum = 100 },
        .{ .provider = .cohere, .maximum = 96 },
        .{ .provider = .bedrock, .maximum = 1 },
        .{ .provider = .bedrock, .bedrock_format = .cohere_v3, .maximum = 96 },
        .{ .provider = .gemini, .google_format = .batch_embed_contents, .maximum = 100 },
        .{ .provider = .gemini, .google_format = .embed_content, .maximum = 1 },
        .{ .provider = .vertex, .model = "text-embedding-005", .maximum = 250 },
        .{ .provider = .vertex, .model = "text-embedding-005", .google_batch = 2, .maximum = 2 },
        .{ .provider = .vertex, .model = "future-model", .maximum = 1 },
        .{ .provider = .antfly, .maximum = 1 },
    }) |case| {
        const entry = ManagedEmbeddingEntry{
            .alloc = std.testing.allocator,
            .index_name = @constCast("index"),
            .provider = case.provider,
            .model = @constCast(case.model),
            .base_url = "",
            .dimensions = 2,
            .google_request_format = case.google_format,
            .google_batch_size = case.google_batch,
            .bedrock_request_format = case.bedrock_format,
        };
        const caps = try ManagedEmbedder.denseCapabilitiesForEntry(&entry, std.testing.allocator);
        try caps.validate();
        try std.testing.expectEqual(case.maximum, caps.batch.max_items);
    }
}

test "managed embedder planned text dispatch respects paced provider request size" {
    const alloc = std.testing.allocator;
    const json =
        \\{"semantic":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"openai","model":"embed-v1","url":"https://example.invalid/v1","requests_per_minute":60,"burst":2}}}
    ;
    var managed = try ManagedEmbedder.initFromIndexesJson(alloc, json);
    defer managed.deinit();
    const dense = managed.denseInterface();
    const generation = try dense.captureTextGeneration(alloc, "semantic");
    try std.testing.expectEqual(@as(usize, 2), try dense.withTextGeneration(generation).partBatchLimit("semantic", 3, 10));
}

test "managed embedder Ollama text batches preserve full HTTP arrays and result order" {
    const a = std.testing.allocator;
    const App = struct {
        calls: std.atomic.Value(usize) = .init(0),
        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(http_common.Method.POST, req.method);
            try std.testing.expect(std.mem.endsWith(u8, req.uri, "/v1/embeddings"));
            var parsed = try std.json.parseFromSlice(std.json.Value, alloc, req.body, .{});
            defer parsed.deinit();
            try std.testing.expectEqual(@as(usize, 32), parsed.value.object.get("input").?.array.items.len);
            _ = self.calls.fetchAdd(1, .monotonic);
            var body: std.ArrayList(u8) = .empty;
            defer body.deinit(alloc);
            try body.appendSlice(alloc, "{\"data\":[");
            for (0..32) |n| {
                if (n != 0) try body.append(alloc, ',');
                const row = try std.fmt.allocPrint(alloc, "{{\"index\":{d},\"embedding\":[{d},1]}}", .{ 31 - n, 31 - n });
                defer alloc.free(row);
                try body.appendSlice(alloc, row);
            }
            try body.appendSlice(alloc, "]}");
            return .{ .status = 200, .content_type = try alloc.dupe(u8, "application/json"), .body = try body.toOwnedSlice(alloc) };
        }
    };
    var app = App{};
    var listener = std_http_listener.StdHttpListener.init(a, .{}, .{ .ptr = &app, .vtable = &.{ .execute = App.execute } });
    defer listener.deinit();
    try listener.start();
    const uri = try listener.baseUri(a);
    defer a.free(uri);
    const config = try std.fmt.allocPrint(a,
        \\{{"semantic":{{"type":"embeddings","field":"body","dimension":2,"embedder":{{"provider":"ollama","model":"model","url":"{s}"}}}}}}
    , .{uri});
    defer a.free(config);
    var managed = try ManagedEmbedder.initFromIndexesJson(a, config);
    defer managed.deinit();
    const provider = managed.denseInterface();
    try std.testing.expect(provider.textPartsEquivalent("semantic"));
    var texts: [32][]const u8 = undefined;
    @memset(&texts, "sample");
    const vectors = try provider.embedDenseBatch(a, "semantic", &texts, 2);
    defer db_embedder.freeDenseEmbeddingBatch(a, vectors);
    try std.testing.expectEqual(@as(usize, 1), app.calls.load(.monotonic));
    for (vectors, 0..) |v, i| try std.testing.expectEqual(@as(f32, @floatFromInt(i)), v[0]);
    const controlled = try provider.embedDenseBatchWithContext(a, "semantic", &texts, 2, .{ .io = std.testing.io, .deadline_ns = null });
    defer db_embedder.freeDenseEmbeddingBatch(a, controlled);
    try std.testing.expectEqual(@as(usize, 2), app.calls.load(.monotonic));
    for (controlled, 0..) |v, i| try std.testing.expectEqual(@as(f32, @floatFromInt(i)), v[0]);
}

test "managed embedder grouped queries preserve ordered parts task and single output" {
    const P = struct {
        calls: usize = 0,
        revision: u8 = 1,
        task: EmbeddingTaskType = .retrieval_query,
        fn capabilities(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: inference_work.Task) !inference_work.InferenceCapabilities {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{ .task = .embed, .input_modalities = .{ .text = true, .image = true }, .accepted_mime_types = .{ .text_plain = true, .image_png = true }, .input_granularity = .page, .output = .embedding, .batch = .{ .mode = .serial_compatibility, .max_items = 1 }, .model_revision = @as([32]u8, @splat(self.revision)) };
        }
        fn controlledCapabilities(ptr: *anyopaque, alloc: std.mem.Allocator, model: []const u8, task: inference_work.Task, context: RequestContext) !inference_work.InferenceCapabilities {
            try context.check();
            return capabilities(ptr, alloc, model, task);
        }
        fn texts(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.UnexpectedTextCall;
        }
        fn sparse(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) ![]db_embedder.SparseEmbedding {
            return error.UnexpectedSparseCall;
        }
        fn items(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const template_mod.ContentPart) ![][]f32 {
            return error.UnexpectedIndependentItems;
        }
        fn itemWithContext(ptr: *anyopaque, a: std.mem.Allocator, _: []const u8, parts: []const template_mod.ContentPart, context: EmbeddingRequestContext) ![][]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try context.check();
            try std.testing.expectEqual(@as([32]u8, @splat(1)), context.model_revision.?);
            try std.testing.expectEqual(EmbeddingTaskType.retrieval_document, context.task_type);
            try std.testing.expectEqual(@as(usize, 1), parts.len);
            self.calls += 1;
            const rows = try a.alloc([]f32, 1);
            errdefer a.free(rows);
            rows[0] = try a.dupe(f32, &.{ 1, 0 });
            return rows;
        }
        fn group(ptr: *anyopaque, a: std.mem.Allocator, _: []const u8, parts: []const template_mod.ContentPart, context: EmbeddingRequestContext) ![][]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try context.check();
            try std.testing.expectEqual(self.task, context.task_type);
            if (self.task == .retrieval_document) try std.testing.expectEqual(@as([32]u8, @splat(1)), context.model_revision.?);
            try std.testing.expectEqual(@as(usize, 2), parts.len);
            try std.testing.expectEqualStrings("astronaut", parts[0].text);
            switch (parts[1]) {
                .media_url => |url| try std.testing.expectEqualStrings("data:image/png;base64,AA==", url),
                .binary => |binary| {
                    try std.testing.expectEqualStrings("image/png", binary.mime_type);
                    try std.testing.expectEqualSlices(u8, &.{0}, binary.data);
                },
                else => return error.UnexpectedContentPart,
            }
            self.calls += 1;
            const rows = try a.alloc([]f32, 1);
            errdefer a.free(rows);
            rows[0] = try a.dupe(f32, &.{ 1, 0 });
            return rows;
        }
    };
    const a = std.testing.allocator;
    var p = P{};
    var entries = [_]ManagedEmbeddingEntry{.{ .alloc = a, .index_name = @constCast("visual"), .provider = .antfly, .model = @constCast("model"), .base_url = @constCast("antfly:embedded"), .dimensions = 2, .io = std.testing.io, .declared_inputs = .{ .text = true, .image = true }, .antfly_provider = .{ .ptr = &p, .owns_invocation_admission = true, .embed_dense_texts = P.texts, .embed_sparse_texts = P.sparse, .embed_dense_parts = P.items, .embed_dense_parts_with_context = P.itemWithContext, .embed_dense_group_with_context = P.group, .model_capabilities = P.capabilities, .model_capabilities_with_context = P.controlledCapabilities } }};
    var managed = ManagedEmbedder{ .alloc = a, .entries = &entries };
    const vector = try managed.embedQueryWithTemplate(a, "visual", "data:image/png;base64,AA==", "astronaut {{media url=this}}");
    defer a.free(vector);
    try std.testing.expectEqual(@as(usize, 1), p.calls);
    try std.testing.expectEqualSlices(f32, &.{ 1, 0 }, vector);
    const dense = managed.denseInterface();
    const context = RequestContext{ .io = std.testing.io, .deadline_ns = null };
    const generation = try dense.captureTextGenerationWithContext(a, "visual", context);
    const item_lease = try dense.resolvePartLease(a, "visual");
    p.revision = 2;
    p.task = .retrieval_document;
    const parts = [_]template_mod.ContentPart{ .{ .text = "astronaut" }, .{ .media_url = "data:image/png;base64,AA==" } };
    const document_vector = try dense.withTextGeneration(generation).embedDensePartsWithContext(a, "visual", &parts, 2, context);
    defer a.free(document_vector);
    try std.testing.expectError(error.EnrichmentSourceChanged, dense.requireTextGenerationWithContext(a, "visual", generation, context));
    try std.testing.expectEqual(@as(usize, 2), p.calls);
    const item_vectors = try dense.withPartLease(item_lease).embedDensePartItems(a, "visual", parts[0..1], 2);
    defer {
        for (item_vectors) |item| a.free(item);
        a.free(item_vectors);
    }
    try std.testing.expectEqual(@as(usize, 3), p.calls);
}

test "managed embedder sparse validation shares bounded admission retry and caller authority" {
    const Local = struct {
        failure: ?anyerror = error.ResourceTemporarilyUnavailable,
        failures_left: usize = 1,
        calls: usize = 0,
        fn dense(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![][]f32 {
            return error.TestUnexpectedResult;
        }
        fn sparse(ptr: *anyopaque, alloc: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![]db_embedder.SparseEmbedding {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            if (self.failure) |failure| if (self.failures_left > 0) {
                self.failures_left -= 1;
                return failure;
            };
            const batch = try alloc.alloc(db_embedder.SparseEmbedding, 1);
            errdefer alloc.free(batch);
            const indices = try alloc.dupe(u32, &.{1});
            errdefer alloc.free(indices);
            batch[0] = .{ .indices = indices, .values = try alloc.dupe(f32, &.{0.5}) };
            return batch;
        }
    };
    const alloc = std.testing.allocator;
    var local = Local{};
    var managed = try ManagedEmbedder.initFromIndexesJsonWithAntflyProvider(alloc,
        \\{"sparse_idx":{"type":"embeddings","field":"body","sparse":true,"embedder":{"provider":"antfly","model":"local-model"}}}
    , .{ .ptr = &local, .owns_invocation_admission = true, .embed_dense_texts = Local.dense, .embed_sparse_texts = Local.sparse });
    defer managed.deinit();
    const entry = managed.findEntry("sparse_idx").?;
    try validateSparseEmbeddingForEntry(alloc, entry, 2 * std.time.ns_per_s);
    try std.testing.expectEqual(@as(usize, 2), local.calls);
    local = .{};
    try std.testing.expectError(error.EmbeddingProbeUnavailable, validateSparseEmbeddingForEntry(alloc, entry, 0));
    try std.testing.expectEqual(@as(usize, 1), local.calls);
    for ([_]anyerror{ error.ResourceLimitExceeded, error.MemoryBudgetExceeded }) |failure| {
        local = .{ .failure = failure };
        try std.testing.expectError(failure, validateSparseEmbeddingForEntry(alloc, entry, 2 * std.time.ns_per_s));
        try std.testing.expectEqual(@as(usize, 1), local.calls);
    }
    local = .{};
    var overlay = entry.requestOverlay(alloc);
    defer overlay.auth_header_cache.deinit(alloc);
    overlay.deadline_ns = monotonicNowNs() -| 1;
    try std.testing.expectError(error.Timeout, validateSparseEmbeddingForEntry(alloc, &overlay, 2 * std.time.ns_per_s));
    try std.testing.expectEqual(@as(usize, 0), local.calls);
    var cancelled = std.atomic.Value(bool).init(true);
    overlay.deadline_ns = null;
    overlay.cancellation = CancellationToken.fromAtomic(&cancelled);
    try std.testing.expectError(error.Cancelled, validateSparseEmbeddingForEntry(alloc, &overlay, 2 * std.time.ns_per_s));
    try std.testing.expectEqual(@as(usize, 0), local.calls);
}

test "managed embedder remote grouped query uses one HTTP input and one vector" {
    const App = struct {
        calls: std.atomic.Value(usize) = .init(0),
        fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (request.method == .GET) return .{ .status = 200, .content_type = try a.dupe(u8, "application/json"), .body = try a.dupe(u8, "{\"embedders\":{\"model\":{}}}") };
            try std.testing.expectEqual(http_common.Method.POST, request.method);
            var parsed = try std.json.parseFromSlice(std.json.Value, a, request.body, .{});
            defer parsed.deinit();
            const root = parsed.value.object;
            try std.testing.expectEqualStrings("RETRIEVAL_QUERY", root.get("task_type").?.string);
            const inputs = root.get("input").?.array.items;
            try std.testing.expectEqual(@as(usize, 1), inputs.len);
            const parts = inputs[0].object.get("content").?.array.items;
            try std.testing.expectEqual(@as(usize, 2), parts.len);
            try std.testing.expectEqualStrings("astronaut", std.mem.trim(u8, parts[0].object.get("text").?.string, " \r\n\t"));
            if (parts[1].object.get("image_url")) |url| {
                try std.testing.expectEqualStrings("data:image/png;base64,AA==", url.object.get("url").?.string);
            } else {
                try std.testing.expectEqualStrings("image/png", parts[1].object.get("mime_type").?.string);
                try std.testing.expectEqualStrings("AA==", parts[1].object.get("data").?.string);
            }
            _ = self.calls.fetchAdd(1, .monotonic);
            return .{ .status = 200, .content_type = try a.dupe(u8, "application/json"), .body = try a.dupe(u8, "{\"data\":[{\"embedding\":[1,0]}]}") };
        }
    };
    const a = std.testing.allocator;
    var app = App{};
    var listener = std_http_listener.StdHttpListener.init(a, .{}, .{ .ptr = &app, .vtable = &.{ .execute = App.execute } });
    defer listener.deinit();
    try listener.start();
    const base = try listener.baseUri(a);
    defer a.free(base);
    const indexes = try std.fmt.allocPrint(a, "{{\"visual\":{{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":2,\"embedder\":{{\"provider\":\"antfly\",\"model\":\"model\",\"api_url\":\"{s}\",\"inputs\":[\"text\",\"image\"]}}}}}}", .{base});
    defer a.free(indexes);
    var managed = try ManagedEmbedder.initFromIndexesJson(a, indexes);
    defer managed.deinit();
    const vector = try managed.embedQueryWithTemplate(a, "visual", "data:image/png;base64,AA==", "astronaut {{media url=this}}");
    defer a.free(vector);
    try std.testing.expectEqualSlices(f32, &.{ 1, 0 }, vector);
    try std.testing.expectEqual(@as(usize, 1), app.calls.load(.monotonic));
}

test "managed embedder legacy parts reject revision bound groups and independent items" {
    const Local = struct {
        revision: u8 = 1,
        calls: usize = 0,
        fn capabilities(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: inference_work.Task) !inference_work.InferenceCapabilities {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{ .task = .embed, .input_modalities = .{ .text = true, .image = true }, .accepted_mime_types = .{ .text_plain = true, .image_png = true }, .input_granularity = .page, .output = .embedding, .batch = .{ .mode = .serial_compatibility, .max_items = 1 }, .model_revision = @as([32]u8, @splat(self.revision)) };
        }
        fn controlledCapabilities(ptr: *anyopaque, alloc: std.mem.Allocator, model: []const u8, task: inference_work.Task, context: RequestContext) !inference_work.InferenceCapabilities {
            try context.check();
            return capabilities(ptr, alloc, model, task);
        }
        fn texts(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) ![][]f32 {
            return error.TestUnexpectedResult;
        }
        fn sparse(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) ![]db_embedder.SparseEmbedding {
            return error.TestUnexpectedResult;
        }
        fn parts(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const template_mod.ContentPart) ![][]f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            return error.TestUnexpectedResult;
        }
    };
    const a = std.testing.allocator;
    var local = Local{};
    var entries = [_]ManagedEmbeddingEntry{.{ .alloc = a, .index_name = @constCast("visual"), .provider = .antfly, .model = @constCast("model"), .base_url = @constCast("antfly:embedded"), .dimensions = 2, .io = std.testing.io, .declared_inputs = .{ .text = true, .image = true }, .antfly_provider = .{ .ptr = &local, .owns_invocation_admission = true, .embed_dense_texts = Local.texts, .embed_sparse_texts = Local.sparse, .embed_dense_parts = Local.parts, .model_capabilities = Local.capabilities, .model_capabilities_with_context = Local.controlledCapabilities } }};
    var managed = ManagedEmbedder{ .alloc = a, .entries = &entries };
    const dense = managed.denseInterface();
    const context = RequestContext{ .io = std.testing.io, .deadline_ns = null };
    const generation = try dense.captureTextGenerationWithContext(a, "visual", context);
    const lease = try dense.resolvePartLease(a, "visual");
    for ([_]u8{ 1, 2, 1 }) |revision| {
        local.revision = revision;
        try std.testing.expectError(error.InvalidEmbeddingIdentity, dense.withTextGeneration(generation).embedDensePartsWithContext(a, "visual", &.{.{ .text = "input" }}, 2, context));
        try std.testing.expectError(error.InvalidEmbeddingIdentity, dense.withPartLease(lease).embedDensePartItems(a, "visual", &.{.{ .text = "input" }}, 2));
    }
    try std.testing.expectEqual(@as(usize, 0), local.calls);
}

test "managed embedder HTTP revision pins fence text grouped framed and numeric results" {
    const a = std.testing.allocator;
    const App = struct {
        mode: std.atomic.Value(u8) = .init(0), // missing, stale, matching
        numeric: std.atomic.Value(bool) = .init(false),
        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const mode = self.mode.load(.acquire);
            if (req.method == .GET) {
                try std.testing.expect(mode == 3 or mode == 4);
                var catalog = try std.json.parseFromSlice(std.json.Value, alloc, "{\"embedders\":{\"mutable-model\":{\"inputs\":[\"text\",\"image\"],\"model_revision\":\"1111111111111111111111111111111111111111111111111111111111111111\"}}}", .{});
                defer catalog.deinit();
                if (mode == 4) {
                    const info = catalog.value.object.getPtr("embedders").?.object.getPtr("mutable-model").?;
                    try info.object.put(catalog.arena.allocator(), "model_revision_pinning", .{ .bool = true });
                }
                return .{ .status = 200, .content_type = try alloc.dupe(u8, "application/json"), .body = try std.json.Stringify.valueAlloc(alloc, catalog.value, .{}) };
            }
            try std.testing.expectEqual(http_common.Method.POST, req.method);
            var envelope: ?httpx.attachment_envelope.Envelope = null;
            defer if (envelope) |*value| value.deinit();
            const metadata = if (req.header("Content-Type")) |ct| blk: {
                if (std.ascii.eqlIgnoreCase(ct, httpx.attachment_envelope.content_type)) {
                    envelope = try httpx.attachment_envelope.parseAlloc(alloc, req.body, .{});
                    try std.testing.expectEqual(@as(usize, 1), envelope.?.attachments.len);
                    break :blk envelope.?.metadata;
                }
                break :blk req.body;
            } else req.body;
            var parsed = try std.json.parseFromSlice(std.json.Value, alloc, metadata, .{});
            defer parsed.deinit();
            const expected = std.fmt.bytesToHex(@as([32]u8, @splat(0x11)), .lower);
            if (mode == 3) {
                try std.testing.expect(!parsed.value.object.contains("model_revision"));
            } else try std.testing.expectEqualStrings(&expected, parsed.value.object.get("model_revision").?.string);
            var response = http_common.HttpResponse{ .status = 200 };
            errdefer response.deinit(alloc);
            if (mode == 1 or mode == 2 or mode == 4) {
                const name = try alloc.dupe(u8, httpx.embedding_revision.response_header);
                errdefer alloc.free(name);
                const actual = std.fmt.bytesToHex(@as([32]u8, @splat(if (mode == 1) @as(u8, 0x22) else 0x11)), .lower);
                const value = try alloc.dupe(u8, &actual);
                errdefer alloc.free(value);
                response.headers = try alloc.alloc(http_common.Header, 1);
                response.headers[0] = .{ .name = name, .value = value };
            }
            if (self.numeric.load(.acquire)) {
                response.content_type = try alloc.dupe(u8, httpx.numeric_response.content_type);
                response.body = try httpx.numeric_response.allocFrame(alloc, .dense, 1, 2);
                try httpx.numeric_response.setValue(response.body, 0, 0.25);
                try httpx.numeric_response.setValue(response.body, 1, 0.75);
            } else {
                response.content_type = try alloc.dupe(u8, "application/json");
                response.body = try alloc.dupe(u8, "{\"data\":[{\"index\":0,\"embedding\":[0.25,0.75]}]}");
            }
            return response;
        }
    };
    var app = App{};
    var listener = std_http_listener.StdHttpListener.init(a, .{}, .{ .ptr = &app, .vtable = &.{ .execute = App.execute } });
    defer listener.deinit();
    try listener.start();
    const url = try listener.baseUri(a);
    defer a.free(url);
    var entries = [_]ManagedEmbeddingEntry{.{ .alloc = a, .index_name = @constCast("visual"), .provider = .antfly, .model = @constCast("mutable-model"), .base_url = url, .dimensions = 2, .declared_inputs = .{ .text = true, .image = true }, .io = std.testing.io }};
    var cache = remote_capabilities.Cache.init(a, std.testing.io);
    defer cache.deinit();
    entries[0].shared_remote_capability_cache = &cache;
    var managed = ManagedEmbedder{ .alloc = a, .entries = &entries };
    const parts = [_]template_mod.ContentPart{
        .{ .text = "caption" },
        .{ .binary = .{ .mime_type = "image/png", .data = &.{ 0x89, 'P', 'N', 'G', 13, 10, 26, 10, 0, 0, 0, 0, 'I', 'H', 'D', 'R', 0, 0, 0, 2, 0, 0, 0, 3 } } },
    };
    for (0..3) |transport| for ([_]bool{ false, true }) |numeric| {
        app.numeric.store(numeric, .release);
        const lease = inference_work.CapabilityLease{ .capabilities = .{ .task = .embed, .input_modalities = .{ .text = true, .image = true }, .accepted_mime_types = .{ .text_plain = true, .image_png = true }, .input_granularity = .chunk, .output = .embedding, .model_revision = @splat(0x11), .model_revision_pinning = true, .framed_attachments = transport == 2, .numeric_responses_v1 = numeric, .batch = .{ .max_media_parts_per_item = 1 } } };
        const planned = managed.denseInterface().withPartLease(lease);
        for (0..3) |mode| {
            app.mode.store(@intCast(mode), .release);
            const result = if (transport == 0) blk: {
                const rows = planned.embedDenseBatch(a, "visual", &.{"caption"}, 2) catch |err| break :blk @as(anyerror![]f32, err);
                defer a.free(rows);
                break :blk @as(anyerror![]f32, @constCast(rows[0]));
            } else planned.embedDenseParts(a, "visual", &parts, 2);
            if (result) |vector| {
                defer a.free(vector);
                try std.testing.expectEqual(@as(usize, 2), mode);
                try std.testing.expectEqualSlices(f32, &.{ 0.25, 0.75 }, vector);
            } else |err| {
                if (mode == 2) return err;
                try std.testing.expectEqual(error.InferenceCapabilitiesStale, err);
            }
        }
    };
    app.mode.store(3, .release);
    app.numeric.store(false, .release);
    const legacy = try managed.denseInterface().captureTextGeneration(a, "visual");
    try std.testing.expect(legacy.revision == null);
    const legacy_rows = try managed.denseInterface().withTextGeneration(legacy).embedDenseBatch(a, "visual", &.{"legacy"}, 2);
    defer db_embedder.freeDenseEmbeddingBatch(a, legacy_rows);
    try std.testing.expectEqualSlices(f32, &.{ 0.25, 0.75 }, legacy_rows[0]);
    // Once an upgraded endpoint advertises execution pinning, discovery must
    // retain its revision and propagate it automatically through real calls.
    try cache.invalidate(entries[0].base_url, entries[0].model, .embed, &.{.{ "X-Antfly-Inference-Workload-Type", "write-heavy" }});
    app.mode.store(4, .release);
    const upgraded = try managed.denseInterface().captureTextGeneration(a, "visual");
    try std.testing.expectEqual(@as([32]u8, @splat(0x11)), upgraded.revision.?);
    const upgraded_rows = try managed.denseInterface().withTextGeneration(upgraded).embedDenseBatch(a, "visual", &.{"upgraded"}, 2);
    defer db_embedder.freeDenseEmbeddingBatch(a, upgraded_rows);
    try std.testing.expectEqualSlices(f32, &.{ 0.25, 0.75 }, upgraded_rows[0]);
}

test "offline lake build configuration validates algorithms metrics and corpus allowances" {
    const a = std.testing.allocator;
    const valid = [_][]const u8{
        \\{"type":"embeddings","external":true,"dimension":8}
        ,
        \\{"type":"embeddings","external":true,"dimension":8,"lake_bulk_build":"lloyd","distance_metric":"cosine","lake_bulk_build_max_input_bytes":4294967296}
        ,
        \\{"type":"embeddings","external":true,"dimension":8,"lake_bulk_build":"emeans"}
        ,
    };
    for (valid) |raw| {
        var parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
        defer parsed.deinit();
        const normalized = try translateEmbeddingsIndexConfigJsonWithOptions(a, "dense", parsed.value, .{});
        defer a.free(normalized);
        var result = try std.json.parseFromSlice(std.json.Value, a, normalized, .{});
        defer result.deinit();
        try std.testing.expectEqual(@as(i64, 8), result.value.object.get("dims").?.integer);
    }
    const invalid = [_][]const u8{
        \\{"type":"embeddings","external":true,"dimension":8,"lake_bulk_build":"emeans","distance_metric":"cosine"}
        ,
        \\{"type":"embeddings","external":true,"dimension":8,"lake_bulk_build":"lloyd","sparse":true}
        ,
        \\{"type":"embeddings","external":true,"dimension":8,"lake_bulk_build_max_input_bytes":4294967296}
        ,
        \\{"type":"embeddings","external":true,"dimension":8,"lake_bulk_build":"lloyd","lake_bulk_build_max_input_bytes":0}
        ,
        \\{"type":"embeddings","external":true,"dimension":8,"lake_bulk_build":"lloyd","lake_bulk_build_max_input_bytes":"large"}
        ,
    };
    for (invalid) |raw| {
        var parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
        defer parsed.deinit();
        if (translateEmbeddingsIndexConfigJsonWithOptions(a, "dense", parsed.value, .{})) |normalized| {
            a.free(normalized);
            return error.TestExpectedError;
        } else |_| {}
    }
}

test "managed embedder commit requirements sparse discovery carries caller context" {
    try testSparseCacheRevision();
}

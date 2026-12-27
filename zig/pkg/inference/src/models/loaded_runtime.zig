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

//! Loaded model generation: component sessions, resident caches, identity and
//! task construction. Serving supplies retirement and admission services through
//! Host, retaining registry/handle/health ownership outside this module.
const PublishedArtifacts = @import("../registry/published_artifacts.zig").PublishedArtifacts;
const ComponentConstruction = @import("session_loader.zig").ComponentConstruction;
const session_loader = @import("session_loader.zig");
const tokenizer_loader = @import("tokenizer_loader.zig");

pub const Host = struct {
    /// Standalone owners have no registry or eviction service. Component loads
    /// retain their session manager's protection policy; resource admission
    /// remains explicitly unavailable rather than inventing a serving lease.
    pub fn unmanaged() Host {
        const Services = struct {
            const token: u8 = 0;
            fn retire(_: *anyopaque, _: *Runtime) void {}
            fn reserve(_: *anyopaque, _: runtime.tier.memory.BackendClass, _: runtime.tier.memory.Limits, _: runtime.tier.memory.AdmissionAmounts) !runtime.tier.memory.AdmissionLease {
                return error.ResourceTemporarilyUnavailable;
            }
            fn unhealthy(_: *anyopaque, _: []const u8, _: backends.BackendType) bool {
                return false;
            }
            fn limits(_: *anyopaque, _: session_loader.ModelSource, _: backends.BackendRuntime, fallback: runtime.tier.memory.Limits) !runtime.tier.memory.Limits {
                return fallback;
            }
            fn reserveLoad(_: *anyopaque, _: []const u8, _: backends.BackendRuntime, _: runtime.tier.memory.Limits, _: @import("load_plan.zig").ModelLoadAdmissionPlan, _: runtime.tier.memory.Residency, _: ?*runtime.tier.memory.AdmissionFailure) !session_loader.Reservation {
                return error.ResourceTemporarilyUnavailable;
            }
            fn protect(_: *anyopaque, _: backends.BackendRuntime) !?backends.Session.CloseProtection {
                return null;
            }
            fn attach(_: *anyopaque, _: *backends.Session, _: backends.BackendRuntime, _: runtime.tier.memory.AdmissionAmounts, _: ?*const manifest_mod.ModelManifest) !void {}
        };
        const context: *anyopaque = @constCast(&Services.token);
        return .{ .context = context, .session_loading = .{ .context = context, .admission_enabled = false, .unhealthy_fn = Services.unhealthy, .limits_fn = Services.limits, .reserve_fn = Services.reserveLoad, .protect_close_fn = Services.protect, .attach_admission_fn = Services.attach }, .retire = Services.retire, .reserve = Services.reserve };
    }
    context: *anyopaque,
    session_loading: session_loader.Host,
    retire: *const fn (*anyopaque, *LoadedModel) void,
    try_reserve: ?*const fn (*anyopaque, runtime.tier.memory.Limits, runtime.tier.memory.AdmissionAmounts) anyerror!runtime.tier.memory.AdmissionLease = null,
    reserve: *const fn (*anyopaque, @import("../runtime/tier/memory.zig").BackendClass, @import("../runtime/tier/memory.zig").Limits, @import("../runtime/tier/memory.zig").AdmissionAmounts) anyerror!@import("../runtime/tier/memory.zig").AdmissionLease,
};

const ClassificationConfig = @import("../pipelines/classification.zig").ClassificationConfig;
const ClassificationPipeline = @import("../pipelines/classification.zig").ClassificationPipeline;
const GlinerPipeline = @import("../pipelines/gliner.zig").GlinerPipeline;
const NerPipeline = @import("../pipelines/ner.zig").NerPipeline;
const RerankingPipeline = @import("../pipelines/reranking.zig").RerankingPipeline;
const ScoringMode = @import("../pipelines/reranking.zig").ScoringMode;
const backends = @import("../backends/backends.zig");
const builtin = @import("builtin");
const cleanup_model_mod = @import("../finetune/entity_cleanup_model.zig");
const embedding_mod = @import("../pipelines/embedding.zig");
const execution_control_mod = @import("../execution_control.zig");
const gemma4_projector = @import("../architectures/gemma4_projector.zig");
const generation = @import("../pipelines/generation.zig");
const graph_mod = @import("../graph/root.zig");
const hf_tokenizer = @import("inference_hf_tokenizer");
const kernel_jit_profile_output = @import("../kernel_jit_profile_output.zig");
const managed_receipt = @import("../registry/managed_receipt.zig");
const manifest_mod = @import("../models/manifest.zig");
const model_caps = @import("../models/capabilities.zig");
const native_kv_identity = @import("../runtime/kv/attention_match_identity.zig");
const platform = @import("antfly_platform");
const qwen3vl_reranker = @import("../architectures/qwen3vl_reranker.zig");
const runtime = @import("../runtime/root.zig");
const sentencepiece = @import("inference_tokenizer").sentencepiece;
const session_factory = @import("../architectures/session_factory.zig");
const std = @import("std");
const tokenizer_mod = @import("inference_tokenizer");
const vision_config = @import("../readers/vision_config.zig");
const whisper_prompt = @import("../pipelines/whisper_prompt.zig");

pub const InferenceExecutionControl = execution_control_mod.InferenceExecutionControl;

pub const EmbeddingPipeline = embedding_mod.EmbeddingPipeline;

pub const ChatTemplate = generation.ChatTemplate;

pub const ComponentPlanKey = [std.crypto.hash.sha2.Sha256.digest_length]u8;

pub fn updateComponentPlanKeySlice(
    hash: *std.crypto.hash.sha2.Sha256,
    value: []const u8,
) void {
    const len: u64 = @intCast(value.len);
    hash.update(std.mem.asBytes(&len));
    hash.update(value);
}

pub fn componentDependencySignature(
    io: std.Io,
    dependencies: []const []const u8,
) !ComponentPlanKey {
    return componentDependencySignatureWithControl(io, dependencies, .{});
}

fn componentDependencySignatureWithControl(io: std.Io, dependencies: []const []const u8, control: InferenceExecutionControl) !ComponentPlanKey {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    for (dependencies) |path| {
        try control.check();
        updateComponentPlanKeySlice(&hash, path);
        const stat = std.Io.Dir.cwd().statFile(io, path, .{}) catch {
            hash.update("missing");
            continue;
        };
        hash.update(std.mem.asBytes(&stat.inode));
        hash.update(std.mem.asBytes(&stat.size));
        const mtime_ns = stat.mtime.toNanoseconds();
        const ctime_ns = stat.ctime.toNanoseconds();
        // std.Io.Timestamp uses i96, whose ABI storage contains padding on
        // common targets. Widen before hashing so fingerprints never include
        // indeterminate padding bytes.
        const canonical_mtime_ns: i128 = mtime_ns;
        const canonical_ctime_ns: i128 = ctime_ns;
        hash.update(std.mem.asBytes(&canonical_mtime_ns));
        hash.update(std.mem.asBytes(&canonical_ctime_ns));
        const final_stat = std.Io.Dir.cwd().statFile(io, path, .{}) catch {
            hash.update("changed-during-read");
            continue;
        };
        if (final_stat.inode != stat.inode or
            final_stat.size != stat.size or
            final_stat.mtime.toNanoseconds() != mtime_ns or
            final_stat.ctime.toNanoseconds() != ctime_ns)
            hash.update("changed-during-read");
    }
    var digest: ComponentPlanKey = undefined;
    hash.final(&digest);
    return digest;
}

pub fn spinLock(m: *std.atomic.Mutex) void {
    platform.sync.lockYielding(m);
}

pub const EmbeddingAssetGate = struct {
    reader_gate: std.atomic.Mutex = .unlocked,
    reader_mutex: std.atomic.Mutex = .unlocked,
    resource_mutex: std.atomic.Mutex = .unlocked,
    reader_count: usize = 0,

    pub fn lockSharedWithControl(self: *EmbeddingAssetGate, control: InferenceExecutionControl) !void {
        try control.lock(&self.reader_gate);
        defer self.reader_gate.unlock();
        try control.lock(&self.reader_mutex);
        defer self.reader_mutex.unlock();
        if (self.reader_count == 0) try control.lock(&self.resource_mutex);
        self.reader_count += 1;
    }

    pub fn lockExclusiveWithControl(self: *EmbeddingAssetGate, control: InferenceExecutionControl) !void {
        try control.lock(&self.reader_gate);
        errdefer self.reader_gate.unlock();
        try control.lock(&self.resource_mutex);
    }

    pub fn lockShared(self: *EmbeddingAssetGate) void {
        spinLock(&self.reader_gate);
        defer self.reader_gate.unlock();
        spinLock(&self.reader_mutex);
        defer self.reader_mutex.unlock();

        self.reader_count += 1;
        if (self.reader_count == 1) spinLock(&self.resource_mutex);
    }

    pub fn tryLockShared(self: *EmbeddingAssetGate) bool {
        if (!self.reader_gate.tryLock()) return false;
        defer self.reader_gate.unlock();
        if (!self.reader_mutex.tryLock()) return false;
        defer self.reader_mutex.unlock();

        if (self.reader_count == 0 and !self.resource_mutex.tryLock()) return false;
        self.reader_count += 1;
        return true;
    }

    pub fn unlockShared(self: *EmbeddingAssetGate) void {
        spinLock(&self.reader_mutex);
        defer self.reader_mutex.unlock();

        std.debug.assert(self.reader_count > 0);
        self.reader_count -= 1;
        if (self.reader_count == 0) self.resource_mutex.unlock();
    }

    pub fn lockExclusive(self: *EmbeddingAssetGate) void {
        spinLock(&self.reader_gate);
        spinLock(&self.resource_mutex);
    }

    pub fn tryLockExclusive(self: *EmbeddingAssetGate) bool {
        if (!self.reader_gate.tryLock()) return false;
        if (!self.resource_mutex.tryLock()) {
            self.reader_gate.unlock();
            return false;
        }
        return true;
    }

    pub fn unlockExclusive(self: *EmbeddingAssetGate) void {
        self.resource_mutex.unlock();
        self.reader_gate.unlock();
    }

    /// Convert an exclusive owner into the first shared reader without opening
    /// a gap in which another writer could mutate optional-session slots.
    pub fn downgradeExclusiveToShared(self: *EmbeddingAssetGate) void {
        spinLock(&self.reader_mutex);
        std.debug.assert(self.reader_count == 0);
        self.reader_count = 1;
        self.reader_mutex.unlock();

        // Keep resource_mutex held on behalf of the new reader cohort. New
        // readers may now join, while queued writers remain excluded until the
        // final reader releases the resource.
        self.reader_gate.unlock();
    }
};

pub const EmbeddingAssetLease = struct {
    gate: *EmbeddingAssetGate,
    access: enum { shared, exclusive },
    held: bool = true,

    pub fn release(self: *EmbeddingAssetLease) void {
        if (!self.held) return;
        switch (self.access) {
            .shared => self.gate.unlockShared(),
            .exclusive => self.gate.unlockExclusive(),
        }
        self.held = false;
    }

    pub fn downgradeExclusiveToShared(self: *EmbeddingAssetLease) void {
        std.debug.assert(self.held);
        std.debug.assert(self.access == .exclusive);
        self.gate.downgradeExclusiveToShared();
        self.access = .shared;
    }
};

pub const DeclaredOptionalSessionKind = enum {
    vision,
    audio,
    text_projection,
    visual_projection,
    audio_projection,
};

pub const DeclaredOptionalSession = struct {
    kind: DeclaredOptionalSessionKind,
    path: ?[]const u8,
};

pub const declared_optional_session_count = @typeInfo(DeclaredOptionalSessionKind).@"enum".field_names.len;

pub fn declaredOptionalSessions(manifest: *const manifest_mod.ModelManifest) [declared_optional_session_count]DeclaredOptionalSession {
    return .{
        .{ .kind = .vision, .path = manifest.visual_model_path },
        .{ .kind = .audio, .path = manifest.audio_model_path },
        .{ .kind = .text_projection, .path = manifest.text_projection_path },
        .{ .kind = .visual_projection, .path = manifest.visual_projection_path },
        .{ .kind = .audio_projection, .path = manifest.audio_projection_path },
    };
}

pub fn declaredOptionalSessionsComplete(
    manifest: *const manifest_mod.ModelManifest,
    loaded: [declared_optional_session_count]bool,
) bool {
    for (declaredOptionalSessions(manifest), loaded) |declared, is_loaded| {
        if (declared.path != null and !is_loaded) return false;
    }
    return true;
}

pub fn bindOptionalSessionProfile(
    session_manager: *backends.SessionManager,
    kind: DeclaredOptionalSessionKind,
    profile_bundle: ?graph_mod.kernel_jit.QualifiedProfileBundle,
) !void {
    if (profile_bundle) |bundle| {
        const component_path = switch (kind) {
            .vision => bundle.vision,
            .audio => bundle.audio,
            .text_projection => bundle.text_projection,
            .visual_projection => bundle.visual_projection,
            .audio_projection => bundle.audio_projection,
        };
        if (component_path) |path| {
            session_manager.kernel_jit.qualified_profile_path = path;
        } else {
            if (session_manager.kernel_jit.mode.failClosed()) {
                return error.MissingKernelJitProfileBundleComponent;
            }
            std.log.warn(
                "kernel JIT profile bundle has no {s} member; using bundled kernels",
                .{@tagName(kind)},
            );
            session_manager.kernel_jit.qualified_profile_path = null;
            session_manager.kernel_jit.mode = .off;
        }
    } else if (session_manager.kernel_jit.qualified_profile_path != null) {
        if (session_manager.kernel_jit.mode.failClosed()) {
            return error.KernelJitQualifiedProfileOptionalSessionUnsupported;
        }
        // One exact profile is bound to one model fingerprint. Never apply
        // the primary model's profile to an optional submodel.
        session_manager.kernel_jit.qualified_profile_path = null;
        session_manager.kernel_jit.mode = .off;
    }
}

pub const ArtifactDigestCache = struct {
    const Entry = struct { signature: [32]u8, digest: [32]u8 };
    pub var mutex: std.atomic.Mutex = .unlocked;
    pub var entries: [256]?Entry = @splat(null);
    pub var next: usize = 0;
    pub var forbid_hashing_for_test: bool = false;

    pub fn digestWithControl(io: std.Io, artifact: managed_receipt.ValidatedArtifact, control: InferenceExecutionControl) ![32]u8 {
        try control.check();
        const signature = try componentDependencySignature(io, &.{artifact.canonical_path});
        spinLock(&mutex);
        for (entries) |item| if (item) |entry| {
            if (std.mem.eql(u8, &entry.signature, &signature)) {
                mutex.unlock();
                return entry.digest;
            }
        };
        mutex.unlock();
        const memo_path = try std.fmt.allocPrint(std.heap.page_allocator, "{s}.antfly-sha256-cache", .{artifact.canonical_path});
        defer std.heap.page_allocator.free(memo_path);
        const memo_bytes = std.Io.Dir.cwd().readFileAlloc(io, memo_path, std.heap.page_allocator, .limited(1024)) catch null;
        defer if (memo_bytes) |bytes| std.heap.page_allocator.free(bytes);
        if (memo_bytes) |bytes| {
            if (std.json.parseFromSlice(Entry, std.heap.page_allocator, bytes, .{})) |memo| {
                defer memo.deinit();
                if (std.mem.eql(u8, &signature, &memo.value.signature)) {
                    spinLock(&mutex);
                    defer mutex.unlock();
                    entries[next] = memo.value;
                    next = (next + 1) % entries.len;
                    return memo.value.digest;
                }
            } else |_| {}
        }
        if (builtin.is_test and forbid_hashing_for_test) return error.UnexpectedModelRehash;
        var file = try std.Io.Dir.cwd().openFile(io, artifact.canonical_path, .{});
        defer file.close(io);
        var hasher = @import("../util/sha256.zig").Sha256.init(.{});
        var buffer: [64 * 1024]u8 = undefined;
        while (true) {
            try control.check();
            const count = file.readStreaming(io, &.{&buffer}) catch |err| switch (err) {
                error.EndOfStream => 0,
                else => return err,
            };
            if (count == 0) break;
            hasher.update(buffer[0..count]);
        }
        var result: [32]u8 = undefined;
        hasher.final(&result);
        if (!std.mem.eql(u8, &signature, &try componentDependencySignature(io, &.{artifact.canonical_path}))) return error.ModelArtifactsChanging;
        const memo = std.json.Stringify.valueAlloc(std.heap.page_allocator, Entry{ .signature = signature, .digest = result }, .{}) catch null;
        defer if (memo) |bytes| std.heap.page_allocator.free(bytes);
        if (memo) |bytes| std.Io.Dir.cwd().writeFile(io, .{ .sub_path = memo_path, .data = bytes }) catch {};
        spinLock(&mutex);
        defer mutex.unlock();
        entries[next] = .{ .signature = signature, .digest = result };
        next = (next + 1) % entries.len;
        return result;
    }
};

pub const NativeKvFiles = struct {
    arena: std.heap.ArenaAllocator,
    entries: [8]native_kv_identity.FileArtifact,

    pub fn init(a: std.mem.Allocator, directory: []const u8, manifest: manifest_mod.ModelManifest) !NativeKvFiles {
        var arena = std.heap.ArenaAllocator.init(a);
        errdefer arena.deinit();
        const alloc = arena.allocator();
        if (!manifest.usesGgufWeights()) return error.UnsupportedKvIdentity;
        const weights = manifest.gguf_path orelse return error.UnsupportedKvIdentity;
        const entries = [8]native_kv_identity.FileArtifact{
            .{ .role = "added_tokens", .path = try std.fs.path.join(alloc, &.{ directory, "added_tokens.json" }), .optional = true, .max_bytes = 64 * 1024 * 1024 },
            .{ .role = "config", .path = manifest.config_path orelse try std.fs.path.join(alloc, &.{ directory, "config.json" }), .optional = true, .max_bytes = 64 * 1024 * 1024 },
            .{ .role = "special_tokens_map", .path = manifest.special_tokens_map_path orelse try std.fs.path.join(alloc, &.{ directory, "special_tokens_map.json" }), .optional = true, .max_bytes = 64 * 1024 * 1024 },
            .{ .role = "tokenizer_config", .path = manifest.tokenizer_config_path orelse try std.fs.path.join(alloc, &.{ directory, "tokenizer_config.json" }), .optional = true, .max_bytes = 64 * 1024 * 1024 },
            .{ .role = "tokenizer_json", .path = manifest.tokenizer_json_path orelse try std.fs.path.join(alloc, &.{ directory, "tokenizer.json" }), .optional = true, .max_bytes = 64 * 1024 * 1024 },
            .{ .role = "tokenizer_model", .path = try std.fs.path.join(alloc, &.{ directory, "tokenizer.model" }), .optional = true, .max_bytes = 64 * 1024 * 1024 },
            .{ .role = "vocab", .path = manifest.vocab_txt_path orelse try std.fs.path.join(alloc, &.{ directory, "vocab.txt" }), .optional = true, .max_bytes = 64 * 1024 * 1024 },
            .{ .role = "weights", .path = weights, .max_bytes = 16 * 1024 * 1024 * 1024 },
        };
        return .{ .arena = arena, .entries = entries };
    }
    pub fn deinit(self: *@This()) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

pub const RuntimeId = u128;

pub const RuntimeResidencyMode = enum {
    backend_managed,
    streamed,
    resident,
};

pub const ChunkPlanningSnapshot = struct {
    digest: [32]u8,
    signature: [32]u8,
    // Evidence for the embedded tokenizer, separate from the stable public
    // planning identity so unchanged models keep their existing chunk keys.
    embedded_tokenizer_digest: ?[32]u8 = null,
};

pub fn chunkPlanningPaths(manifest: manifest_mod.ModelManifest, out: *[9][]const u8) []const []const u8 {
    var count: usize = 0;
    inline for (.{ "config_path", "tokenizer_json_path", "vocab_txt_path", "tokenizer_config_path", "special_tokens_map_path", "preprocessor_config_path", "processor_config_path" }) |name| if (@field(manifest, name)) |path| {
        out[count] = path;
        count += 1;
    };
    if (manifest.tokenizer_json_path == null and manifest.vocab_txt_path == null) if (manifest.gguf_path) |path| {
        out[count] = path;
        count += 1;
    };
    // Explicit wrap policy lives in model_manifest.json rather than tokenizer
    // bytes. Its changes must fence warm chunk planning just like a tokenizer
    // replacement. Legacy recipes keep their existing dependency set.
    if (manifest.embedding_trailing_eos_id != null) if (manifest.model_manifest_path) |path| {
        out[count] = path;
        count += 1;
    };
    return out[0..count];
}

/// Content revalidation may observe identical assets in a new directory.
/// Cold adoption fences the original root separately; resident planning checks
/// this digest before refreshing its captured file stamps.
pub fn chunkPlanningSnapshotWithControl(a: std.mem.Allocator, io: std.Io, manifest: manifest_mod.ModelManifest, fallback: [32]u8, control: InferenceExecutionControl) !ChunkPlanningSnapshot {
    try control.check();
    var storage: [9][]const u8 = undefined;
    const paths = chunkPlanningPaths(manifest, &storage);
    const signature = try componentDependencySignature(io, paths);
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly-model-chunk-planning-v1");
    const recipe = try std.json.Stringify.valueAlloc(a, .{ .style = manifest.embedding_style, .tokenizer = manifest.tokenizer_type, .context = manifest.maxTextSequenceLength() }, .{});
    defer a.free(recipe);
    hash.update(recipe);
    if (manifest.embedding_trailing_eos_id) |token_id| {
        hash.update("explicit-embedding-trailing-eos-v1");
        var encoded: [4]u8 = undefined;
        std.mem.writeInt(i32, &encoded, token_id, .little);
        hash.update(&encoded);
    }
    if (manifest.tokenizer_json_path == null and manifest.vocab_txt_path == null) hash.update(&fallback);
    var embedded_tokenizer_digest: ?[32]u8 = null;
    for (paths) |path| {
        try control.check();
        // Reuse the content verification performed during managed model load.
        // After a metadata change, prove GGUF byte identity rather than trusting
        // the loaded model's old fallback revision. Warm planning only stats.
        if (manifest.gguf_path) |gguf| if (std.mem.eql(u8, path, gguf)) {
            const canonical = try managed_receipt.resolveRegularFilePath(a, io, path);
            defer a.free(canonical);
            const stat = try std.Io.Dir.cwd().statFile(io, canonical, .{});
            embedded_tokenizer_digest = try ArtifactDigestCache.digestWithControl(io, .{
                .path = std.fs.path.basename(path),
                .canonical_path = canonical,
                .size = stat.size,
                .sha256 = null,
            }, control);
            continue;
        };
        hash.update(std.fs.path.basename(path));
        hash.update(&.{0});
        var file = try std.Io.Dir.cwd().openFile(io, path, .{});
        defer file.close(io);
        var file_hash = @import("../util/sha256.zig").Sha256.init(.{});
        var buffer: [64 * 1024]u8 = undefined;
        while (true) {
            try control.check();
            const count = file.readStreaming(io, &.{&buffer}) catch |err| switch (err) {
                error.EndOfStream => 0,
                else => return err,
            };
            if (count == 0) break;
            file_hash.update(buffer[0..count]);
        }
        hash.update(&file_hash.finalResult());
    }
    if (!std.mem.eql(u8, &signature, &try componentDependencySignature(io, paths))) return error.ModelArtifactsChanging;
    return .{ .digest = hash.finalResult(), .signature = signature, .embedded_tokenizer_digest = embedded_tokenizer_digest };
}

const LoadedModel = Runtime;

pub const Runtime = struct {
    /// Consumes every asset even on failure. Backend/session lifetime is
    /// established before attaching worker-borrowed shared execution state.
    pub fn fromOwnedAssets(allocator: std.mem.Allocator, source: Assets, control: ?InferenceExecutionControl) !*Runtime {
        var assets = source;
        var assets_owned = true;
        defer if (assets_owned) assets.deinit(allocator);
        const man = assets.manifest;
        try assets.session.session.installOwnedExecutionGate(allocator);
        const session = assets.session.session;
        const model_dir = assets.model_dir;
        const hf_tok = assets.hf_tok;
        const sp_tok = assets.sp_tok;
        const resolution_revision = assets.resolution_revision;
        const resolution_file_revision = assets.resolution_file_revision;
        const native_kv_asset_generation = assets.native_kv_asset_generation;
        const tokenizer_type = assets.tokenizer_type;
        const embedding_signature = assets.embedding_signature;
        if (man.gliner_architecture == .boundary) {
            const identity = try session_factory.getGlinerBoundaryIdentity(session);
            try identity.verifySidecars(try man.boundarySidecarDigests());
        }
        if (assets.gliner_span_tokenizer_digest) |digest|
            try session_factory.sealGlinerDecisionTokenizerDigest(session, digest);
        if (man.decider_joint) {
            const head = session_factory.getGlideHead(session) orelse return error.ExpectedJointDecider;
            const tok = if (hf_tok) |ht| ht.tokenizer() else if (sp_tok) |sp| sp.tokenizer() else return error.InvalidGlideTokenizer;
            try @import("../pipelines/glide_prompt.zig").validateJointTokenizer(allocator, tok, &head.config);
        }

        const prompt_preparation = assets.whisper_prompt;
        assets.whisper_prompt = .unprepared;
        var managed_whisper_prompt: ?ManagedWhisperPrompt = switch (prompt_preparation) {
            .unprepared => null,
            .prepared => |prompt| prompt,
        };
        errdefer if (managed_whisper_prompt) |*prompt| prompt.deinit();
        if (prompt_preparation == .unprepared and session_factory.getWhisperConfig(session) != null) {
            managed_whisper_prompt = .{ .cache = try whisper_prompt.PromptCache.init(allocator, model_dir, if (hf_tok) |ht| ht.tokenizer() else sp_tok.?.tokenizer()), .admission = null };
        }

        // Embedding checkpoints can ship their decoder backbone's chat
        // template, but embedding execution never uses it. Qwen rerankers use
        // their explicit scoring templates. Inkling and Qwen4 render their own prompts.
        var chat_template_failed = false;
        const needs_chat_template = man.model_type != .embedder and
            !man.isQwen3TextReranker() and !man.isQwen3VlReranker() and !man.isInkling2() and !man.isQwen4();
        const chat_template_source: ?[]const u8 = if (man.isLightOnOcr3())
            @import("../readers/lightonocr3.zig").chat_template
        else
            man.chat_template;
        var chat_tmpl: ?*ChatTemplate = if (if (needs_chat_template) chat_template_source else null) |ct_source| blk2: {
            const ct = allocator.create(ChatTemplate) catch {
                chat_template_failed = true;
                break :blk2 null;
            };
            ct.* = ChatTemplate.init(
                allocator,
                ct_source,
                man.bos_token,
                man.eos_token,
                man.unk_token,
                man.pad_token,
            ) catch |err| {
                // Chat requests will silently degrade to raw prompting from here on, which
                // looks like a model quality problem rather than a template problem.
                std.log.err("chat template init failed for {s}: {s}; chat requests will use raw prompts", .{ model_dir, @errorName(err) });
                allocator.destroy(ct);
                chat_template_failed = true;
                break :blk2 null;
            };
            break :blk2 ct;
        } else null;
        errdefer if (chat_tmpl) |ct| {
            ct.deinit();
            allocator.destroy(ct);
        };

        const tokenizer_resource_lease = assets.tokenizer_resource_lease;
        // Create loaded model
        var shared_moe_cache: ?*runtime.moe.shared.SharedExpertCache = blk: {
            if (session_factory.getGptConfig(session)) |cfg| {
                if (cfg.usesMoe()) {
                    break :blk try runtime.moe.shared.SharedExpertCache.createOwned(allocator);
                }
            }
            break :blk null;
        };
        errdefer if (shared_moe_cache) |cache| cache.releaseOwned();
        var shared_prefetch: ?*runtime.tier.shared.SharedPrefetchState = if (session_factory.getGptConfig(session)) |_| blk: {
            const state = try allocator.create(runtime.tier.shared.SharedPrefetchState);
            errdefer allocator.destroy(state);
            state.* = runtime.tier.shared.SharedPrefetchState.init(allocator);
            errdefer state.deinit();
            break :blk state;
        } else null;
        errdefer if (shared_prefetch) |state| {
            state.deinit();
            allocator.destroy(state);
        };
        var native_generate_coordinator: ?*runtime.scheduler.native_generate.NativeGenerateCoordinator = if (session_factory.getGptConfig(session)) |_| blk: {
            const coordinator = try allocator.create(runtime.scheduler.native_generate.NativeGenerateCoordinator);
            coordinator.* = runtime.scheduler.native_generate.NativeGenerateCoordinator.init(allocator);
            break :blk coordinator;
        } else null;
        errdefer if (native_generate_coordinator) |coordinator| {
            coordinator.deinit();
            allocator.destroy(coordinator);
        };
        const florence_reader_config: ?vision_config.RuntimeConfig = if (session_factory.getFlorenceConfig(session)) |florence| blk: {
            const config_path = man.config_path orelse return error.IncompleteFlorence2Bundle;
            const preprocessor_path = man.preprocessor_config_path orelse return error.IncompleteFlorence2Bundle;
            const preprocessor = try vision_config.loadPreprocessorConfigFile(allocator, preprocessor_path);
            if (preprocessor.image_size != @as(usize, florence.image_size))
                return error.InvalidPreprocessorConfig;
            var cb = try session_factory.getComputeBackend(session, allocator);
            defer cb.deinit();
            break :blk .{
                .decoder = try encoder_decoder.loadDecoderConfigFile(allocator, config_path),
                .preprocessor = preprocessor,
                .final_logits_bias_zero = try florence_arch.decoderFinalLogitsBiasIsZero(
                    &cb,
                    allocator,
                    florence.vocab_size,
                ),
            };
        } else null;
        // Hash only after tokenizer/session admission owns the loaded assets.
        const embedding_snapshot: ?eg2_identity.Snapshot = if (embedding_signature) |before| blk: {
            const snapshot = try eg2_identity.snapshotCached(allocator, assets.preparation_io orelse std.Options.debug_io, model_dir, man.safetensors_path.?, control orelse .{});
            if (!std.mem.eql(u8, &before, &snapshot.signature)) return error.ModelArtifactsChanging;
            break :blk snapshot;
        } else null;
        const memorilla_artifact_generation = assets.memorilla_artifact_generation;
        if (man.memorilla_profile) |profile| {
            const qualified = @import("../models/memorilla_qualification.zig");
            const current = try qualified.artifactGeneration(allocator, assets.preparation_io orelse std.Options.debug_io, model_dir, profile, control orelse .{});
            if (memorilla_artifact_generation == null or !std.mem.eql(u8, &memorilla_artifact_generation.?, &current)) return error.ModelArtifactsChanging;
            try session_factory.requireMemorillaProfile(session, profile);
        }
        const owned_model_dir = try allocator.dupe(u8, model_dir);
        var owned_model_dir_owned = true;
        errdefer if (owned_model_dir_owned) allocator.free(owned_model_dir);
        const model = try allocator.create(LoadedModel);
        var model_storage_owned = true;
        errdefer if (model_storage_owned) allocator.destroy(model);
        const chunk_planning = try chunkPlanningSnapshotWithControl(allocator, assets.preparation_io orelse std.Options.debug_io, man, resolution_revision, control orelse .{});
        if (embedding_snapshot) |snapshot| if (!std.mem.eql(u8, &snapshot.signature, &try eg2_identity.signature(allocator, assets.preparation_io orelse std.Options.debug_io, model_dir, man.safetensors_path.?))) return error.ModelArtifactsChanging;
        if (!std.mem.eql(u8, &resolution_file_revision, &try resolutionModelRevisionWithControl(allocator, assets.preparation_io orelse std.Options.debug_io, man, control orelse .{}))) return error.ModelArtifactsChanging;
        var resolved_session = session;
        resolved_session.model_contract = @import("../models/session_contract.zig").resolve(session.model_contract, &man, session.backend());
        model.* = .{
            .memorilla_artifact_generation = memorilla_artifact_generation,
            .chunk_planning = chunk_planning,
            .resolution_revision = resolution_revision,
            .native_kv_asset_generation = native_kv_asset_generation,
            .native_kv_tokenizer_contract = if (native_kv_asset_generation != null) .{
                .route = switch (tokenizer_type) {
                    .huggingface => .huggingface,
                    .sentencepiece => .sentencepiece,
                },
                .preserve_inline_specials = if (sp_tok) |sp| sp.preserve_inline_specials_after_literal_bos else false,
            } else null,
            .embedding_identity = if (man.memorilla_profile) |profile| @import("memorilla_qualification.zig").executionIdentityForBackend(profile, session.backend()) else if (embedding_snapshot) |snapshot| embeddingIdentityForSession(snapshot.digest, session) else null,
            .embedding_validation = if (embedding_snapshot) |snapshot| .{ .value = snapshot } else null,
            .manifest = man,
            .hf_tok = hf_tok,
            .sp_tok = sp_tok,
            .session = resolved_session,
            .session_manager = assets.session_manager,
            .host = assets.host,
            .model_dir = owned_model_dir,
            .allocator = allocator,
            .executor_io = assets.executor_io,
            .florence_reader_config = florence_reader_config,
            .chat_tmpl = chat_tmpl,
            .managed_publication = man.managed_publication,
            .whisper_prompt_cache = if (managed_whisper_prompt) |prompt| prompt.cache else null,
            .whisper_prompt_admission = if (managed_whisper_prompt) |prompt| prompt.admission else null,
            .chat_template_failed = chat_template_failed,
            .shared_moe_cache = shared_moe_cache,
            .shared_prefetch = shared_prefetch,
            .prompt_prefix_cache = runtime.kv.prompt_cache.PromptPrefixCache.init(allocator),
            .native_generate_coordinator = native_generate_coordinator,
            .native_generation_graph_cache = graph_mod.cache.GraphCache.init(allocator),
            .vision_session = null,
            .audio_session = null,
            .text_projection = null,
            .visual_projection = null,
            .audio_projection = null,
            .kernel_jit_profile_bundle = assets.kernel_jit_profile_bundle,
            .tokenizer_resource_lease = tokenizer_resource_lease,
            .resource_lease = assets.session.resource_lease,
        };
        model.refreshAdmissionResidency();
        if (model.session.run_admission) |*admission| admission.residency_source = &model.admission_residency;
        // One final owner is installed before borrowing shared state. Every
        // subsequent failure closes the session/worker before freeing it.
        assets_owned = false;
        shared_moe_cache = null;
        shared_prefetch = null;
        native_generate_coordinator = null;
        chat_tmpl = null;
        managed_whisper_prompt = null;
        owned_model_dir_owned = false;
        model_storage_owned = false;
        errdefer {
            model.deinit();
            allocator.destroy(model);
        }
        if (model.shared_prefetch) |state| try session_factory.attachSharedPrefetchState(model.session, state);
        return model;
    }

    pub fn prewarmWithControl(self: *Runtime, control: ?InferenceExecutionControl) !void {
        const qualification = @import("memorilla_qualification.zig");
        if (self.manifest.memorilla_profile) |profile| {
            if (qualification.researchBf16Matrices() or qualification.metalQ4Decoder(profile)) return;
        }
        if (comptime !@import("build_options").enable_metal) return;
        const session = self.session;
        if (@import("../execution/model_candidate.zig").prefersSpecializedSession(session)) {
            if (session_factory.getGptConfig(session)) |gpt_config| {
                if (graph_mod.metal_executor.supportsSession(session)) {
                    _ = graph_mod.metal_executor.prewarmSharedDecoderRuntimeWithControl(self.allocator, session, gpt_config, control) catch |err| {
                        if (control) |active| try active.check();
                        switch (err) {
                            error.Canceled,
                            error.Cancelled,
                            error.Timeout,
                            error.ProcessIsolationRequired,
                            error.HardCancellationWatchdogNotStarted,
                            error.InferenceWorkerShuttingDown,
                            => return err,
                            else => {},
                        }
                        std.log.warn("metal decoder-runtime prewarm failed for {s}: {s}", .{ self.model_dir, @errorName(err) });
                    };
                }
            }
        }
    }

    const PrimaryConstruction = struct {
        io: std.Io,
        publication: @import("../registry/publication_lease.zig").Lease,
        artifacts: PublishedArtifacts,
        fn deinit(self: *@This()) void {
            self.artifacts.deinit();
            self.publication.deinit(self.io);
        }
    };
    /// Final source/root validation belongs to the actual constructed runtime.
    /// Failure keeps the proof for the single runtime rollback owner.
    pub fn finishPrimaryConstruction(self: *LoadedModel) !void {
        if (self.pending_primary) |*proof| {
            if (self.manifest.source_root) |bound_root| try self.manifest.verifyBoundRoot(proof.io, bound_root);
            try proof.artifacts.verify();
            proof.deinit();
            self.pending_primary = null;
        }
    }
    fn discardPrimaryConstruction(self: *LoadedModel) void {
        if (self.pending_primary) |*proof| {
            proof.deinit();
            self.pending_primary = null;
        }
    }

    pending_primary: ?PrimaryConstruction = null,
    managed_publication: ?[32]u8 = null,
    runtime_id: RuntimeId = 0,
    residency_mode: RuntimeResidencyMode = .backend_managed,
    chunk_planning: ?ChunkPlanningSnapshot = null,
    resolution_revision: ?[32]u8 = null,
    /// Portable checkpoint identity is bound to this loaded asset generation.
    /// Unsupported bundles keep this optional capability disabled.
    native_kv_asset_generation: ?[32]u8 = null,
    native_kv_artifact_digest: ?[32]u8 = null,
    native_kv_tokenizer_contract: ?native_kv_identity.TokenizerContract = null,
    native_kv_identity_mutex: std.atomic.Mutex = .unlocked,
    embedding_identity: ?[64]u8 = null,
    embedding_validation: ?@import("../models/embedding_gemma2_identity.zig").SnapshotValidation = null,
    embedding_identity_mutex: std.atomic.Mutex = .unlocked,
    chunk_planning_lane: execution_control_mod.ExecutionLane = .{},
    embedding_execution_lane: execution_control_mod.ExecutionLane = .{},
    /// Queue OCR cohorts before taking their memory leases. Waiting groups
    /// must not reserve decoder state that only one GPU cohort can use.
    native_reader_execution_lane: execution_control_mod.ExecutionLane = .{},
    native_reader_stream: @import("../execution/reader_pool.zig").Pool = .{},
    manifest: manifest_mod.ModelManifest,
    hf_tok: ?*hf_tokenizer.HfTokenizer,
    sp_tok: ?*sentencepiece.Processor,
    session: backends.Session,
    session_manager: *backends.SessionManager,
    host: Host,
    model_dir: []const u8,
    allocator: std.mem.Allocator,

    /// Borrowed from the serving BackendRuntime and valid for the model's
    /// loaded lifetime. Offline model owners leave this null.
    executor_io: ?std.Io = null,
    /// Immutable Florence reader sidecars, parsed before this generation is
    /// published so request microbatches perform no filesystem discovery.
    florence_reader_config: ?vision_config.RuntimeConfig = null,
    chat_tmpl: ?*ChatTemplate = null,
    whisper_prompt_cache: ?whisper_prompt.PromptCache = null,
    /// Set once a cold transcriber load of this managed generation found no
    /// encoder/decoder pair in its directory and bound this runtime instead.
    /// A warm request then takes the same branch without re-reading the
    /// directory; the generation fences the decision.
    transcriber_single_directory: std.atomic.Value(bool) = .init(false),
    whisper_prompt_admission: ?runtime.tier.memory.AdmissionLease = null,
    /// The model shipped a chat template that we could not parse, so chat requests fall
    /// back to raw prompting. Distinct from `chat_tmpl == null` with no template at all.
    chat_template_failed: bool = false,
    shared_moe_cache: ?*runtime.moe.shared.SharedExpertCache = null,
    shared_prefetch: ?*runtime.tier.shared.SharedPrefetchState = null,
    prompt_prefix_cache: runtime.kv.prompt_cache.PromptPrefixCache,
    native_generate_coordinator: ?*runtime.scheduler.native_generate.NativeGenerateCoordinator = null,
    generation_admission: runtime.scheduler.generation_admission.Lane = .{},
    native_generation_step_lane: execution_control_mod.ExecutionLane = .{},
    native_generation_graph_cache: graph_mod.cache.GraphCache,
    // ponytail: model-wide safety lock; replace with per-request backend state only when continuous batching is proven safe.
    native_generate_lock: std.atomic.Mutex = .unlocked,
    /// The GGUF projector kept open for Gemma media prompts, opened on the
    /// first request that needs it and closed with the model.
    projector_store: ?*gemma4_projector.ProjectorStore = null,
    projector_store_mutex: std.atomic.Mutex = .unlocked,
    // Multimodal sessions (CLIP/CLAP/CLIPCLAP). The gate protects session
    // lifetime during execution; the mutex protects short slot mutations.
    embedding_asset_gate: EmbeddingAssetGate = .{},
    // Stateful GPU backends retain one model-level execution lane until
    // per-request resident frames and caches are independently owned.
    embedding_session_lock: std.atomic.Mutex = .unlocked,
    /// CUDA boundary requests execute serially on this session. Queue before
    /// reserving their full device scratch ceiling, without holding a provider
    /// lock during admission/eviction. Every waiter retains a loaded-model handle.
    gliner_boundary_admission_lock: std.atomic.Mutex = .unlocked,
    /// Fair turns before GLiNER transient workspace admission, including broker cohorts.
    gliner_execution_lane: execution_control_mod.ExecutionLane = .{},
    vision_session: ?backends.Session = null,
    audio_session: ?backends.Session = null,
    text_projection: ?backends.Session = null,
    visual_projection: ?backends.Session = null,
    audio_projection: ?backends.Session = null,
    /// Owns the strings backing the qualified JIT profile paths retained by
    /// the primary and lazily loaded component sessions.
    kernel_jit_profile_bundle: ?kernel_jit_profile_output.LoadedProfileBundle = null,
    vision_resource_lease: ?runtime.tier.memory.AdmissionLease = null,
    audio_resource_lease: ?runtime.tier.memory.AdmissionLease = null,
    text_projection_resource_lease: ?runtime.tier.memory.AdmissionLease = null,
    visual_projection_resource_lease: ?runtime.tier.memory.AdmissionLease = null,
    audio_projection_resource_lease: ?runtime.tier.memory.AdmissionLease = null,
    embedding_prototype_cache: ?*@import("../extractors/embedding_prototypes.zig").Cache = null,
    embedding_prototype_cache_lease: ?runtime.tier.memory.AdmissionLease = null,
    memorilla_artifact_generation: ?[32]u8 = null,
    memorilla_pooled_cache: ?*@import("../pipelines/memorilla_encoder.zig").PooledCache = null,
    memorilla_pooled_cache_lease: ?runtime.tier.memory.AdmissionLease = null,
    memorilla_reader_cache: @import("../server/memorilla_reader_cache.zig").Cache = .{},
    /// Research (encoder-LoRA) reader for the same decoder; the two caches
    /// are independent so a research profile never evicts the released reader.
    memorilla_research_reader_cache: @import("../server/memorilla_reader_cache.zig").ResearchCache = .{},
    /// Device-resident span head (the hybrid service's default head path).
    memorilla_span_head_device_cache: @import("../server/memorilla_reader_cache.zig").SpanHeadCache = .{},
    /// Run-time encoder LoRA of the hybrid span-window bundle (encoder models).
    memorilla_adapter_cache: @import("../server/memorilla_reader_cache.zig").AdapterCache = .{},
    embedding_prototype_cache_mutex: std.atomic.Mutex = .unlocked,
    /// Last complete optional-session JIT snapshot. Metrics use it when a
    /// cold sidecar load owns embedding_session_lock, keeping scrapes bounded
    /// without racing publication of the optional session handles.
    optional_metal_jit_q4_0_hits: std.atomic.Value(u64) = .init(0),
    optional_metal_jit_q4_k_hits: std.atomic.Value(u64) = .init(0),
    /// Accounts for the tokenizer's resident vocabulary, maps, tries, and
    /// parser-owned state independently of backend weight residency.
    tokenizer_resource_lease: ?runtime.tier.memory.AdmissionLease = null,
    resident_projection_stats: embedding_mod.AtomicResidentProjectionStats = .{},
    cleanup_head: ?*cleanup_model_mod.CleanupHead = null,
    cleanup_head_loaded: bool = false,
    resource_lease: ?runtime.tier.memory.AdmissionLease = null,
    admission_residency: runtime.tier.memory.ResidencySource = .{},
    /// Protected by the serving registry lock. A model can only be evicted while
    /// it has no active handles and is not pinned by preload configuration.
    active_handles: usize = 0,
    last_used_ns: u64 = 0,
    pinned: bool = false,
    /// Removed from the lookup maps after a recoverable runtime-integrity
    /// fault. Existing handles may finish unwinding; the last one destroys the
    /// retired model while new requests load a fresh session.
    retired: bool = false,

    /// Caller owns a loaded-model handle for this entire operation. Identity is
    /// cached only in this loaded generation, never in a user-writable memo.
    /// The pre-load generation marker ties the content hash to admitted weights
    /// and tokenizer state; edited assets cannot retroactively label old state.
    pub fn nativeKvIdentity(self: *LoadedModel, dtype: runtime.kv.pool.KvDType, control: ?InferenceExecutionControl) !runtime.kv.attention_match_checkpoint.Identity {
        if ((dtype != .f16 and dtype != .f32) or self.chat_template_failed or !self.manifest.usesGgufWeights()) return error.UnsupportedKvIdentity;
        const config = session_factory.getGptConfig(self.session) orelse return error.UnsupportedKvIdentity;
        if (config.family != .gemma or !config.usesGemma4Channels() or config.gemma4_mtp_assistant) return error.UnsupportedKvIdentity;
        const expected_generation = self.native_kv_asset_generation orelse return error.UnsupportedKvIdentity;
        const tokenizer_contract = self.native_kv_tokenizer_contract orelse return error.UnsupportedKvIdentity;
        if (control) |active| try active.lock(&self.native_kv_identity_mutex) else platform.sync.lockYielding(&self.native_kv_identity_mutex);
        defer self.native_kv_identity_mutex.unlock();
        if (control) |active| try active.check();
        const identity_started = std.Io.Timestamp.now(self.executor_io orelse std.Options.debug_io, .awake);
        const identity_cache_hit = self.native_kv_artifact_digest != null;
        if (self.native_kv_artifact_digest == null) {
            var files = try NativeKvFiles.init(self.allocator, self.model_dir, self.manifest);
            defer files.deinit();
            const Callback = struct {
                active: ?InferenceExecutionControl,
                fn check(raw: ?*anyopaque) !void {
                    const self_callback: *@This() = @ptrCast(@alignCast(raw.?));
                    if (self_callback.active) |active| try active.check();
                }
            };
            var callback: Callback = .{ .active = control };
            const digest = try native_kv_identity.hashFiles(std.Io.Dir.cwd(), self.executor_io orelse std.Options.debug_io, &files.entries, expected_generation, "antfly.gemma4.loaded-bundle-v1", .{ .context = &callback, .check_fn = Callback.check });
            if (control) |active| try active.check();
            self.native_kv_artifact_digest = digest;
        }
        const artifacts_digest = self.native_kv_artifact_digest.?;
        const identity: runtime.kv.attention_match_checkpoint.Identity = .{
            // Conservative full-bundle content binding includes weight and
            // tokenizer sidecars; filenames and inode metadata are excluded.
            .weights = artifacts_digest,
            .tokenizer = native_kv_identity.tokenizer(artifacts_digest, tokenizer_contract.route, tokenizer_contract.preserve_inline_specials),
            .template = native_kv_identity.template(if (self.chat_tmpl != null) self.manifest.chat_template orelse return error.UnsupportedKvIdentity else "", self.manifest.bos_token, self.manifest.eos_token, self.manifest.unk_token, self.manifest.pad_token),
            .layout = try native_kv_identity.layout(config, @tagName(dtype)),
        };
        std.log.info("native_kv_identity cache_hit={d} elapsed_ns={d} weights_sha256={s} tokenizer_sha256={s} template_sha256={s} layout_sha256={s}", .{
            @intFromBool(identity_cache_hit),              identity_started.untilNow(self.executor_io orelse std.Options.debug_io, .awake).nanoseconds,
            std.fmt.bytesToHex(identity.weights, .lower),  std.fmt.bytesToHex(identity.tokenizer, .lower),
            std.fmt.bytesToHex(identity.template, .lower), std.fmt.bytesToHex(identity.layout, .lower),
        });
        return identity;
    }

    pub fn chunkPlanningIdentity(self: *LoadedModel) ![32]u8 {
        return self.chunkPlanningIdentityWithControl(.{});
    }

    pub fn chunkPlanningIdentityWithControl(self: *LoadedModel, control: InferenceExecutionControl) ![32]u8 {
        var active = control;
        const io = self.executor_io orelse std.Options.debug_io;
        if (active.io == null) active.io = io;
        try active.lock(&self.embedding_identity_mutex);
        const previous = self.chunk_planning;
        self.embedding_identity_mutex.unlock();
        var snapshot = previous orelse return self.resolution_revision orelse error.InvalidEmbeddingIdentity;
        var paths: [9][]const u8 = undefined;
        const signature = try componentDependencySignature(io, chunkPlanningPaths(self.manifest, &paths));
        if (std.mem.eql(u8, &signature, &snapshot.signature)) return snapshot.digest;
        const lease = try self.chunk_planning_lane.acquire(active);
        defer lease.release();
        // A preceding validator may already have refreshed this generation.
        try active.lock(&self.embedding_identity_mutex);
        snapshot = self.chunk_planning.?;
        self.embedding_identity_mutex.unlock();
        if (std.mem.eql(u8, &try componentDependencySignature(io, chunkPlanningPaths(self.manifest, &paths)), &snapshot.signature)) return snapshot.digest;
        const current = chunkPlanningSnapshotWithControl(self.allocator, io, self.manifest, self.resolution_revision orelse snapshot.digest, active) catch |err| switch (err) {
            error.FileNotFound, error.NotDir, error.ModelArtifactsChanging => return error.ResourceTemporarilyUnavailable,
            else => return err,
        };
        if (!std.mem.eql(u8, &current.digest, &snapshot.digest) or
            !std.meta.eql(current.embedded_tokenizer_digest, snapshot.embedded_tokenizer_digest))
        {
            self.host.retire(self.host.context, self);
            return error.ModelArtifactsChanging;
        }
        try active.lock(&self.embedding_identity_mutex);
        self.chunk_planning = current;
        self.embedding_identity_mutex.unlock();
        return current.digest;
    }

    pub fn verifyMemorillaIdentityWithControl(self: *const LoadedModel, control: InferenceExecutionControl) !void {
        const qualified = @import("../models/memorilla_qualification.zig");
        const profile = self.manifest.memorilla_profile orelse return error.UnsupportedMemorillaArtifact;
        try self.verifyOwnerPublication(control);
        try session_factory.requireMemorillaProfile(self.session, profile);
        const expected = self.memorilla_artifact_generation orelse return error.InvalidEmbeddingIdentity;
        const actual = qualified.artifactGeneration(self.allocator, self.publicationIo(control), self.model_dir, profile, control) catch |err| switch (err) {
            error.Cancelled, error.Canceled, error.Timeout => return err,
            else => {
                self.host.retire(self.host.context, @constCast(self));
                return err;
            },
        };
        const identity = qualified.executionIdentityForBackend(profile, self.session.backend());
        if (!std.mem.eql(u8, &expected, &actual) or self.embedding_identity == null or
            !std.mem.eql(u8, &identity, &self.embedding_identity.?))
        {
            self.host.retire(self.host.context, @constCast(self));
            return error.ModelArtifactsChanging;
        }
        try control.check();
    }

    pub fn verifyEmbeddingIdentity(self: *const LoadedModel) !void {
        return self.verifyEmbeddingIdentityWithControl(.{});
    }

    pub fn verifyEmbeddingIdentityWithControl(self: *const LoadedModel, control: InferenceExecutionControl) !void {
        if (self.manifest.memorilla_profile != null) return self.verifyMemorillaIdentityWithControl(control);
        const mutable = @constCast(self);
        try control.check();
        const validation = if (mutable.embedding_validation) |*value| value else return;
        const snapshot = validation.refresh(self.allocator, self.executor_io orelse std.Options.debug_io, self.model_dir, self.manifest.safetensors_path.?, control) catch |err| {
            // An unstable filesystem snapshot does not prove this loaded
            // runtime is stale. Preserve it and retry publication instead of
            // forcing a second resident session under backfill memory pressure.
            switch (err) {
                error.ModelArtifactsChanging, error.FileNotFound, error.NotDir => return error.ResourceTemporarilyUnavailable,
                error.Cancelled, error.Canceled, error.Timeout => return err,
                else => {
                    self.host.retire(self.host.context, mutable);
                    return err;
                },
            }
        };
        const digest = embeddingIdentityForSession(snapshot.digest, self.session);
        if (self.embedding_identity) |loaded| if (std.mem.eql(u8, &loaded, &digest)) return;
        // Active handles retain rejected assets until they unwind; later
        // calls reload instead of reusing a permanently stale generation.
        self.host.retire(self.host.context, mutable);
        return error.ModelArtifactsChanging;
    }

    /// The model's tokenizer. Only text pipelines ask; audio-only models
    /// (the diarizer) have none and are served through their session.
    pub fn getTokenizer(self: *LoadedModel) tokenizer_mod.Tokenizer {
        var tokenizer = if (self.hf_tok) |ht| ht.tokenizer() else if (self.sp_tok) |sp| sp.tokenizer() else @panic("model has no tokenizer");
        // Managed tokenizers are immutable for this loaded model generation.
        // A pinned handle keeps both tokenizer and backend provider alive.
        tokenizer.cache_identity = if (self.embedding_identity) |signature| std.hash.Wyhash.hash(0, &signature) else null;
        return tokenizer;
    }

    pub fn getMemorillaPooledCache(self: *LoadedModel, limits: runtime.tier.memory.Limits, control: InferenceExecutionControl) !*@import("../pipelines/memorilla_encoder.zig").PooledCache {
        const Cache = @import("../pipelines/memorilla_encoder.zig").PooledCache;
        try control.lock(&self.embedding_prototype_cache_mutex);
        const existing = self.memorilla_pooled_cache;
        self.embedding_prototype_cache_mutex.unlock();
        if (existing) |cache| return cache;
        // This optional cache should never evict another model to get space.
        const reserve = self.host.try_reserve orelse return error.ResourceLimitExceeded;
        var lease = try reserve(self.host.context, limits, .{ .host_weight_bytes = @sizeOf(Cache) });
        errdefer lease.release();
        const cache = try self.allocator.create(Cache);
        errdefer self.allocator.destroy(cache);
        cache.key = null;
        cache.question_tokens = 0;
        try control.lock(&self.embedding_prototype_cache_mutex);
        if (self.memorilla_pooled_cache) |published| {
            self.embedding_prototype_cache_mutex.unlock();
            self.allocator.destroy(cache);
            lease.release();
            return published;
        }
        self.memorilla_pooled_cache = cache;
        self.memorilla_pooled_cache_lease = lease;
        self.embedding_prototype_cache_mutex.unlock();
        return cache;
    }

    pub fn getEmbeddingPrototypeCache(self: *LoadedModel, limits: runtime.tier.memory.Limits, control: InferenceExecutionControl) !*@import("../extractors/embedding_prototypes.zig").Cache {
        const prototypes = @import("../extractors/embedding_prototypes.zig");
        try control.lock(&self.embedding_prototype_cache_mutex);
        if (self.embedding_prototype_cache) |cache| {
            self.embedding_prototype_cache_mutex.unlock();
            return cache;
        }
        self.embedding_prototype_cache_mutex.unlock();
        // Admission may evict other models. Do it without cache/execution
        // locks, while the caller's loaded-model handle pins this model generation.
        var lease = try self.host.reserve(self.host.context, .cpu, limits, .{ .host_weight_bytes = prototypes.admitted_bytes });
        errdefer lease.release();
        const cache = try self.allocator.create(prototypes.Cache);
        errdefer self.allocator.destroy(cache);
        cache.* = .{};
        try control.lock(&self.embedding_prototype_cache_mutex);
        defer self.embedding_prototype_cache_mutex.unlock();
        if (self.embedding_prototype_cache) |published| {
            self.allocator.destroy(cache);
            lease.release();
            return published;
        }
        self.embedding_prototype_cache = cache;
        self.embedding_prototype_cache_lease = lease;
        return cache;
    }

    pub fn attachIo(self: *LoadedModel, io: std.Io) void {
        self.executor_io = io;
        session_factory.attachIo(self.session, io);
        if (self.vision_session) |session| session_factory.attachIo(session, io);
        if (self.audio_session) |session| session_factory.attachIo(session, io);
        if (self.text_projection) |session| session_factory.attachIo(session, io);
        if (self.visual_projection) |session| session_factory.attachIo(session, io);
        if (self.audio_projection) |session| session_factory.attachIo(session, io);
    }

    /// Snapshot all model-component exact-JIT counters while optional-session
    /// publication is stable. A cold optional-session load can take seconds,
    /// so metrics fall back to the last stable optional snapshot rather than
    /// waiting behind disk I/O. The primary session is immutable and can
    /// always be sampled directly.
    pub fn metalExactJitDispatchStats(self: *LoadedModel) session_factory.MetalExactJitDispatchStats {
        var total = session_factory.MetalExactJitDispatchStats{};
        if (session_factory.getMetalExactJitDispatchStats(self.session)) |stats| total.add(stats);

        if (!self.embedding_session_lock.tryLock()) {
            total.add(.{
                .q4_0_hits = self.optional_metal_jit_q4_0_hits.load(.acquire),
                .q4_k_hits = self.optional_metal_jit_q4_k_hits.load(.acquire),
            });
            return total;
        }
        defer self.embedding_session_lock.unlock();

        var optional = session_factory.MetalExactJitDispatchStats{};
        const sessions = [_]?backends.Session{
            self.vision_session,
            self.audio_session,
            self.text_projection,
            self.visual_projection,
            self.audio_projection,
        };
        for (sessions) |maybe_session| {
            const session = maybe_session orelse continue;
            if (session_factory.getMetalExactJitDispatchStats(session)) |stats| optional.add(stats);
        }
        self.optional_metal_jit_q4_0_hits.store(optional.q4_0_hits, .release);
        self.optional_metal_jit_q4_k_hits.store(optional.q4_k_hits, .release);
        total.add(optional);
        return total;
    }

    pub fn lockNativeGeneration(self: *LoadedModel, io: std.Io) void {
        platform.sync.lockYieldingIo(&self.native_generate_lock, io);
    }

    pub fn unlockNativeGeneration(self: *LoadedModel) void {
        self.native_generate_lock.unlock();
    }

    /// End a generation run that held the lock. The lock still excludes this
    /// model's device work, so what the backend keeps for the next run is
    /// recorded before another one can start. Reads the session, unlike the
    /// plain unlock.
    pub fn finishNativeGenerationRun(self: *LoadedModel) void {
        self.session.publishRetainedRunWorkspace();
        self.unlockNativeGeneration();
    }

    pub fn nativeGenerationMutex(self: *LoadedModel) *std.atomic.Mutex {
        return &self.native_generate_lock;
    }

    pub fn wholeModelExecutor(self: *LoadedModel, allocator: std.mem.Allocator, kv_dtype: ?runtime.kv.pool.KvDType) !?graph_mod.model_runtime.ModelExecutor {
        return @import("../execution/model_candidate.zig").createSessionExecutor(allocator, self.session, .{
            .kv_dtype = kv_dtype,
            .shared_moe_cache = self.shared_moe_cache,
        });
    }

    fn checkOwnerSelection(self: *const LoadedModel, control: ?InferenceExecutionControl) !void {
        if (control) |active| {
            try active.check();
            if (active.model_selection) |selected| {
                if (!selected.matches(self.model_dir) or !std.meta.eql(selected.publication, self.managed_publication)) return error.ModelArtifactsChanging;
            }
        }
    }

    fn publicationIo(self: *const LoadedModel, control: ?InferenceExecutionControl) std.Io {
        return if (control) |active| active.io orelse self.session_manager.io orelse std.Options.debug_io else self.session_manager.io orelse std.Options.debug_io;
    }

    fn verifyOwnerPublication(self: *const LoadedModel, control: ?InferenceExecutionControl) !void {
        try self.checkOwnerSelection(control);
        if (!std.meta.eql(self.managed_publication, try managed_receipt.publicationGeneration(self.allocator, self.publicationIo(control), self.model_dir))) return error.ModelArtifactsChanging;
    }

    pub fn requiredSessionResidency(self: *const LoadedModel) !runtime.tier.memory.Residency {
        var residency = runtime.tier.memory.Residency{};
        for ([_]?runtime.tier.memory.AdmissionLease{ self.resource_lease, self.tokenizer_resource_lease, self.whisper_prompt_admission, self.vision_resource_lease, self.audio_resource_lease, self.text_projection_resource_lease, self.visual_projection_resource_lease, self.audio_projection_resource_lease }) |slot| {
            if (slot) |lease| residency = try residency.merge(.fromLease(lease));
        }
        return residency;
    }

    pub fn refreshAdmissionResidency(self: *LoadedModel) void {
        // These are disjoint leases already admitted by the same controller;
        // their sum is bounded by its checked global accounting.
        self.admission_residency.replace(self.requiredSessionResidency() catch unreachable);
    }

    pub fn ensureOptionalSessionWithControl(
        self: *LoadedModel,
        kind: DeclaredOptionalSessionKind,
        slot: *?backends.Session,
        lease_slot: *?runtime.tier.memory.AdmissionLease,
        path: ?[]const u8,
        control: ?InferenceExecutionControl,
    ) !bool {
        try self.checkOwnerSelection(control);
        if (slot.* != null) return false;
        const session_path = path orelse return false;
        const io = self.publicationIo(control);
        var publication_lease = try @import("../registry/publication_lease.zig").Lease.shared(self.allocator, io, self.model_dir);
        defer publication_lease.deinit(io);
        try self.verifyOwnerPublication(control);
        const shared_ctx = backends.imported_onnx_session.sharedBackendContext(self.session);
        const strict_backend = [_]backends.BackendType{if (shared_ctx) |shared|
            shared.backendType()
        else
            self.session.backend()};
        var session_manager = self.session_manager.*.withPreferredBackends(
            self.allocator,
            strict_backend[0..],
        );
        const profile_bundle = if (self.kernel_jit_profile_bundle) |*bundle| blk: {
            const mapped = bundle.kernelJitBundleForMode(session_manager.kernel_jit.mode);
            session_manager.kernel_jit.qualified_profile_path = mapped.primary;
            break :blk mapped;
        } else null;
        try bindOptionalSessionProfile(&session_manager, kind, profile_bundle);
        var load_host = self.host.session_loading;
        load_host.required_residency = try self.requiredSessionResidency();
        var loaded = try session_loader.loadComponent(
            self.allocator,
            load_host,
            session_path,
            strict_backend[0..],
            shared_ctx,
            &session_manager,
            control,
            .{ .path = self.model_dir, .publication = self.managed_publication },
            null,
        );
        defer loaded.deinit();
        try self.verifyOwnerPublication(control);
        const owned = loaded.take();
        slot.* = owned.session;
        lease_slot.* = owned.resource_lease;
        // The enclosing optional phase publishes only after every component
        // succeeds. Until then its leases are ordinary in-flight contention.
        if (slot.*.?.run_admission) |*admission| admission.residency_source = &self.admission_residency;
        return true;
    }

    pub fn ensureOptionalSession(
        self: *LoadedModel,
        kind: DeclaredOptionalSessionKind,
        slot: *?backends.Session,
        lease_slot: *?runtime.tier.memory.AdmissionLease,
        path: ?[]const u8,
    ) !bool {
        return self.ensureOptionalSessionWithControl(kind, slot, lease_slot, path, null);
    }

    pub fn releaseOptionalSession(
        slot: *?backends.Session,
        lease_slot: *?runtime.tier.memory.AdmissionLease,
    ) void {
        if (slot.*) |session| session.closeRetainingResources(lease_slot);
        slot.* = null;
        if (lease_slot.*) |*lease| lease.release();
        lease_slot.* = null;
    }

    /// Serialize short optional-session slot mutations. Request execution is
    /// protected separately by embedding_asset_gate so primary-only callers
    /// retain shared concurrency.
    pub fn lockEmbeddingAssets(self: *LoadedModel) void {
        spinLock(&self.embedding_session_lock);
    }

    pub fn lockEmbeddingAssetsWithControl(self: *LoadedModel, control: InferenceExecutionControl) !void {
        try control.lock(&self.embedding_session_lock);
    }

    pub fn unlockEmbeddingAssets(self: *LoadedModel) void {
        self.embedding_session_lock.unlock();
    }

    pub fn acquireEmbeddingAssetLeaseWithControl(self: *LoadedModel, include_audio: bool, control: InferenceExecutionControl) !EmbeddingAssetLease {
        if (include_audio) {
            try self.embedding_asset_gate.lockExclusiveWithControl(control);
            return .{ .gate = &self.embedding_asset_gate, .access = .exclusive };
        }
        try self.embedding_asset_gate.lockSharedWithControl(control);
        return .{ .gate = &self.embedding_asset_gate, .access = .shared };
    }

    pub fn acquireEmbeddingAssetLease(self: *LoadedModel, include_audio: bool) EmbeddingAssetLease {
        if (include_audio) {
            self.embedding_asset_gate.lockExclusive();
            return .{ .gate = &self.embedding_asset_gate, .access = .exclusive };
        }
        self.embedding_asset_gate.lockShared();
        return .{ .gate = &self.embedding_asset_gate, .access = .shared };
    }

    /// Load every optional model/projection declared by the manifest without
    /// running media inference. Startup preload calls this while the node owns
    /// the exclusive JIT qualification phase.
    pub fn materializeDeclaredOptionalSessions(self: *LoadedModel) !void {
        spinLock(&self.embedding_session_lock);
        defer self.embedding_session_lock.unlock();
        defer self.refreshAdmissionResidency();

        for (declaredOptionalSessions(&self.manifest)) |declared| {
            _ = switch (declared.kind) {
                .vision => try self.ensureOptionalSession(.vision, &self.vision_session, &self.vision_resource_lease, declared.path),
                .audio => try self.ensureOptionalSession(.audio, &self.audio_session, &self.audio_resource_lease, declared.path),
                .text_projection => try self.ensureOptionalSession(.text_projection, &self.text_projection, &self.text_projection_resource_lease, declared.path),
                .visual_projection => try self.ensureOptionalSession(.visual_projection, &self.visual_projection, &self.visual_projection_resource_lease, declared.path),
                .audio_projection => try self.ensureOptionalSession(.audio_projection, &self.audio_projection, &self.audio_projection_resource_lease, declared.path),
            };
        }
        if (!self.declaredOptionalSessionsMaterializedUnlocked())
            return error.OptionalSessionMaterializationIncomplete;
    }

    pub fn declaredOptionalSessionsMaterialized(self: *LoadedModel) bool {
        spinLock(&self.embedding_session_lock);
        defer self.embedding_session_lock.unlock();
        return self.declaredOptionalSessionsMaterializedUnlocked();
    }

    pub fn declaredOptionalSessionsMaterializedUnlocked(self: *const LoadedModel) bool {
        return declaredOptionalSessionsComplete(&self.manifest, .{
            self.vision_session != null,
            self.audio_session != null,
            self.text_projection != null,
            self.visual_projection != null,
            self.audio_projection != null,
        });
    }

    pub fn ensureVisionSession(self: *LoadedModel) !void {
        self.lockEmbeddingAssets();
        defer self.unlockEmbeddingAssets();
        _ = try self.ensureOptionalSession(
            .vision,
            &self.vision_session,
            &self.vision_resource_lease,
            self.manifest.visual_model_path,
        );
        self.refreshAdmissionResidency();
    }

    pub fn ensureVisionSessionWithControl(self: *LoadedModel, control: InferenceExecutionControl) !void {
        try self.lockEmbeddingAssetsWithControl(control);
        defer self.unlockEmbeddingAssets();
        _ = try self.ensureOptionalSessionWithControl(
            .vision,
            &self.vision_session,
            &self.vision_resource_lease,
            self.manifest.visual_model_path,
            control,
        );
        self.refreshAdmissionResidency();
    }

    pub fn ensureEmbeddingAssets(self: *LoadedModel, include_text: bool, include_image: bool, include_audio: bool) !void {
        self.lockEmbeddingAssets();
        defer self.unlockEmbeddingAssets();
        try self.ensureEmbeddingAssetsLocked(include_text, include_image, include_audio);
    }

    pub fn ensureEmbeddingAssetsLocked(self: *LoadedModel, include_text: bool, include_image: bool, include_audio: bool) !void {
        try self.ensurePrimaryEmbeddingAssetsLocked(include_text, include_image);
        if (include_audio) try self.ensureAudioEmbeddingAssetsLocked();
    }

    pub fn ensureEmbeddingAssetsLockedWithControl(
        self: *LoadedModel,
        include_text: bool,
        include_image: bool,
        include_audio: bool,
        control: InferenceExecutionControl,
    ) !void {
        try self.ensurePrimaryEmbeddingAssetsLockedWithControl(include_text, include_image, control);
        if (include_audio) try self.ensureAudioEmbeddingAssetsLockedWithControl(control);
    }

    const PrimaryEmbeddingAssetAcquisitions = struct {
        text_projection: bool = false,
        vision: bool = false,
        visual_projection: bool = false,
    };

    pub fn rollbackPrimaryEmbeddingAssetsLocked(self: *LoadedModel, acquired: PrimaryEmbeddingAssetAcquisitions) void {
        if (acquired.visual_projection) releaseOptionalSession(
            &self.visual_projection,
            &self.visual_projection_resource_lease,
        );
        if (acquired.vision) releaseOptionalSession(
            &self.vision_session,
            &self.vision_resource_lease,
        );
        if (acquired.text_projection) releaseOptionalSession(
            &self.text_projection,
            &self.text_projection_resource_lease,
        );
        self.refreshAdmissionResidency();
        _ = platform.allocator.reclaimUnusedProcessMemory();
    }

    /// Admit the reusable text/image sidecars transactionally. A failed
    /// multi-session admission releases only sessions acquired by this call,
    /// preserving already-warm assets for concurrent request efficiency.
    pub fn ensurePrimaryEmbeddingAssetsLocked(self: *LoadedModel, include_text: bool, include_image: bool) !void {
        var acquired = PrimaryEmbeddingAssetAcquisitions{};
        errdefer self.rollbackPrimaryEmbeddingAssetsLocked(acquired);

        if (include_text) {
            acquired.text_projection = try self.ensureOptionalSession(
                .text_projection,
                &self.text_projection,
                &self.text_projection_resource_lease,
                self.manifest.text_projection_path,
            );
        }
        if (include_image) {
            acquired.vision = try self.ensureOptionalSession(
                .vision,
                &self.vision_session,
                &self.vision_resource_lease,
                self.manifest.visual_model_path,
            );
            acquired.visual_projection = try self.ensureOptionalSession(
                .visual_projection,
                &self.visual_projection,
                &self.visual_projection_resource_lease,
                self.manifest.visual_projection_path,
            );
        }
        self.refreshAdmissionResidency();
    }

    pub fn ensurePrimaryEmbeddingAssetsLockedWithControl(
        self: *LoadedModel,
        include_text: bool,
        include_image: bool,
        control: InferenceExecutionControl,
    ) !void {
        var acquired = PrimaryEmbeddingAssetAcquisitions{};
        errdefer self.rollbackPrimaryEmbeddingAssetsLocked(acquired);

        if (include_text) {
            acquired.text_projection = try self.ensureOptionalSessionWithControl(
                .text_projection,
                &self.text_projection,
                &self.text_projection_resource_lease,
                self.manifest.text_projection_path,
                control,
            );
        }
        if (include_image) {
            acquired.vision = try self.ensureOptionalSessionWithControl(
                .vision,
                &self.vision_session,
                &self.vision_resource_lease,
                self.manifest.visual_model_path,
                control,
            );
            acquired.visual_projection = try self.ensureOptionalSessionWithControl(
                .visual_projection,
                &self.visual_projection,
                &self.visual_projection_resource_lease,
                self.manifest.visual_projection_path,
                control,
            );
        }
        self.refreshAdmissionResidency();
    }

    /// Admit the ephemeral audio sidecars as one phase. Any partial admission
    /// is rolled back immediately so a failed request cannot strand a lease
    /// and prevent subsequent text/image work from making progress.
    pub fn ensureAudioEmbeddingAssetsLocked(self: *LoadedModel) !void {
        errdefer self.releaseAudioEmbeddingAssetsLocked();
        _ = try self.ensureOptionalSession(
            .audio,
            &self.audio_session,
            &self.audio_resource_lease,
            self.manifest.audio_model_path,
        );
        _ = try self.ensureOptionalSession(
            .audio_projection,
            &self.audio_projection,
            &self.audio_projection_resource_lease,
            self.manifest.audio_projection_path,
        );
        self.refreshAdmissionResidency();
    }

    pub fn ensureAudioEmbeddingAssetsLockedWithControl(self: *LoadedModel, control: InferenceExecutionControl) !void {
        errdefer self.releaseAudioEmbeddingAssetsLocked();
        _ = try self.ensureOptionalSessionWithControl(
            .audio,
            &self.audio_session,
            &self.audio_resource_lease,
            self.manifest.audio_model_path,
            control,
        );
        _ = try self.ensureOptionalSessionWithControl(
            .audio_projection,
            &self.audio_projection,
            &self.audio_projection_resource_lease,
            self.manifest.audio_projection_path,
            control,
        );
        self.refreshAdmissionResidency();
    }

    /// Release the lazily loaded audio branch after its outputs have been
    /// materialized. The primary CLIP session can then admit text/image work
    /// without counting an idle CLAP session against the same host budget.
    pub fn releaseAudioEmbeddingAssetsLocked(self: *LoadedModel) void {
        releaseOptionalSession(
            &self.audio_projection,
            &self.audio_projection_resource_lease,
        );
        releaseOptionalSession(
            &self.audio_session,
            &self.audio_resource_lease,
        );
        self.refreshAdmissionResidency();
        // Audio sidecars are intentionally request-phased rather than cached.
        // Their backend allocations can be large and differently shaped from
        // the persistent vision/text sessions, so complete the physical
        // release at this explicit cold boundary before admitting later work.
        _ = platform.allocator.reclaimUnusedProcessMemory();
    }

    pub fn embeddingPipeline(self: *LoadedModel, allocator: std.mem.Allocator) EmbeddingPipeline {
        self.lockEmbeddingAssets();
        defer self.unlockEmbeddingAssets();
        return self.embeddingPipelineLocked(allocator);
    }

    /// Short-lived physical custody for a previously selected pure-text task.
    /// The caller holds an embedding asset lease while taking this snapshot.
    /// This value retains the exact Session owners, not optional registry slots;
    /// a concurrent exclusive asset reclamation may remove its slot afterwards.
    pub const RetainedTextAssets = struct {
        pipeline: EmbeddingPipeline,
        models: [3]?*backends.Session.ModelLifetime = @splat(null),
        count: usize = 0,
        pub fn deinitOutsideExecution(self: *@This()) void {
            const models = self.models;
            self.models = @splat(null);
            self.count = 0;
            for (models) |model| if (model) |owner| owner.releaseOutsideExecution();
        }
    };

    pub fn retainTextPipelineAssets(self: *const LoadedModel, pipeline: *const EmbeddingPipeline) !RetainedTextAssets {
        if (!sameTextAssetSession(self.session, pipeline.session) or
            !sameOptionalTextAssetSession(self.vision_session, pipeline.vision_session) or
            !sameOptionalTextAssetSession(self.text_projection, pipeline.text_projection))
            return error.ForeignTextPipelineAssets;
        // Primary configuration/fallback scheduling, ACTUAL selected text
        // source, then its optional head. An unused visual tower must remain
        // reclaimable during cold suppliers; selection has one shared body.
        const text_source = pipeline.textEncodingSession();
        const sessions = [_]?backends.Session{ pipeline.session, text_source, pipeline.text_projection };
        // Validate all fallible conditions before retaining any owner. Error
        // unwind here must not create retirement scopes under the asset gate.
        for (sessions) |session| if (session) |actual| {
            if (actual.model_lifetime == null) return error.MissingTextAssetModelLifetime;
        };
        var retained = RetainedTextAssets{ .pipeline = pipeline.* };
        // Freeze pure-text selection while the asset lease protects metadata.
        // Future cold suppliers may reclaim an unused visual tower entirely.
        if (sameTextAssetSession(text_source, pipeline.session)) retained.pipeline.vision_session = null;
        for (sessions) |session| if (session) |actual| {
            const model = actual.model_lifetime.?;
            var duplicate = false;
            for (retained.models[0..retained.count]) |prior| if (prior == model) {
                duplicate = true;
                break;
            };
            if (!duplicate) {
                retained.models[retained.count] = model.retain();
                retained.count += 1;
            }
        };
        return retained;
    }

    fn sameTextAssetSession(a: backends.Session, b: backends.Session) bool {
        return a.ptr == b.ptr and a.vtable == b.vtable and a.model_lifetime == b.model_lifetime;
    }
    fn sameOptionalTextAssetSession(a: ?backends.Session, b: ?backends.Session) bool {
        if (a) |first| return if (b) |second| sameTextAssetSession(first, second) else false;
        return b == null;
    }

    pub fn embeddingPipelineLocked(self: *LoadedModel, allocator: std.mem.Allocator) EmbeddingPipeline {
        const tok = self.getTokenizer();
        const contract = if (self.session.model_contract.resolved) self.session.model_contract else @import("../models/session_contract.zig").resolve(self.session.model_contract, &self.manifest, self.session.backend());
        const semantics = contract.embedding.?;
        var pipeline = EmbeddingPipeline.init(allocator, self.session, tok, .{
            .batch_size = if (self.manifest.memorilla_profile != null) 4 else 32,
            .max_length = semantics.max_length,
            .reject_truncation = semantics.reject_truncation,
            .normalize = semantics.normalize,
            .pooling = switch (semantics.pooling) {
                .mean => .mean,
                .cls => .cls,
                .max => .max,
                .last => .last,
            },
            .text_prefix = semantics.document_prefix,
            .trim_padding_to_batch_max = contract.padding == .batch_max,
            .resident_qwen3_embedding = semantics.family == .last_token_decoder,
            .resident_text_encoder = contract.resident_text_embeddings,
            .resident_embedding_gemma2 = semantics.family == .gemma2 and self.session.backend() == .cuda,
            .allow_image = semantics.image,
            .allow_video = semantics.video,
            .allow_audio = semantics.audio,
            .strict_max_length = semantics.reject_truncation,
            .preprocess_io = self.executor_io,
            // Last-token pooling reads the EOS position; guarantee exactly
            // one trailing EOS regardless of tokenizer.json snapshot age.
            .ensure_trailing_eos_id = self.manifest.embeddingTrailingEosId(tok.specialTokens().sep_id),
        });
        if (usesClipImagePreprocessProfile(&self.manifest)) {
            pipeline.config.image_preprocess_profile = .clip;
        }
        if (session_factory.getClipConfig(self.session)) |cfg| {
            pipeline.config.image_size = cfg.image_size;
            if (cfg.family == .clip) pipeline.config.image_preprocess_profile = .clip;
        }
        self.bindEmbeddingPipelineAssetsLocked(&pipeline);
        pipeline.resident_projection_stats = &self.resident_projection_stats;
        pipeline.execution_lock = self.embeddingExecutionLock();
        pipeline.execution_lane = if (self.manifest.embedding_style == .embedding_gemma2) &self.embedding_execution_lane else null;
        return pipeline;
    }

    /// Refresh borrowed optional-session handles after a phased admission.
    /// Callers hold embedding_session_lock while rebinding and retain an
    /// embedding asset lease for the pipeline's full use.
    pub fn bindEmbeddingPipelineAssetsLocked(self: *LoadedModel, pipeline: *EmbeddingPipeline) void {
        if (session_factory.getClipConfig(self.session) == null) {
            if (self.vision_session) |vs| {
                if (session_factory.getClipConfig(vs)) |cfg| {
                    pipeline.config.image_size = cfg.image_size;
                    if (cfg.family == .clip) pipeline.config.image_preprocess_profile = .clip;
                }
            }
        }
        pipeline.vision_session = self.vision_session;
        pipeline.audio_session = self.audio_session;
        pipeline.text_projection = self.text_projection;
        pipeline.visual_projection = self.visual_projection;
        pipeline.audio_projection = self.audio_projection;
    }

    pub fn embeddingExecutionLock(self: *LoadedModel) ?*std.atomic.Mutex {
        return self.targetInferenceExecutionMutex();
    }

    pub fn targetInferenceExecutionMutex(self: *LoadedModel) ?*std.atomic.Mutex {
        return targetInferenceExecutionMutexForBackend(self.session.backend(), self.session.execution_gate orelse return null);
    }

    pub fn rerankingPipeline(self: *LoadedModel, allocator: std.mem.Allocator) RerankingPipeline {
        const tok = self.getTokenizer();
        const is_qwen3_generative_reranker = self.manifest.isQwen3GenerativeReranker();
        var pipeline = RerankingPipeline.init(allocator, self.session, tok, .{
            .max_length = if (is_qwen3_generative_reranker)
                @min(self.manifest.maxTextSequenceLength(), qwen3vl_reranker.default_max_length)
            else
                self.manifest.maxTextSequenceLength(),
            .mode = if (is_qwen3_generative_reranker)
                ScoringMode.generative_yes_no
            else if (self.manifest.hasCapability("late_interaction") or
                self.manifest.hasCapability("colbert") or
                self.manifest.hasCapability("colqwen") or
                self.manifest.hasCapability("multimodal_late_interaction"))
                ScoringMode.late_interaction
            else
                ScoringMode.cross_encoder,
            .single_text_encoding = if (is_qwen3_generative_reranker or self.manifest.prefersGenerationEncodingForLateInteraction()) .generation else .encoder,
            .generative_prompt_profile = if (self.manifest.isQwen3TextReranker()) .qwen3_text else .qwen3_vl,
            .add_bos_token = self.manifest.add_bos_token,
            .distributed = runtime.distributed.configFromEnv(),
        });
        pipeline.execution_lock = self.targetInferenceExecutionMutex();
        return pipeline;
    }

    pub fn classificationPipeline(self: *LoadedModel, allocator: std.mem.Allocator, config: ClassificationConfig) ClassificationPipeline {
        const tok = self.getTokenizer();
        var effective = config;
        effective.max_length = @min(effective.max_length, self.manifest.maxTextSequenceLength());
        effective.distributed = runtime.distributed.configFromEnv();
        return ClassificationPipeline.init(allocator, self.session, tok, effective);
    }

    pub fn nerPipeline(self: *LoadedModel, allocator: std.mem.Allocator) NerPipeline {
        const tok = self.getTokenizer();
        // Cast id2label from ?[][]const u8 to ?[]const []const u8
        const id2label: ?[]const []const u8 = if (self.manifest.id2label) |labels| labels else null;
        return NerPipeline.init(allocator, self.session, tok, .{
            .max_length = self.manifest.maxTextSequenceLength(),
            .id2label = id2label,
            .distributed = runtime.distributed.configFromEnv(),
        });
    }

    pub fn isGlinerModel(self: *LoadedModel) bool {
        return self.manifest.gliner_model_type.len > 0;
    }

    pub fn supportsClassification(self: *LoadedModel) bool {
        if (self.manifest.native_arch_hint == .nemotron3_diarization) return false;
        if (self.manifest.gliner_specialty_profile) |profile| return profile == .gliguard;
        return model_caps.modelSupportsCapability(
            @tagName(self.manifest.model_type),
            self.manifest.gliner_model_type,
            self.manifest.capabilities,
            "classification",
        );
    }

    pub fn supportsExtraction(self: *LoadedModel) bool {
        if (self.manifest.gliner_specialty_profile) |profile| return profile == .pii;
        return model_caps.modelSupportsCapability(
            @tagName(self.manifest.model_type),
            self.manifest.gliner_model_type,
            self.manifest.capabilities,
            "extraction",
        );
    }

    pub fn supportsRelationExtraction(self: *LoadedModel) bool {
        if (self.manifest.gliner_specialty_profile != null) return false;
        return model_caps.modelSupportsCapability(
            @tagName(self.manifest.model_type),
            self.manifest.gliner_model_type,
            self.manifest.capabilities,
            "relations",
        );
    }

    pub fn glinerPipeline(self: *LoadedModel, allocator: std.mem.Allocator) GlinerPipeline {
        const tok = self.getTokenizer();
        const batch_policy = session_factory.getGlinerDecideExecutionBatchPolicy(self.session);
        return .{
            .allocator = allocator,
            .session = self.session,
            .tok = tok,
            .execution_lock = self.targetInferenceExecutionMutex(),
            .config = .{
                .decision_batch_size = if (batch_policy) |policy| policy.batch_items else 64,
                .decision_batch_tokens = if (batch_policy) |policy| policy.padded_batch_tokens else 16384,
                .decision_reuse_batch_padding = if (batch_policy) |policy| policy.reuse_batch_padding else false,
                .max_width = self.manifest.gliner_max_width,
                .max_length = if (self.manifest.gliner_architecture == .span and
                    self.manifest.gliner_span_encoder_family == .modern_bert and
                    self.session.backend() == .cuda)
                    if (session_factory.getGlinerDecisionIdentity(self.session)) |identity|
                        @min(self.manifest.max_position_embeddings, @import("gliner_decide_qualification.zig").decisionSequenceLimit(identity, .cuda) orelse 512)
                    else |_|
                        @min(self.manifest.max_position_embeddings, 512)
                else
                    self.manifest.max_position_embeddings,
                .threshold = self.manifest.gliner_threshold,
                .flat_ner = self.manifest.gliner_flat_ner,
                .default_labels = self.manifest.gliner_default_labels,
                .relation_labels = self.manifest.gliner_relation_labels,
                .relation_threshold = self.manifest.gliner_relation_threshold,
                .model_type = self.manifest.gliner_model_type,
                .capabilities = self.manifest.capabilities,
                .classification_head = switch (self.manifest.gliner_classification_head) {
                    .none => .none,
                    .label_marker_mlp => .label_marker_mlp,
                },
                .token_p = self.manifest.gliner_token_p,
                .token_c = self.manifest.gliner_token_c,
                .token_l = self.manifest.gliner_token_l,
                .token_e = self.manifest.gliner_token_e,
                .token_r = self.manifest.gliner_token_r,
                .token_sep_struct = self.manifest.gliner_token_sep_struct,
                .token_sep_text = self.manifest.gliner_token_sep_text,
                .distributed = runtime.distributed.configFromEnv(),
            },
        };
    }

    pub fn getCleanupHead(self: *LoadedModel) !?*const cleanup_model_mod.CleanupHead {
        if (self.cleanup_head_loaded) return self.cleanup_head;

        var loaded = (try cleanup_model_mod.loadHeadIfPresent(self.allocator, self.model_dir)) orelse {
            self.cleanup_head_loaded = true;
            return null;
        };
        errdefer loaded.deinit();
        const head = try self.allocator.create(cleanup_model_mod.CleanupHead);
        head.* = loaded;
        self.cleanup_head = head;
        self.cleanup_head_loaded = true;
        return head;
    }

    /// The model's open projector file, opened on first use. Null when the
    /// manifest has no GGUF projector.
    pub fn ensureProjectorStore(self: *LoadedModel) !?*gemma4_projector.ProjectorStore {
        return self.ensureProjectorStoreWithControl(null);
    }

    pub fn ensureProjectorStoreWithControl(self: *LoadedModel, control: ?InferenceExecutionControl) !?*gemma4_projector.ProjectorStore {
        try self.checkOwnerSelection(control);
        if (control) |active| try active.check();
        if (session_factory.getSessionProjector(self.session) != null) return null;
        const path = self.manifest.gguf_projector_path orelse return null;
        platform.sync.lockYielding(&self.projector_store_mutex);
        defer self.projector_store_mutex.unlock();
        if (self.projector_store) |store| return store;
        const io = self.publicationIo(control);
        var proof = try ComponentConstruction.init(self.allocator, io, .{ .path = self.model_dir, .publication = self.managed_publication }, control, null);
        defer proof.deinit();
        const physical = try proof.artifacts().constructionPath(path);
        defer self.allocator.free(physical);
        try proof.artifacts().verifyPath(physical);
        const source = if (self.session.backend() == .metal and @import("../execution/gemma4_native_plan.zig").metalResidentProjectorEnabled(session_factory.getGptConfig(self.session)))
            session_factory.getAuxiliaryProjectorStore(self.session)
        else
            null;
        const store = if (source != null and std.mem.eql(u8, source.?.path orelse "", physical))
            try gemma4_projector.ProjectorStore.borrow(self.allocator, physical, source.?)
        else
            try gemma4_projector.ProjectorStore.open(self.allocator, physical);
        errdefer store.close();
        store.provider_slot_sources = store.owns_gguf and self.session.backend() == .metal and
            @import("../execution/gemma4_native_plan.zig").metalProjectorProviderSlots(session_factory.getGptConfig(self.session));
        try proof.finish();
        self.projector_store = store;
        return store;
    }

    pub fn deinit(self: *LoadedModel) void {
        std.debug.assert(self.native_reader_stream.context == null and self.native_reader_stream.users == 0);
        if (self.embedding_prototype_cache) |cache| self.allocator.destroy(cache);
        if (self.embedding_prototype_cache_lease) |*lease| lease.release();
        if (self.projector_store) |store| {
            store.close();
            self.projector_store = null;
        }
        // Cache destruction may enter a driver before Session.close. Protect
        // every retained component first, without borrowing request controls.
        const sessions = [_]?backends.Session{ self.session, self.vision_session, self.audio_session, self.text_projection, self.visual_projection, self.audio_projection };
        const session_leases = [_]*?runtime.tier.memory.AdmissionLease{ &self.resource_lease, &self.vision_resource_lease, &self.audio_resource_lease, &self.text_projection_resource_lease, &self.visual_projection_resource_lease, &self.audio_projection_resource_lease };
        var close_scopes: [sessions.len]backends.Session.CloseScope = @splat(.{});
        var aggregate_lifetimes: [sessions.len]?*backends.Session.ModelLifetime = @splat(null);
        for (sessions, 0..) |session, index| {
            if (session) |component| {
                close_scopes[index] = component.beginClose();
                // Model reservations also cover dependent shared state below.
                // Quiesce now; keep weights and admission through its cleanup.
                if (component.model_lifetime) |lifetime| aggregate_lifetimes[index] = lifetime.retain();
            }
        }
        if (self.memorilla_pooled_cache) |cache| self.allocator.destroy(cache);
        if (self.memorilla_pooled_cache_lease) |*lease| lease.release();
        self.memorilla_reader_cache.deinit();
        self.memorilla_research_reader_cache.deinit();
        self.memorilla_span_head_device_cache.deinit();
        self.memorilla_adapter_cache.deinit();
        self.native_generation_graph_cache.deinit();
        self.prompt_prefix_cache.deinit();
        for (sessions, session_leases) |session, lease| {
            if (session) |component| {
                if (component.model_lifetime != null) component.closeRetainingResources(lease) else component.close();
            }
        }
        if (self.kernel_jit_profile_bundle) |*bundle| bundle.deinit();
        if (self.vision_resource_lease) |*lease| lease.release();
        if (self.audio_resource_lease) |*lease| lease.release();
        if (self.text_projection_resource_lease) |*lease| lease.release();
        if (self.visual_projection_resource_lease) |*lease| lease.release();
        if (self.audio_projection_resource_lease) |*lease| lease.release();
        if (self.whisper_prompt_cache) |*cache| cache.deinit();
        if (self.whisper_prompt_admission) |*lease| lease.release();
        if (self.shared_moe_cache) |cache| cache.releaseOwned();
        if (self.shared_prefetch) |state| {
            state.deinit();
            self.allocator.destroy(state);
        }
        if (self.native_generate_coordinator) |coordinator| {
            coordinator.deinit();
            self.allocator.destroy(coordinator);
        }
        if (self.cleanup_head) |head| {
            head.deinit();
            self.allocator.destroy(head);
        }
        // All session/cache/prefetch driver cleanup has returned. End protection
        // before unrelated host tokenizer/template destruction: large vocabularies
        // under Debug allocation tracking can otherwise trigger a false restart.
        for (aggregate_lifetimes) |lifetime| if (lifetime) |owner| owner.release();
        for (&close_scopes) |*scope| scope.deinit();
        if (self.hf_tok) |ht| ht.deinitSelf();
        if (self.sp_tok) |sp| {
            sp.deinit();
            self.allocator.destroy(sp);
        }
        if (self.tokenizer_resource_lease) |*lease| lease.release();
        if (self.chat_tmpl) |ct| {
            var ct_mut = @constCast(ct);
            ct_mut.deinit();
            self.allocator.destroy(ct_mut);
        }
        if (self.resource_lease) |*lease| lease.release();
        // An unadopted source fence outlives provider/worker teardown, while
        // its root still borrows this runtime's own live pathname.
        self.discardPrimaryConstruction();
        self.manifest.deinit();
        self.allocator.free(self.model_dir);
    }
};

pub fn targetInferenceExecutionMutexForBackend(
    backend: backends.BackendType,
    model_mutex: *std.atomic.Mutex,
) ?*std.atomic.Mutex {
    return switch (backend) {
        .metal, .cuda => model_mutex,
        else => null,
    };
}

pub fn usesClipImagePreprocessProfile(manifest: *const manifest_mod.ModelManifest) bool {
    return std.mem.eql(u8, manifest.config_model_arch, "clip") or
        std.mem.eql(u8, manifest.config_model_arch, "clipclap") or
        manifest.isClipclapGgufBundle();
}

test "loaded runtime cleanup head publication unwinds every allocation failure" {
    const a = std.testing.allocator;
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    try temp.dir.writeFile(std.testing.io, .{ .sub_path = cleanup_model_mod.head_file_name, .data = "{\"feature_dim\":2,\"embedding_dim\":1,\"context_window\":3,\"validity_weight\":[1,2],\"validity_bias\":0,\"representative_weight\":[3,4],\"representative_bias\":0,\"embedding_proj\":[5,6]}" });
    const directory = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", temp.sub_path[0..] });
    defer a.free(directory);
    const Case = struct {
        fn run(allocator: std.mem.Allocator, path: []const u8) !void {
            var model: LoadedModel = undefined;
            model.allocator = allocator;
            model.model_dir = path;
            model.cleanup_head_loaded = false;
            model.cleanup_head = null;
            defer if (model.cleanup_head) |head| {
                head.deinit();
                allocator.destroy(head);
            };
            const head = (try model.getCleanupHead()) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqualSlices(f32, &.{ 5, 6 }, head.embedding_proj);
            try std.testing.expectEqual(head, (try model.getCleanupHead()).?);
        }
    };
    try std.testing.checkAllAllocationFailures(a, Case.run, .{directory});
}

pub fn resolutionModelRevision(a: std.mem.Allocator, io: std.Io, manifest: manifest_mod.ModelManifest) ![32]u8 {
    return resolutionModelRevisionWithControl(a, io, manifest, .{});
}

pub fn resolutionModelRevisionWithControl(a: std.mem.Allocator, io: std.Io, manifest: manifest_mod.ModelManifest, control: InferenceExecutionControl) ![32]u8 {
    try control.check();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const alloc = arena.allocator();
    var paths: std.ArrayList([]const u8) = .empty;
    inline for (@typeInfo(manifest_mod.ModelManifest).@"struct".field_names) |field| {
        if (comptime std.mem.endsWith(u8, field, "_path") and @TypeOf(@field(manifest, field)) == ?[]const u8) {
            if (@field(manifest, field)) |path| try paths.append(alloc, path);
        }
    }
    if (manifest.memorilla_profile) |profile| if (@import("../models/memorilla_qualification.zig").isResearch(profile)) {
        // The research encoder's source lock lives next to its shards; the
        // identity must move with it like with any other dependency.
        const root = manifest.source_root orelse return error.UnsupportedMemorillaArtifact;
        try paths.append(alloc, try std.fs.path.join(alloc, &.{ root, @import("../models/memorilla_qualification.zig").research_lock_file }));
    };
    if (manifest.safetensors_index_path) |path| {
        const raw = try @import("../util/c_file.zig").readFileWithControl(alloc, io, path, control);
        const index = try std.json.parseFromSliceLeaky(std.json.Value, alloc, raw, .{});
        if (index == .object) if (index.object.get("weight_map")) |weights| {
            if (weights != .object) return error.InvalidModelLayout;
            var seen: std.StringHashMapUnmanaged(void) = .empty;
            for (weights.object.values()) |file| {
                try control.check();
                if (file != .string) return error.InvalidModelLayout;
                const slot = try seen.getOrPut(alloc, file.string);
                if (!slot.found_existing) try paths.append(alloc, try std.fs.path.join(alloc, &.{ std.fs.path.dirname(path).?, file.string }));
            }
        };
    }
    var external: std.ArrayList([]const u8) = .empty;
    var inspected_primary = false;
    for (paths.items) |path| {
        try control.check();
        const primary = (manifest.onnx_path != null and std.mem.eql(u8, path, manifest.onnx_path.?)) or
            (manifest.onnx_logical_path != null and std.mem.eql(u8, path, manifest.onnx_logical_path.?));
        if (primary and inspected_primary) continue;
        if (!primary and !std.mem.endsWith(u8, path, ".onnx")) continue;
        const base = if (primary and manifest.onnx_logical_path != null) std.fs.path.dirname(manifest.onnx_logical_path.?) else null;
        var artifacts = try backends.imported_onnx_session.inspectArtifactSetWithControl(alloc, if (primary) manifest.onnx_path.? else path, base, null, control);
        defer artifacts.deinit();
        if (primary) inspected_primary = true;
        for (artifacts.external_paths) |tensor_path| try external.append(alloc, try alloc.dupe(u8, tensor_path));
    }
    try paths.appendSlice(alloc, external.items);
    return memorillaModelIdentity(try componentDependencySignatureWithControl(io, paths.items, control), manifest.memorilla_profile);
}

fn memorillaModelIdentity(base: [32]u8, profile: ?@import("../models/memorilla_qualification.zig").Profile) [32]u8 {
    const selected = profile orelse return base;
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly.memorilla.model-identity.v1\x00");
    hash.update(&base);
    hash.update(@tagName(selected));
    hash.update("\x00");
    const qualified = @import("../models/memorilla_qualification.zig");
    // The research lock is a directory artifact: resolutionModelRevision adds
    // it to the hashed dependency paths, so `base` already carries its bytes.
    if (qualified.isResearch(selected)) hash.update("research-lock-in-directory") else hash.update(qualified.lock_bytes);
    return hash.finalResult();
}

test "Memorilla model identity binds execution profile while preserving legacy identities" {
    const base: [32]u8 = @splat(42);
    try std.testing.expectEqualSlices(u8, &base, &memorillaModelIdentity(base, null));
    const encoder = memorillaModelIdentity(base, .qwen3_encoder_f32_v1);
    const decoder = memorillaModelIdentity(base, .qwen3_decoder_f32_kv_f32_v1);
    const research = memorillaModelIdentity(base, .qwen3_encoder_lora_research_f32_v1);
    try std.testing.expect(!std.mem.eql(u8, &base, &encoder));
    try std.testing.expect(!std.mem.eql(u8, &encoder, &decoder));
    try std.testing.expect(!std.mem.eql(u8, &encoder, &research));
    try std.testing.expect(!std.mem.eql(u8, &decoder, &research));
    try std.testing.expectEqualSlices(u8, &encoder, &memorillaModelIdentity(base, .qwen3_encoder_f32_v1));
}

const eg2_identity = @import("embedding_gemma2_identity.zig");
const encoder_decoder = @import("../pipelines/encoder_decoder.zig");
const florence_arch = @import("../architectures/florence.zig");

pub const Assets = struct {
    /// Prepared null is an actual producer outcome, distinct from raw loading.
    whisper_prompt: union(enum) {
        unprepared,
        prepared: ?ManagedWhisperPrompt,
    } = .unprepared,
    manifest: manifest_mod.ModelManifest,
    hf_tok: ?*hf_tokenizer.HfTokenizer,
    sp_tok: ?*sentencepiece.Processor,
    session: session_loader.ManagedSession,
    session_manager: *backends.SessionManager,
    host: Host,
    model_dir: []const u8,
    preparation_io: ?std.Io,
    executor_io: ?std.Io,
    resolution_revision: [32]u8,
    resolution_file_revision: [32]u8,
    native_kv_asset_generation: ?[32]u8,
    tokenizer_type: manifest_mod.TokenizerType,
    gliner_span_tokenizer_digest: ?@import("gliner_decide_qualification.zig").Digest = null,
    memorilla_artifact_generation: ?[32]u8 = null,
    embedding_signature: ?[32]u8,
    tokenizer_resource_lease: ?runtime.tier.memory.AdmissionLease,
    kernel_jit_profile_bundle: ?kernel_jit_profile_output.LoadedProfileBundle,

    fn deinit(self: *Assets, allocator: std.mem.Allocator) void {
        self.session.deinit();
        switch (self.whisper_prompt) {
            .unprepared => {},
            .prepared => |*maybe| if (maybe.*) |*prompt| prompt.deinit(),
        }
        if (self.hf_tok) |tokenizer| tokenizer.deinitSelf();
        if (self.sp_tok) |tokenizer| {
            tokenizer.deinit();
            allocator.destroy(tokenizer);
        }
        if (self.kernel_jit_profile_bundle) |*bundle| bundle.deinit();
        if (self.tokenizer_resource_lease) |*lease| lease.release();
        self.manifest.deinit();
    }
};

test "loaded runtime owned asset construction unwinds model and shared state at every allocation failure" {
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    try writeRuntimeConstructionFixture(temp.dir);
    const directory = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", temp.sub_path[0..] });
    defer a.free(directory);
    const Case = struct {
        fn run(allocator: std.mem.Allocator, path: []const u8, prompt_mode: enum { raw, absent, cached }) !void {
            // Backend/artifact construction has independent failure coverage.
            // Keep its process/IO warmup outside this runtime allocator sweep.
            const source_allocator = std.testing.allocator;
            var manifest = try manifest_mod.loadFromDir(source_allocator, path);
            var manifest_owned = true;
            defer if (manifest_owned) manifest.deinit();
            var session = try session_factory.createNativeSession(source_allocator, path);
            var session_owned = true;
            defer if (session_owned) session.close();
            const revision = try resolutionModelRevision(source_allocator, std.testing.io, manifest);
            const domain = try @import("../runtime/tier/admission_domain.zig").Domain.create();
            defer domain.release();
            var prompt: ?ManagedWhisperPrompt = null;
            defer if (prompt) |*value| value.deinit();
            if (prompt_mode == .cached) {
                var tokenizer = try hf_tokenizer.HfTokenizer.loadFromBytes(source_allocator,
                    \\{"version":"1.0","added_tokens":[{"id":0,"content":"<unk>"},{"id":10,"content":"<|en|>"},{"id":12,"content":"<|transcribe|>"},{"id":13,"content":"<|notimestamps|>"}],"model":{"type":"BPE","vocab":{"<unk>":0,"<|en|>":10,"<|transcribe|>":12,"<|notimestamps|>":13},"merges":[]}}
                );
                defer tokenizer.deinitSelf();
                var cache = try whisper_prompt.PromptCache.initFromBytes(allocator, null, null, tokenizer.tokenizer());
                errdefer cache.deinit();
                const lease = try domain.controller.tryAcquire(.cpu, .{}, .{ .host_weight_bytes = 4096 }, false);
                prompt = .{ .cache = cache, .admission = lease };
            }
            var sessions = backends.SessionManager.init(source_allocator);
            const assets = Assets{
                .whisper_prompt = if (prompt_mode == .raw) .unprepared else .{ .prepared = prompt },
                .manifest = manifest,
                .hf_tok = null,
                .sp_tok = null,
                .session = .{ .session = session },
                .session_manager = &sessions,
                .host = Host.unmanaged(),
                .model_dir = path,
                .preparation_io = std.testing.io,
                .executor_io = std.testing.io,
                .resolution_revision = revision,
                .resolution_file_revision = revision,
                .native_kv_asset_generation = null,
                .tokenizer_type = .huggingface,
                .embedding_signature = null,
                .tokenizer_resource_lease = null,
                .kernel_jit_profile_bundle = null,
            };
            prompt = null;
            manifest_owned = false;
            session_owned = false;
            const model = try Runtime.fromOwnedAssets(allocator, assets, null);
            defer allocator.destroy(model);
            var model_live = true;
            defer if (model_live) model.deinit();
            try std.testing.expectEqual(prompt_mode == .cached, model.whisper_prompt_cache != null);
            try std.testing.expectEqual(@as(usize, if (prompt_mode == .cached) 4096 else 0), domain.controller.snapshot().host_weight_bytes);
            try std.testing.expect(model.shared_prefetch != null);
            try std.testing.expect(model.native_generate_coordinator != null);
            try std.testing.expectEqual(&model.session.model_lifetime.?.execution_gate, model.session.execution_gate.?);
            try std.testing.expectEqual(&model.session.model_lifetime.?.cohort_scheduler, model.session.cohort_scheduler.?);
            model.deinit();
            model_live = false;
            try std.testing.expectEqualDeep(runtime.tier.memory.AdmissionAmounts{}, domain.controller.snapshot());
        }
    };
    inline for (.{ .raw, .absent, .cached }) |mode| {
        // Keep every Runtime failpoint independent of backing resize/remap
        // placement; source construction still uses its original allocator.
        try platform.allocator.checkAllAllocationFailures(a, Case.run, .{ directory, mode });
    }
}

pub fn modelIdentity(a: std.mem.Allocator, io: std.Io, model_dir: []const u8, manifest: manifest_mod.ModelManifest) ![32]u8 {
    return modelIdentityWithArtifacts(a, io, model_dir, manifest, null, .{});
}

/// The resource domain supplies admission; all model preparation and backend
/// selection is owned here. Registry publication is a separate operation.
pub const TokenizerAdmission = struct {
    context: *anyopaque,
    reserve_fn: *const fn (*anyopaque, @import("load_plan.zig").ModelLoadAdmissionPlan, runtime.tier.memory.Residency, ?*runtime.tier.memory.AdmissionFailure) anyerror!?runtime.tier.memory.AdmissionLease,
    fn reserve(self: TokenizerAdmission, plan: @import("load_plan.zig").ModelLoadAdmissionPlan) !?runtime.tier.memory.AdmissionLease {
        return self.reserveScoped(plan, .{}, null);
    }
    fn reserveScoped(self: TokenizerAdmission, plan: @import("load_plan.zig").ModelLoadAdmissionPlan, required: runtime.tier.memory.Residency, control: ?InferenceExecutionControl) !?runtime.tier.memory.AdmissionLease {
        return self.reserve_fn(self.context, plan, required, if (control) |active| active.admission_failure else null);
    }
};
pub const PrimaryPreparation = struct {
    host: Host,
    component_sessions: *backends.SessionManager,
    executor_io: ?std.Io,
    serving_policy: ?@import("compatibility.zig").Policy = null,
    tokenizer_options: @import("tokenizer_loader.zig").Options = .{},
    tokenizer_admission: ?TokenizerAdmission = null,
};

/// A synchronous model load consumes its own runtime snapshot. Borrowed backend
/// preference/profile slices never escape into the published model owner.
/// Direct consumers adopt immediately; manager publication keeps the same
/// source fence through prewarm and its final cancellation/publication checks.
pub fn loadPrimary(allocator: std.mem.Allocator, model_dir: []const u8, source_sessions: *const backends.SessionManager, preparation: PrimaryPreparation, control: ?InferenceExecutionControl) !*Runtime {
    const model = try preparePrimary(allocator, model_dir, source_sessions, preparation, control);
    errdefer {
        model.deinit();
        allocator.destroy(model);
    }
    try model.finishPrimaryConstruction();
    return model;
}

pub fn preparePrimary(allocator: std.mem.Allocator, model_dir: []const u8, source_sessions: *const backends.SessionManager, preparation: PrimaryPreparation, control: ?InferenceExecutionControl) !*Runtime {
    var session_snapshot = source_sessions.*;
    const sm = &session_snapshot;

    if (control) |active| try active.update(.loading_model, 0, 4);

    const io = sm.io orelse std.Options.debug_io;
    var publication_lease = try @import("../registry/publication_lease.zig").Lease.shared(allocator, io, model_dir);
    var publication_owned = true;
    defer if (publication_owned) publication_lease.deinit(io);
    const managed_publication = try managed_receipt.publicationGeneration(allocator, io, model_dir);
    // Load manifest
    var man = try manifest_mod.loadFromDir(allocator, model_dir);
    var man_owned = true;
    errdefer if (man_owned) man.deinit();
    if (!std.meta.eql(managed_publication, man.managed_publication)) return error.ModelArtifactsChanging;
    if (control) |active| try active.update(.loading_model, 1, 4);
    var policy_backend_scratch: [7]backends.BackendType = undefined;
    if (preparation.serving_policy) |policy| {
        sm.preferred_backends = try @import("backend_compatibility.zig").policyAllowedBackends(
            allocator,
            &policy_backend_scratch,
            model_dir,
            &man,
            sm.preferred_backends,
            policy,
        );
    }
    if (man.hasIncompleteGlinerBundle()) return error.IncompleteGlinerBundle;
    if (man.hasIncompleteColqwenBundle()) return error.IncompleteColqwenBundle;
    if (man.hasIncompleteClipclapGgufBundle()) return error.IncompleteClipclapGgufBundle;
    if (man.hasIncompleteFlorence2GgufBundle()) return error.IncompleteFlorence2Bundle;
    var eg2_backends: [4]backends.BackendType = undefined;
    if (man.embedding_style == .embedding_gemma2) {
        var count: usize = 0;
        for (sm.preferred_backends) |backend| {
            if (backend != .native and backend != .metal and backend != .cuda and backend != .pjrt) continue;
            var duplicate = false;
            for (eg2_backends[0..count]) |existing| if (existing == backend) {
                duplicate = true;
            };
            if (!duplicate) {
                eg2_backends[count] = backend;
                count += 1;
            }
        }
        if (count == 0) return error.UnsupportedEmbeddingGemma2Backend;
        sm.preferred_backends = eg2_backends[0..count];
    }

    // Record before tokenizer and weight loading. Errors disable only the
    // optional portable-KV route; ordinary inference remains available.
    const native_kv_asset_generation: ?[32]u8 = native_generation: {
        if (!man.usesGgufWeights()) break :native_generation null;
        var files = NativeKvFiles.init(allocator, model_dir, man) catch break :native_generation null;
        defer files.deinit();
        break :native_generation native_kv_identity.fileGeneration(std.Io.Dir.cwd(), sm.io orelse std.Options.debug_io, &files.entries) catch null;
    };
    var tokenizer_artifacts = try PublishedArtifacts.init(allocator, io, model_dir, .{ .publication = managed_publication });
    var artifacts_owned = true;
    defer if (artifacts_owned) tokenizer_artifacts.deinit();
    const resolution_file_revision = try resolutionModelRevisionWithControl(allocator, sm.io orelse std.Options.debug_io, man, control orelse .{});
    const resolution_revision = try modelIdentityWithArtifacts(allocator, io, model_dir, man, &tokenizer_artifacts, control orelse .{});
    const memorilla_artifact_generation: ?[32]u8 = if (man.memorilla_profile) |profile|
        try @import("../models/memorilla_qualification.zig").artifactGeneration(allocator, io, model_dir, profile, control orelse .{})
    else
        null;
    const embedding_signature: ?[32]u8 = if (man.embedding_style == .embedding_gemma2)
        try eg2_identity.signature(allocator, sm.io orelse std.Options.debug_io, model_dir, man.safetensors_path orelse return error.UnsupportedEmbeddingGemma2Weights)
    else
        null;

    var qualified_profile_bundle: ?kernel_jit_profile_output.LoadedProfileBundle =
        if (sm.kernel_jit.qualified_profile_path) |path|
            try kernel_jit_profile_output.loadQualifiedProfileBundleIfPresent(
                allocator,
                sm.io orelse std.Options.debug_io,
                path,
            )
        else
            null;
    errdefer if (qualified_profile_bundle) |*bundle| bundle.deinit();
    if (qualified_profile_bundle) |*bundle| {
        sm.kernel_jit.qualified_profile_path = bundle.kernelJitBundle().primary;
        if (!sm.kernel_jit.mode.failClosed() and !bundle.hasQualifiedKernels(.primary)) {
            std.log.warn("kernel JIT profile bundle primary has no qualified winner; using bundled kernels", .{});
            sm.kernel_jit.qualified_profile_path = null;
            sm.kernel_jit.mode = .off;
        }
    }

    // Load tokenizer
    var hf_tok: ?*hf_tokenizer.HfTokenizer = null;
    var sp_tok: ?*sentencepiece.Processor = null;
    var gliner_span_tokenizer_digest: ?@import("gliner_decide_qualification.zig").Digest = null;

    // Audio-only models read no text: the diarizer ships no tokenizer.
    const tokenless = man.native_arch_hint == .nemotron3_diarization;
    const tokenizer_type: manifest_mod.TokenizerType = if (tokenless) .huggingface else try tokenizer_loader.tokenizerKindWithArtifacts(man, &tokenizer_artifacts, tokenizer_loader.tokenizerGemmaCompat(man, model_dir));
    const tokenizer_admission_plan: ?@import("load_plan.zig").ModelLoadAdmissionPlan = if (!tokenless and preparation.host.session_loading.admission_enabled)
        try @import("load_plan.zig").tokenizerLoadAdmissionPlanWithArtifacts(
            allocator,
            model_dir,
            &man,
            tokenizer_type,
            &tokenizer_artifacts,
        )
    else
        null;
    var tokenizer_resource_lease = if (tokenizer_admission_plan) |plan|
        try (preparation.tokenizer_admission orelse return error.MissingTokenizerAdmissionService).reserve(plan)
    else
        null;
    errdefer if (tokenizer_resource_lease) |*lease| lease.release();
    // Register these after the lease cleanup so LIFO unwinding frees the
    // admitted memory before making its capacity visible to another load.
    errdefer if (hf_tok) |ht| ht.deinitSelf();
    errdefer if (sp_tok) |sp| {
        sp.deinit();
        allocator.destroy(sp);
    };

    if (control) |active| try active.check();
    if (!tokenless) {
        const parsed_tokenizer = try tokenizer_loader.loadSelected(allocator, model_dir, &man, tokenizer_type, .{
            .artifacts = &tokenizer_artifacts,
            .cache = preparation.tokenizer_options.cache,
            .parallel = preparation.tokenizer_options.parallel,
        });
        hf_tok = parsed_tokenizer.hf;
        sp_tok = parsed_tokenizer.sp;
        gliner_span_tokenizer_digest = parsed_tokenizer.decision_digest;
    }
    if (control) |active| try active.update(.loading_model, 2, 4);
    if (tokenizer_resource_lease) |*lease| {
        try lease.retain(tokenizer_admission_plan.?.resident);
    }

    // Plan and reserve resources before the backend begins allocating weights.
    if (control) |active| try active.update(.loading_weights, 0, 1);
    var load_host = preparation.host.session_loading;
    load_host.required_residency = if (tokenizer_resource_lease) |lease| .fromLease(lease) else .{};
    var loaded_session = try session_loader.loadPreferredWithArtifacts(allocator, load_host, sm.preferred_backends, model_dir, man, sm, control, &tokenizer_artifacts);
    defer loaded_session.deinit();
    if (control) |active| try active.update(.loading_model, 3, 4);
    var managed_prompt: ?ManagedWhisperPrompt = if (session_factory.getWhisperConfig(loaded_session.session) != null)
        try loadNativeWhisperPrompt(allocator, preparation.tokenizer_admission, &man, &tokenizer_artifacts, if (hf_tok) |tok| tok.tokenizer() else sp_tok.?.tokenizer(), try (if (loaded_session.resource_lease) |lease| runtime.tier.memory.Residency.fromLease(lease) else runtime.tier.memory.Residency{}).merge(if (tokenizer_resource_lease) |lease| .fromLease(lease) else .{}), control)
    else
        null;
    errdefer if (managed_prompt) |*prompt| prompt.deinit();
    const assets = Assets{
        .whisper_prompt = .{ .prepared = managed_prompt },
        .manifest = man,
        .hf_tok = hf_tok,
        .sp_tok = sp_tok,
        .session = loaded_session.take(),
        .session_manager = preparation.component_sessions,
        .host = preparation.host,
        .model_dir = model_dir,
        .preparation_io = sm.io,
        .executor_io = preparation.executor_io,
        .resolution_revision = resolution_revision,
        .resolution_file_revision = resolution_file_revision,
        .native_kv_asset_generation = native_kv_asset_generation,
        .tokenizer_type = tokenizer_type,
        .gliner_span_tokenizer_digest = gliner_span_tokenizer_digest,
        .memorilla_artifact_generation = memorilla_artifact_generation,
        .embedding_signature = embedding_signature,
        .tokenizer_resource_lease = tokenizer_resource_lease,
        .kernel_jit_profile_bundle = qualified_profile_bundle,
    };
    managed_prompt = null;
    man_owned = false;
    hf_tok = null;
    sp_tok = null;
    tokenizer_resource_lease = null;
    qualified_profile_bundle = null;
    const model = try Runtime.fromOwnedAssets(allocator, assets, control);
    // The pending proof may outlive this caller's path buffer. All other
    // artifact paths already own their storage; rebind its one root borrow.
    tokenizer_artifacts.root = model.model_dir;
    model.pending_primary = .{ .io = io, .publication = publication_lease, .artifacts = tokenizer_artifacts };
    publication_owned = false;
    artifacts_owned = false;
    return model;
}

fn writeRuntimeConstructionFixture(directory: std.Io.Dir) !void {
    try directory.writeFile(std.testing.io, .{ .sub_path = "config.json", .data = "{\"model_type\":\"llama\",\"hidden_size\":4,\"num_hidden_layers\":1,\"num_attention_heads\":1,\"num_key_value_heads\":1,\"intermediate_size\":8,\"vocab_size\":2}" });
    const header = "{\"model.embed_tokens.weight\":{\"dtype\":\"F32\",\"shape\":[2,4],\"data_offsets\":[0,32]}}";
    const padded = comptime std.mem.alignForward(usize, header.len, 8);
    var bytes: [8 + padded + 32]u8 = @splat(' ');
    std.mem.writeInt(u64, bytes[0..8], padded, .little);
    @memcpy(bytes[8..][0..header.len], header);
    const weights = [_]f32{ 1, 2, 3, 4, 5, 6, 7, 8 };
    @memcpy(bytes[8 + padded ..], std.mem.asBytes(&weights));
    try directory.writeFile(std.testing.io, .{ .sub_path = "model.safetensors", .data = &bytes });
    try directory.writeFile(std.testing.io, .{ .sub_path = "tokenizer.json", .data = "{\"model\":{\"type\":\"WordPiece\",\"unk_token\":\"[UNK]\",\"vocab\":{\"[UNK]\":0,\"hello\":1}}}" });
}

test "primary model preparation loads without a serving registry and preserves its runtime snapshot" {
    const a = std.testing.allocator;
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    try writeRuntimeConstructionFixture(temp.dir);
    const directory = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", temp.sub_path[0..] });
    defer a.free(directory);
    var source = backends.SessionManager{ .allocator = a, .preferred_backends = &.{.native} };
    const original = source;
    const model = try loadPrimary(a, directory, &source, .{ .host = Host.unmanaged(), .component_sessions = &source, .executor_io = std.testing.io }, null);
    var model_storage_live = true;
    defer if (model_storage_live) a.destroy(model);
    var model_live = true;
    defer if (model_live) model.deinit();
    try std.testing.expectEqual(backends.BackendType.native, model.session.backend());
    try std.testing.expectEqual(&model.session.model_lifetime.?.execution_gate, model.session.execution_gate.?);
    try std.testing.expectEqual(&model.session.model_lifetime.?.cohort_scheduler, model.session.cohort_scheduler.?);
    try std.testing.expect(model.hf_tok != null);
    const ids = try model.hf_tok.?.tokenizer().encode(a, "hello");
    defer a.free(ids);
    try std.testing.expectEqualSlices(i32, &.{1}, ids);
    try std.testing.expectEqualDeep(original, source);
    const Cancel = struct {
        fn check(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    try std.testing.expectError(error.Cancelled, loadPrimary(a, "/missing-cancelled-model", &source, .{ .host = Host.unmanaged(), .component_sessions = &source, .executor_io = std.testing.io }, .{ .check_fn = Cancel.check }));
    const retained_session = model.session;
    const retained = retained_session.model_lifetime.?.retain();
    defer retained.release();
    const scheduler = retained_session.cohort_scheduler.?;
    const gate = retained_session.execution_gate.?;
    model.deinit();
    model_live = false;
    a.destroy(model);
    model_storage_live = false;
    // The aggregate storage has physically died. The retained Model still
    // owns the complete execution pair through the final leave.
    try std.testing.expectEqual(&retained.cohort_scheduler, scheduler);
    try std.testing.expectEqual(&retained.execution_gate, gate);
    var waiter = @import("../runtime/embedding_scheduler.zig").Scheduler.Waiter{};
    try retained_session.selectReadyCohort(gate, .{}, &waiter);
    defer retained_session.leaveSelectedCohort(&waiter);
    try retained_session.acquireSelectedCohort(.{}, &waiter);
    try std.testing.expect(scheduler.ownsAcquired(&waiter, gate));
    retained_session.releaseSelectedCohortGate(&waiter);
}

test "pending primary proof owns its root through adoption and unadopted rollback" {
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    try writeRuntimeConstructionFixture(temp.dir);
    const directory = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", temp.sub_path[0..] });
    defer a.free(directory);
    var sessions = backends.SessionManager.initWithIo(a, std.testing.io);
    sessions.preferred_backends = &.{.native};
    sessions.native_call_policy = .in_process;
    for ([_]bool{ false, true }) |adopt| {
        const model = prepared: {
            const caller_path = try a.dupe(u8, directory);
            defer a.free(caller_path);
            break :prepared try preparePrimary(a, caller_path, &sessions, .{ .host = Host.unmanaged(), .component_sessions = &sessions, .executor_io = std.testing.io }, null);
        };
        defer a.destroy(model);
        defer model.deinit();
        try std.testing.expect(model.pending_primary != null);
        try std.testing.expectEqual(model.model_dir.ptr, model.pending_primary.?.artifacts.root.ptr);
        if (adopt) {
            try model.finishPrimaryConstruction();
            try std.testing.expect(model.pending_primary == null);
        }
    }
}

pub const ChunkPlanningAssets = struct {
    model_dir: []const u8,
    identity_signature: ?[32]u8 = null,
    allocator: std.mem.Allocator,
    manifest: manifest_mod.ModelManifest,
    hf_tok: ?*hf_tokenizer.HfTokenizer = null,
    sp_tok: ?*sentencepiece.Processor = null,
    lease: ?runtime.tier.memory.AdmissionLease = null,
    revision: [32]u8,
    identity: [64]u8,
    planning: ChunkPlanningSnapshot,
    io: std.Io,
    pub fn tokenizer(self: *@This()) tokenizer_mod.Tokenizer {
        if (self.hf_tok) |tok| return tok.tokenizer();
        return self.sp_tok.?.tokenizer();
    }
    pub fn verify(self: *@This()) !void {
        if (self.manifest.source_root) |root| try self.manifest.verifyBoundRoot(self.io, root);
        if (self.identity_signature) |expected| {
            const actual = try @import("../models/embedding_gemma2_identity.zig").signature(self.allocator, self.io, self.model_dir, self.manifest.safetensors_path.?);
            if (!std.mem.eql(u8, &actual, &expected)) return error.ModelArtifactsChanging;
        }
        var paths: [9][]const u8 = undefined;
        const signature = try componentDependencySignature(self.io, chunkPlanningPaths(self.manifest, &paths));
        if (!std.mem.eql(u8, &signature, &self.planning.signature)) return error.ModelArtifactsChanging;
    }
    pub fn deinit(self: *@This()) void {
        if (self.hf_tok) |tok| tok.deinitSelf();
        if (self.sp_tok) |tok| {
            tok.deinit();
            self.allocator.destroy(tok);
        }
        self.manifest.deinit();
        if (self.lease) |*lease| lease.release();
    }
};

pub fn embeddingPlanningBackend(manager: backends.SessionManager) backends.BackendType {
    if (manager.required_backend) |backend| return backend;
    for (manager.preferred_backends) |backend| {
        if (!backend.available()) continue;
        if (!manager.uninterruptibleBackendsAllowed() and backend.executionInterruption() == .uninterruptible) continue;
        if (backend == .cuda or backend == .metal or backend == .native) return backend;
    }
    return .native;
}

/// A metadata-only planning snapshot uses the same tokenizer resource service
/// as a full model load. No backend or driver is constructed here.
pub const PlanningPreparation = struct {
    /// Synchronous caller-owned root captured under its publication lease.
    /// The returned planning assets retain no pointer to this owner.
    borrowed_artifacts: ?*PublishedArtifacts = null,
    expected_publication: ?[32]u8 = null,
    backend_snapshot: backends.SessionManager,
    identity_io: ?std.Io,
    tokenizer_options: @import("tokenizer_loader.zig").Options = .{},
    tokenizer_admission: ?TokenizerAdmission = null,
    admission_enabled: bool = false,
};
pub fn loadPlanningAssets(allocator: std.mem.Allocator, model_dir: []const u8, io: std.Io, preparation: PlanningPreparation, control: InferenceExecutionControl) !ChunkPlanningAssets {
    try control.check();
    var publication_lease = try @import("../registry/publication_lease.zig").Lease.shared(allocator, io, model_dir);
    defer publication_lease.deinit(io);
    var owned_artifacts: ?PublishedArtifacts = if (preparation.borrowed_artifacts == null)
        try PublishedArtifacts.init(allocator, io, model_dir, if (preparation.expected_publication) |publication| .{ .publication = publication } else null)
    else
        null;
    defer if (owned_artifacts) |*owned| owned.deinit();
    const artifacts = preparation.borrowed_artifacts orelse &owned_artifacts.?;
    if (!std.mem.eql(u8, artifacts.root, model_dir) or
        (preparation.expected_publication != null and !std.meta.eql(preparation.expected_publication, artifacts.publication))) return error.ModelArtifactsChanging;
    // Verify the original directory identity before loading any manifest from
    // its name. A newly parsed replacement cannot become its own authority.
    try artifacts.verify();
    var man = try manifest_mod.loadFromDir(allocator, model_dir);
    errdefer man.deinit();
    if (!std.meta.eql(artifacts.publication, man.managed_publication)) return error.ModelArtifactsChanging;
    var proof = session_loader.ComponentConstruction.borrowingUnderLease(io, artifacts);
    defer proof.deinit();
    var bound = try session_loader.BoundModelSource.init(&proof, model_dir, @import("model_source.zig").ModelSource.kindForPath(model_dir), &man, null);
    defer bound.deinit();
    const revision = try modelIdentityWithArtifacts(allocator, preparation.identity_io orelse return error.MissingIoRuntime, model_dir, man, artifacts, control);
    const planning = try chunkPlanningSnapshotWithControl(allocator, io, man, revision, control);
    const kind = try tokenizer_loader.tokenizerKindWithArtifacts(man, artifacts, tokenizer_loader.tokenizerGemmaCompat(man, model_dir));
    const plan = try @import("load_plan.zig").tokenizerLoadAdmissionPlanWithArtifacts(allocator, model_dir, &man, kind, artifacts);
    var lease = if (preparation.tokenizer_admission) |service| try service.reserve(plan) else if (preparation.admission_enabled) return error.MissingTokenizerAdmissionService else null;
    errdefer if (lease) |*active| active.release();
    var hf: ?*hf_tokenizer.HfTokenizer = null;
    var sp: ?*sentencepiece.Processor = null;
    errdefer if (hf) |tok| tok.deinitSelf();
    errdefer if (sp) |tok| {
        tok.deinit();
        allocator.destroy(tok);
    };
    const parsed_tokenizer = try tokenizer_loader.loadSelected(allocator, model_dir, &man, kind, .{
        .artifacts = artifacts,
        .cache = preparation.tokenizer_options.cache,
        .parallel = preparation.tokenizer_options.parallel,
    });
    hf = parsed_tokenizer.hf;
    sp = parsed_tokenizer.sp;
    const identity = if (man.embedding_style == .embedding_gemma2)
        @import("../models/embedding_gemma2_identity.zig").forBackend(
            (try @import("../models/embedding_gemma2_identity.zig").snapshotCached(allocator, io, model_dir, man.safetensors_path orelse return error.UnsupportedEmbeddingGemma2Weights, control)).digest,
            embeddingPlanningBackend(preparation.backend_snapshot),
        )
    else
        std.fmt.bytesToHex(revision, .lower);
    if (lease) |*active| try active.retain(plan.resident);
    try control.check();
    const identity_signature = if (man.embedding_style == .embedding_gemma2) try @import("../models/embedding_gemma2_identity.zig").signature(allocator, io, model_dir, man.safetensors_path.?) else null;
    try bound.finish(&proof);
    return .{ .model_dir = model_dir, .identity_signature = identity_signature, .allocator = allocator, .manifest = man, .hf_tok = hf, .sp_tok = sp, .lease = lease, .revision = revision, .identity = identity, .planning = planning, .io = io };
}

test "metadata planning owns tokenizer and identity without constructing the requested backend" {
    const a = std.testing.allocator;
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    try writeRuntimeConstructionFixture(temp.dir);
    const directory = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", temp.sub_path[0..] });
    defer a.free(directory);
    // This backend policy rejects actual GPU construction without supervision,
    // including on a CPU-only build. Metadata planning needs neither a driver
    // nor a numerical backend and must still remain usable.
    const preparation = PlanningPreparation{
        .backend_snapshot = .{ .allocator = a, .preferred_backends = &.{.cuda}, .required_backend = .cuda, .process_termination_available = false },
        .identity_io = std.testing.io,
    };
    var assets = try loadPlanningAssets(a, directory, std.testing.io, preparation, .{});
    defer assets.deinit();
    const ids = try assets.tokenizer().encode(a, "hello");
    defer a.free(ids);
    try std.testing.expectEqualSlices(i32, &.{1}, ids);
    try assets.verify();
    const Deny = struct {
        calls: usize = 0,
        fn reserve(raw: *anyopaque, _: @import("load_plan.zig").ModelLoadAdmissionPlan, _: runtime.tier.memory.Residency, _: ?*runtime.tier.memory.AdmissionFailure) !?runtime.tier.memory.AdmissionLease {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return error.ResourceTemporarilyUnavailable;
        }
        fn cancel(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    var denied = preparation;
    var probe = Deny{};
    denied.admission_enabled = true;
    denied.tokenizer_admission = .{ .context = &probe, .reserve_fn = Deny.reserve };
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, loadPlanningAssets(a, directory, std.testing.io, denied, .{}));
    try std.testing.expectEqual(@as(usize, 1), probe.calls);
    try std.testing.expectError(error.Cancelled, loadPlanningAssets(a, "/missing-cancelled-model", std.testing.io, preparation, .{ .check_fn = Deny.cancel }));
}

test "actual optional text head stays numeric and quota funded after asset slot reclamation while unused vision is unpinned" {
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    const a = std.testing.allocator;
    const ml = @import("ml");
    const imported = @import("../backends/imported_onnx_session.zig");
    const Domain = @import("../runtime/tier/admission_domain.zig").Domain;
    var graph = ml.graph.Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const value = try builder.parameter("input", ml.graph.Shape.init(.f32, &.{ 1, 2 }));
    try graph.markOutput(try builder.add(value, value));
    const bytes = try @import("onnx_graph").exportGraph(a, &graph, .{});
    defer a.free(bytes);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "head.onnx", .data = bytes });
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, "head.onnx", a);
    defer a.free(path);
    const primary = try imported.createSessionWithOptions(a, path, .native, .{ .graph_runtime_strategy = .partitioned });
    defer primary.close();
    const vision = try imported.createSessionWithOptions(a, path, .native, .{ .graph_runtime_strategy = .partitioned });
    var vision_live = true;
    defer if (vision_live) vision.close();
    const head = try imported.createSessionWithOptions(a, path, .native, .{ .graph_runtime_strategy = .partitioned });
    var head_live = true;
    defer if (head_live) head.close();
    const domain = try Domain.create();
    defer domain.release();
    try std.testing.expect(head.model_lifetime.?.admission_domain == null);
    head.model_lifetime.?.admission_domain = domain.pin();
    var lease: ?runtime.tier.memory.AdmissionLease = try domain.controller.tryAcquire(.cpu, .{}, .{ .host_weight_bytes = 4096 }, false);
    defer if (lease) |*quota| quota.release();
    var model: LoadedModel = undefined;
    model.session = primary;
    model.vision_session = vision;
    model.text_projection = head;
    model.embedding_asset_gate = .{};
    var pipeline = EmbeddingPipeline{ .allocator = a, .session = primary, .vision_session = vision, .text_projection = head, .tok = undefined, .config = .{} };
    var assets = model.acquireEmbeddingAssetLease(false);
    defer assets.release();
    var retained = try model.retainTextPipelineAssets(&pipeline);
    defer retained.deinitOutsideExecution();
    try std.testing.expectEqual(@as(usize, 2), retained.count);
    try std.testing.expect(retained.pipeline.vision_session == null);
    try std.testing.expectEqual(@as(usize, 1), vision.model_lifetime.?.references.load(.acquire));
    assets.release();
    // Same closeRetainingResources endpoint as optional runtime reclamation:
    // move ORIGINAL quota into the actual still-retained Session model owner.
    try std.testing.expect(model.embedding_asset_gate.tryLockExclusive());
    head.closeRetainingResources(&lease);
    head_live = false;
    model.text_projection = null;
    vision.close();
    vision_live = false;
    model.vision_session = null;
    model.embedding_asset_gate.unlockExclusive();
    try std.testing.expect(lease == null);
    try std.testing.expectEqual(@as(usize, 4096), domain.controller.snapshot().host_weight_bytes);
    // The copied selected head is still the ORIGINAL accepted executable, not
    // a reloaded model or pass-through fake numerical callback.
    var input = try backends.Tensor.initFloat32(a, "input", &.{ 1, 2 }, &.{ 3, 7 });
    defer input.deinit();
    const outputs = try retained.pipeline.text_projection.?.runWithControl(&.{input}, a, .{ .native_call_policy = .in_process });
    defer a.free(outputs);
    var outputs_live = true;
    defer if (outputs_live) for (outputs) |*output| output.deinit();
    try std.testing.expectEqualSlices(f32, &.{ 6, 14 }, outputs[0].asFloat32());
    for (outputs) |*output| output.deinit();
    outputs_live = false;
    retained.deinitOutsideExecution();
    pipeline.text_projection = null; // borrowed descriptor dies with pin custody
    try std.testing.expectEqualDeep(runtime.tier.memory.AdmissionAmounts{}, domain.controller.snapshot());
}

pub fn modelIdentityWithArtifacts(a: std.mem.Allocator, io: std.Io, model_dir: []const u8, manifest: manifest_mod.ModelManifest, published: ?*PublishedArtifacts, control: InferenceExecutionControl) ![32]u8 {
    try control.check();
    var owned: ?managed_receipt.ValidatedReceipt = null;
    defer if (owned) |*validated| validated.deinit();
    const receipt: ?*managed_receipt.ValidatedReceipt = if (published) |source|
        if (source.receipt) |*validated| validated else null
    else blk: {
        const receipt_root = try managed_receipt.publicationRootAlloc(a, io, model_dir);
        defer a.free(receipt_root);
        const standalone = std.mem.endsWith(u8, model_dir, ".gguf") and std.mem.eql(u8, model_dir, receipt_root);
        owned = if (standalone) null else try managed_receipt.loadValidated(a, io, receipt_root);
        break :blk if (owned) |*validated| validated else null;
    };
    if (receipt) |validated| {
        const artifacts = try a.dupe(managed_receipt.ValidatedArtifact, validated.artifacts);
        defer a.free(artifacts);
        std.mem.sort(managed_receipt.ValidatedArtifact, artifacts, {}, struct {
            fn less(_: void, left: managed_receipt.ValidatedArtifact, right: managed_receipt.ValidatedArtifact) bool {
                return std.mem.lessThan(u8, left.path, right.path);
            }
        }.less);
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        for (artifacts) |artifact| {
            try control.check();
            var decoded: [32]u8 = undefined;
            if (published) |source| {
                try source.verifyFileWithControl(artifact.path, control);
                if (artifact.sha256) |digest| {
                    // This is a cache key, not a security check: verifyFile
                    // only confirms size and kind now, so trust the
                    // receipt's own digest (proven once at pull time)
                    // instead of rehashing the whole file just to derive an
                    // identity for it.
                    _ = std.fmt.hexToBytes(&decoded, digest) catch return error.InvalidManagedDownload;
                } else decoded = try ArtifactDigestCache.digestWithControl(io, artifact, control);
            } else decoded = try ArtifactDigestCache.digestWithControl(io, artifact, control);
            if (artifact.sha256) |digest| {
                if (digest.len != 64) return error.InvalidManagedDownload;
                var expected: [32]u8 = undefined;
                _ = std.fmt.hexToBytes(&expected, digest) catch return error.InvalidManagedDownload;
                if (!std.mem.eql(u8, &expected, &decoded)) return error.ChecksumMismatch;
            }
            hash.update(artifact.path);
            hash.update(&.{0});
            hash.update(&decoded);
        }
        var result: [32]u8 = undefined;
        hash.final(&result);
        return memorillaModelIdentity(imagePreprocessingRevision(manifest, result), manifest.memorilla_profile);
    }
    return imagePreprocessingRevision(manifest, try resolutionModelRevisionWithControl(a, io, manifest, control));
}

pub const ManagedWhisperPrompt = struct {
    cache: whisper_prompt.PromptCache,
    admission: ?runtime.tier.memory.AdmissionLease,
    pub fn deinit(self: *ManagedWhisperPrompt) void {
        self.cache.deinit();
        if (self.admission) |*lease| lease.release();
    }
};

pub fn loadNativeWhisperPrompt(allocator: std.mem.Allocator, admission_service: ?TokenizerAdmission, man: *const manifest_mod.ModelManifest, artifacts: *PublishedArtifacts, tokenizer: tokenizer_mod.Tokenizer, required: runtime.tier.memory.Residency, control: ?InferenceExecutionControl) !ManagedWhisperPrompt {
    const config_fallback = if (man.config_path == null) try artifacts.resolve("config.json") else null;
    defer if (config_fallback) |path| allocator.free(path);
    const config_path = man.config_path orelse config_fallback;
    const generation_path = try artifacts.resolve("generation_config.json");
    defer if (generation_path) |path| allocator.free(path);
    const max_bytes = 16 * 1024 * 1024;
    var encoded: usize = 0;
    var read_limits: [2]usize = .{ 0, 0 };
    for ([_]?[]const u8{ config_path, generation_path }, 0..) |maybe_path, i| if (maybe_path) |path| {
        const size = (try std.Io.Dir.cwd().statFile(artifacts.io, path, .{})).size;
        if (size > max_bytes) return error.FileTooLarge;
        read_limits[i] = @intCast(size);
        encoded = std.math.add(usize, encoded, read_limits[i]) catch return error.ResourceLimitExceeded;
    };
    // JSON value trees can greatly exceed compact integer-list encodings.
    // Reserve their parse peak before reading, then retain only owned IDs.
    var admission = if (admission_service) |service| try service.reserveScoped(.{
        .peak = .{ .host_weight_bytes = try @import("load_plan.zig").checkedScaledBytes(encoded, 32, 1024 * 1024) },
        .resident = .{},
    }, required, control) else null;
    errdefer if (admission) |*lease| lease.release();
    var cache = blk: {
        const config = if (config_path) |path| try artifacts.readPath(path, read_limits[0]) else null;
        defer if (config) |bytes| allocator.free(bytes);
        const generation_config = if (generation_path) |path| try artifacts.readPath(path, read_limits[1]) else null;
        defer if (generation_config) |bytes| allocator.free(bytes);
        break :blk try whisper_prompt.PromptCache.initFromBytes(allocator, generation_config, config, tokenizer);
    };
    errdefer cache.deinit();
    const resident = @sizeOf(whisper_prompt.PromptCache) +
        cache.automatic_ids.len * @sizeOf(whisper_prompt.ForcedDecoderId) +
        cache.language_tokens.len * @sizeOf(whisper_prompt.LanguageToken) +
        (cache.decode.suppress_tokens.len + cache.decode.begin_suppress_tokens.len) * @sizeOf(i32);
    if (admission) |*lease| try lease.retain(.{ .host_weight_bytes = resident });
    return .{ .cache = cache, .admission = admission };
}

test "metadata planning borrows exact root authority and owns its returned assets" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    try writeRuntimeConstructionFixture(temp.dir);
    try temp.dir.createDirPath(io, "foreign");
    try temp.dir.writeFile(io, .{ .sub_path = "foreign/config.json", .data = "invalid manifest must not be read" });
    const directory = try temp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(directory);
    const foreign = try temp.dir.realPathFileAlloc(io, "foreign", a);
    defer a.free(foreign);
    var artifacts = try PublishedArtifacts.init(a, io, directory, null);
    var artifacts_live = true;
    defer if (artifacts_live) artifacts.deinit();
    const preparation = PlanningPreparation{
        .borrowed_artifacts = &artifacts,
        .backend_snapshot = .{ .allocator = a, .preferred_backends = &.{.native} },
        .identity_io = io,
    };
    try std.testing.expectError(error.ModelArtifactsChanging, loadPlanningAssets(a, foreign, io, preparation, .{}));
    try artifacts.verify();
    const Cancel = struct {
        fn check(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    var canceled = preparation;
    canceled.borrowed_artifacts = @ptrFromInt(16);
    try std.testing.expectError(error.Cancelled, loadPlanningAssets(a, "/missing-cancelled-planning-root", io, canceled, .{ .check_fn = Cancel.check }));
    var assets = try loadPlanningAssets(a, directory, io, preparation, .{});
    defer assets.deinit();
    artifacts.deinit();
    artifacts_live = false;
    try assets.verify();
    const ids = try assets.tokenizer().encode(a, "hello");
    defer a.free(ids);
    try std.testing.expectEqualSlices(i32, &.{1}, ids);
}

/// Publication and later validation use the actual cold-selected arithmetic.
/// Planning before session construction remains prospective; it cannot claim
/// an available vendor or publish an unavailable BF16 runtime identity.
fn embeddingIdentityForSession(artifact_identity: [64]u8, session: backends.Session) [64]u8 {
    if (session.backend() == .cuda) if (session_factory.getEmbeddingGemma2CudaPolicy(session)) |policy|
        return eg2_identity.forCudaPolicy(artifact_identity, policy);
    return eg2_identity.forBackend(artifact_identity, session.backend());
}

pub fn imagePreprocessingRevision(manifest: manifest_mod.ModelManifest, artifacts: [32]u8) [32]u8 {
    // Embedding pipelines permit images when modality declarations are absent;
    // conservatively fence those models until loading resolves their executor.
    if (manifest.inputs.len != 0 and !model_caps.modelAcceptsInput(&manifest, "image") and !manifest.hasInput("video")) return artifacts;
    const shared = @import("antfly_image").processing.executionRevision(artifacts);
    if (manifest.isColqwenBundle() or std.mem.eql(u8, manifest.config_model_arch, "qwen2_vl"))
        return @import("../architectures/qwen2vl_types.zig").preprocessingRevision(shared);
    return shared;
}

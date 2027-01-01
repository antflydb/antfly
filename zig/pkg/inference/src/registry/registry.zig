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

// Model registry: discovers local models and downloads from HuggingFace Hub.

const std = @import("std");
const ExecutionControl = @import("../execution_control.zig").InferenceExecutionControl;
const lightonocr3 = @import("../readers/lightonocr3.zig");
const ascii_compat = @import("../util/ascii_compat.zig");
const Io = std.Io;
const Dir = Io.Dir;
const build_options = @import("build_options");
const projector_format = @import("../architectures/projector_format.zig");
const gguf_format = @import("../gguf/format.zig");
const gguf_writer = @import("../gguf/writer.zig");
const manifest_mod = @import("../models/manifest.zig");
const gliner_boundary = @import("../models/gliner_boundary.zig");
const gliner_qualification = @import("../models/gliner_boundary_qualification.zig");
const boundary_bundle = @import("../models/gliner_boundary_bundle.zig");
const decide_qualification = @import("../models/gliner_decide_qualification.zig");
const specialty_qualification = @import("../models/gliner_specialty_qualification.zig");
const safetensors_mod = @import("../models/safetensors.zig");
const managed_receipt = @import("managed_receipt.zig");
const c_file = @import("../util/c_file.zig");
pub const pull_diagnostics = @import("pull_diagnostics.zig");
pub const download = @import("download.zig");
pub const blob_store = @import("blob_store.zig");
pub const model_store = @import("model_store.zig");
pub const install_layout = @import("install_layout.zig");
pub const qwen3vl_catalog = @import("qwen3vl_catalog.zig");
pub const qwen3_embedding_catalog = @import("qwen3_embedding_catalog.zig");
pub const memorilla_catalog = @import("memorilla_catalog.zig");
pub const embedding_gemma2_catalog = @import("embedding_gemma2_catalog.zig");
pub const qwen3_reranker_catalog = @import("qwen3_reranker_catalog.zig");

pub const ModelKind = enum {
    embedder,
    chunker,
    reranker,
    generator,
    classifier,
    rewriter,
    reader,
    memory_module,
    transcriber,
    /// GLiNER-style entity/relation/classification extraction models. Also
    /// the discovery hint for the legacy `extractors/` subdirectory layout
    /// (`inferModelKindFromPath`/`discoverLegacy`), so both the manifest-
    /// declared and path-inferred routes to this kind now agree on one name.
    extractor,
};

pub const ModelEntry = struct {
    /// Set by selector inventory from the same validated receipt as the names.
    publication: ?[32]u8 = null,
    name: []const u8,
    kind: ModelKind,
    path: []const u8,
    variant: []const u8,
    gliner_architecture: @import("../models/gliner_boundary.zig").Architecture = .unknown,
    /// Set when this candidate's manifest could not be read. The entry stays
    /// listed so one malformed directory never hides the others.
    load_error: ?anyerror = null,
};

const DiscoverKindMode = enum {
    manifest,
    path,
    installations,
};

test {
    _ = download;
    _ = qwen3vl_catalog;
    _ = qwen3_embedding_catalog;
    _ = memorilla_catalog;
    _ = embedding_gemma2_catalog;
    _ = qwen3_reranker_catalog;
}

/// Legacy short names accepted by runtime lookup and chat. Pull requires an
/// explicit HuggingFace `owner/name[:variant][@revision]` reference.
pub const FriendlyAlias = struct {
    alias: []const u8,
    ref: []const u8,
};

pub const bge_m3_pinned_revision = "84790c1a606f60d06c6932e4ecdd174b466d84ac";
pub const bge_m3_pinned_ref = "BAAI/bge-m3:safetensors@" ++ bge_m3_pinned_revision;
/// TransNet V2 shot-boundary detection (MIT): the ONNX export, pinned.
pub const transnetv2_pinned_revision = "4b2cef0e4f246904228785e9f0a693a2363e0a6b";
pub const transnetv2_pinned_ref = "edgetools/transnetv2:transnetv2.onnx@" ++ transnetv2_pinned_revision;
pub const embeddinggemma2_pinned_ref = "google/embeddinggemma-2:safetensors@914f7f89142e33e77833254d9c9b90c3cef7303b";

pub const friendly_aliases = [_]FriendlyAlias{
    .{ .alias = "lightonocr3-0.8b", .ref = lightonocr3.pinned_ref },
    .{ .alias = "lightonocr3-4b", .ref = lightonocr3.pinned_ref_4b },
    .{ .alias = "bge-m3", .ref = "BAAI/bge-m3" },
    .{ .alias = "nemotron-3-diarization", .ref = "nvidia/Nemotron-3-Diarization:safetensors" },
    .{ .alias = "transnetv2", .ref = transnetv2_pinned_ref },
    .{ .alias = "gemma4-e2b", .ref = "google/gemma-4-E2B-it-qat-q4_0-gguf:gguf" },
    .{ .alias = "gemma-4-e2b", .ref = "google/gemma-4-E2B-it-qat-q4_0-gguf:gguf" },
    .{ .alias = "gemma4-e2b-it", .ref = "google/gemma-4-E2B-it-qat-q4_0-gguf:gguf" },
    .{ .alias = "gemma4-e4b", .ref = "google/gemma-4-E4B-it-qat-q4_0-gguf:gguf" },
    .{ .alias = "gemma-4-e4b", .ref = "google/gemma-4-E4B-it-qat-q4_0-gguf:gguf" },
    .{ .alias = "gemma4-e4b-it", .ref = "google/gemma-4-E4B-it-qat-q4_0-gguf:gguf" },
};

/// Resolve a friendly alias to its public repository or explicit bundle reference.
/// Returns null when the name is not a known alias (callers then treat it as
/// a raw model reference or path).
pub fn resolveFriendlyRef(name: []const u8) ?[]const u8 {
    const alias = if (std.mem.startsWith(u8, name, "hf:")) name[3..] else name;
    for (friendly_aliases) |entry| {
        if (std.ascii.eqlIgnoreCase(entry.alias, alias)) return entry.ref;
    }
    return null;
}

test "resolveFriendlyRef resolves gemma4 aliases case-insensitively" {
    const expected_e2b = "google/gemma-4-E2B-it-qat-q4_0-gguf:gguf";
    const expected_e4b = "google/gemma-4-E4B-it-qat-q4_0-gguf:gguf";
    try std.testing.expectEqualStrings(expected_e2b, resolveFriendlyRef("gemma4-e2b").?);
    try std.testing.expectEqualStrings(expected_e2b, resolveFriendlyRef("gemma-4-e2b").?);
    try std.testing.expectEqualStrings(expected_e2b, resolveFriendlyRef("Gemma4-E2B").?);
    try std.testing.expectEqualStrings(expected_e4b, resolveFriendlyRef("gemma4-e4b").?);
    try std.testing.expectEqualStrings(expected_e4b, resolveFriendlyRef("gemma4-e4b-it").?);
    try std.testing.expect(resolveFriendlyRef("gemma4") == null);
    try std.testing.expect(resolveFriendlyRef("ggml-org/gemma-4-e2b-it-gguf") == null);
}

test "BGE-M3 alias uses main without rewriting canonical references" {
    try std.testing.expectEqualStrings("BAAI/bge-m3", resolveFriendlyRef("bge-m3").?);
    try std.testing.expect(resolveFriendlyRef("BAAI/bge-m3") == null);
    try std.testing.expect(resolveFriendlyRef("hf:BAAI/bge-m3") == null);
    const ref = try ModelRef.parse(bge_m3_pinned_ref);
    try std.testing.expectEqualStrings("safetensors@" ++ bge_m3_pinned_revision, ref.variant);
}

test "friendly alias refs parse as public model refs" {
    for (friendly_aliases) |entry| {
        const ref = try ModelRef.parse(entry.ref);
        try std.testing.expect(ref.owner.len > 0);
        try std.testing.expect(ref.name.len > 0);
        if (!std.mem.eql(u8, entry.alias, "bge-m3")) try std.testing.expect(!std.mem.eql(u8, "auto", ref.variant));
        if (std.mem.eql(u8, entry.alias, "bge-m3")) {
            try std.testing.expectEqualStrings("auto", ref.variant);
        } else if (std.mem.startsWith(u8, entry.alias, "lightonocr3-")) {
            const selection = try download.parseVariantRevision(ref.variant);
            try std.testing.expectEqualStrings("safetensors", selection.variant);
            try std.testing.expect(selection.revision != null);
            try std.testing.expect(immutableHubRevision(selection.revision.?));
            const expected_revision = if (std.mem.eql(u8, entry.alias, "lightonocr3-0.8b")) lightonocr3.revision else if (std.mem.eql(u8, entry.alias, "lightonocr3-4b")) lightonocr3.revision_4b else return error.UnexpectedLightOnAlias;
            try std.testing.expectEqualStrings(expected_revision, selection.revision.?);
        } else if (std.mem.eql(u8, entry.alias, "nemotron-3-diarization")) {
            try std.testing.expectEqualStrings("safetensors", ref.variant);
        } else if (std.mem.eql(u8, entry.alias, "transnetv2")) {
            const selection = try download.parseVariantRevision(ref.variant);
            try std.testing.expectEqualStrings("transnetv2.onnx", selection.variant);
            try std.testing.expectEqualStrings(transnetv2_pinned_revision, selection.revision.?);
            try std.testing.expect(immutableHubRevision(selection.revision.?));
        } else {
            try std.testing.expectEqualStrings("gguf", ref.variant);
        }
    }
}

/// Pull always names the public repository explicitly; format and revision
/// selection must not depend on a friendly runtime alias.
fn parsePullModelRef(value: []const u8) !ModelRef {
    return ModelRef.parse(value);
}

test "pull model refs require owner and model even for runtime aliases" {
    const a = std.testing.allocator;
    for (friendly_aliases) |entry| {
        _ = try parseModelRefOrAlias(entry.alias);
        _ = try parsePullModelRef(entry.ref);
        for ([_][]const u8{ "", ":onnx", "@main", ":onnx@feature/export", "@feature/export" }) |suffix| {
            const value = try std.fmt.allocPrint(a, "hf:{s}{s}", .{ entry.alias, suffix });
            defer a.free(value);
            try std.testing.expectError(error.InvalidModelRef, parsePullModelRef(value));
            try std.testing.expectError(error.InvalidModelRef, parsePullModelRef(value[3..]));
        }
    }
}

fn parseModelRefOrAlias(value: []const u8) !ModelRef {
    return ModelRef.parse(resolveFriendlyRef(value) orelse value);
}

test "Qwen model refs require canonical repositories and preserve bundle variants" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "qwen3-vl-2b",                      "qwen3-vl-2b-bf16", "qwen3-vl-4b",          "qwen3-vl-8b",
        "qwen3-vl-reranker-2b",             "qwen3-embedding",  "qwen3-embedding-0.6b", "qwen3-embedding-0.6b-f16",
        "qwen3-embedding-0.6b-safetensors", "qwen3-reranker",   "qwen3-reranker-0.6b",  "qwen3-reranker-0.6b-safetensors",
    }) |alias| {
        try std.testing.expect(resolveFriendlyRef(alias) == null);
        for ([_][]const u8{ "", "@main", ":gguf@feature/export" }) |suffix| {
            const value = try std.fmt.allocPrint(a, "hf:{s}{s}", .{ alias, suffix });
            defer a.free(value);
            try std.testing.expectError(error.InvalidModelRef, parsePullModelRef(value));
            try std.testing.expectError(error.InvalidModelRef, parseModelRefOrAlias(value));
        }
    }
    const embedding = try parsePullModelRef("Qwen/Qwen3-Embedding-0.6B-GGUF:f16-bundle-v1");
    try std.testing.expect(qwen3_embedding_catalog.findBundleForHubRef(embedding.owner, embedding.name, embedding.variant) != null);
    const memory = try parsePullModelRef("Qwen/Qwen3-Embedding-4B:memorilla-f32-safetensors-bundle-v1");
    try std.testing.expect(memorilla_catalog.findBundleForHubRef(memory.owner, memory.name, memory.variant) != null);
    const reranker = try parsePullModelRef("ggml-org/Qwen3-Reranker-0.6B-Q8_0-GGUF:q8-0-bundle-v1");
    try std.testing.expect(qwen3_reranker_catalog.findBundleForHubRef(reranker.owner, reranker.name, reranker.variant) != null);
    const explicit = try parsePullModelRef("Qwen/Qwen3-Embedding-0.6B-GGUF:f16-bundle-v1@main");
    const parts = try download.parseVariantRevision(explicit.variant);
    try std.testing.expectEqualStrings("f16-bundle-v1", parts.variant);
    try std.testing.expectEqualStrings("main", parts.revision.?);
}

test "gemma4 qat gguf pulls derive the MTP assistant companion ref" {
    const allocator = std.testing.allocator;
    const e4b = try ModelRef.parse("google/gemma-4-E4B-it-qat-q4_0-gguf:gguf");
    const companion = (try ModelRegistry.gemma4MtpAssistantCompanionRefAlloc(allocator, e4b)).?;
    defer allocator.free(companion);
    try std.testing.expectEqualStrings(
        "google/gemma-4-E4B-it-qat-q4_0-unquantized-assistant",
        companion,
    );
    // The companion itself has no companion (no -gguf suffix): pull cannot recurse.
    const companion_ref = try ModelRef.parse(companion);
    try std.testing.expect(try ModelRegistry.gemma4MtpAssistantCompanionRefAlloc(allocator, companion_ref) == null);
    // Non-QAT and non-gemma repos are untouched.
    const plain = try ModelRef.parse("ggml-org/gemma-4-e2b-it-gguf");
    try std.testing.expect(try ModelRegistry.gemma4MtpAssistantCompanionRefAlloc(allocator, plain) == null);
    const other = try ModelRef.parse("qwen/qwen3-8b-qat-q4_0-gguf");
    try std.testing.expect(try ModelRegistry.gemma4MtpAssistantCompanionRefAlloc(allocator, other) == null);
}

pub const ModelRef = install_layout.ModelRef;
const hubRepoComponentIsSafe = install_layout.hubRepoComponentIsSafe;
pub const modelVariantIsSafe = install_layout.modelVariantIsSafe;
pub const modelInstallDirAlloc = install_layout.modelInstallDirAlloc;
pub const legacyModelInstallDirAlloc = install_layout.legacyModelInstallDirAlloc;
pub const pullInstallDirAlloc = install_layout.pullInstallDirAlloc;

/// Resolve the conventional default for a bare Hub name. Hand-placed
/// models use the same content probes as discovery; managed installs must
/// have a valid receipt for the requested repository and selection.
pub fn defaultModelDirAlloc(allocator: std.mem.Allocator, io: Io, models_dir: []const u8, selector: []const u8) !?[]u8 {
    const ref = ModelRef.parse(selector) catch return null;
    if (!std.mem.eql(u8, ref.variant, "auto")) return null;
    const path = try modelInstallDirAlloc(allocator, models_dir, ref);
    errdefer allocator.free(path);
    const matches = switch (try install_layout.receiptMatch(allocator, io, path, ref)) {
        .matching => true,
        .unmanaged => try download.pathExists(Dir.cwd(), io, path) and isModelDir(io, path),
        .different, .incomplete => false,
    };
    if (matches) return path;
    allocator.free(path);
    return null;
}

/// Locate an existing installation of `ref`, in the container or at its
/// legacy location. Returns null when it is not installed.
pub fn installedModelDirAlloc(allocator: std.mem.Allocator, io: Io, models_dir: []const u8, ref: ModelRef) !?[]u8 {
    for ([_]install_layout.Location{ .primary, .alternate, .legacy }) |location| {
        const path = try location.path(allocator, models_dir, ref);
        errdefer allocator.free(path);
        const matches = switch (try install_layout.receiptMatch(allocator, io, path, ref)) {
            .matching => true,
            .unmanaged => location == .legacy and install_layout.hasFlatContent(io, path),
            .different, .incomplete => false,
        };
        if (matches) return path;
        allocator.free(path);
    }
    return null;
}

/// Return the stable Hub request name recorded by a validated managed-model
/// receipt. Install-directory leaves are an internal cache detail. A known
/// resolved revision makes the canonical key immutable; variant-less and
/// unpinned selectors are published separately only when unambiguous.
pub fn managedModelRequestNameAlloc(
    allocator: std.mem.Allocator,
    io: Io,
    model_dir: []const u8,
) !?[]u8 {
    var maybe_receipt = try managed_receipt.loadValidated(allocator, io, model_dir);
    if (maybe_receipt == null) return null;
    defer maybe_receipt.?.deinit();

    const receipt = &maybe_receipt.?;
    if (receipt.parsed.value.version != 2) return null;
    const source = receipt.parsed.value.source orelse return null;
    if (!hubRepoComponentIsSafe(source.owner) or
        !hubRepoComponentIsSafe(source.name) or
        !modelVariantIsSafe(source.variant))
    {
        return null;
    }
    const selection = try download.parseVariantRevision(source.variant);
    const base = if (std.mem.eql(u8, selection.variant, "auto"))
        try std.fmt.allocPrint(allocator, "{s}/{s}", .{ source.owner, source.name })
    else
        try std.fmt.allocPrint(allocator, "{s}/{s}:{s}", .{ source.owner, source.name, selection.variant });
    errdefer allocator.free(base);
    // Separate revisions must not share one descriptor merely because their
    // public unpinned selector has the same spelling.
    if (source.resolved_revision) |revision| if (immutableHubRevision(revision)) {
        const pinned = try std.fmt.allocPrint(allocator, "{s}@{s}", .{ base, revision });
        allocator.free(base);
        return pinned;
    };
    return base;
}

/// Candidate public selectors from a validated installation receipt. Callers
/// must reject names shared by different installations before advertising them.
/// The immutable revision comes from the resolved commit, never a moving ref.
/// All returned memory belongs to allocator (normally a request arena).
pub const ManagedSelection = struct {
    names: []const []const u8 = &.{},
    publication: ?[32]u8 = null,
    rejected: bool = false,
};
pub fn managedModelSelectorsAlloc(allocator: std.mem.Allocator, io: Io, model_dir: []const u8) ![]const []const u8 {
    return (try managedModelSelectionAlloc(allocator, io, model_dir)).names;
}
pub fn managedModelSelectionAlloc(allocator: std.mem.Allocator, io: Io, model_dir: []const u8) !ManagedSelection {
    var receipt = (managed_receipt.loadValidated(allocator, io, model_dir) catch |err| {
        // Candidate-local publication failures must not hide healthy models.
        // Allocation and operational I/O failures remain actionable.
        if (manifest_mod.isListingCandidateRejection(err)) return .{ .rejected = true };
        return err;
    }) orelse return .{};
    defer receipt.deinit();
    const publication = receipt.publication_generation;
    if (receipt.parsed.value.version != 2) return .{ .publication = publication };
    const source = receipt.parsed.value.source orelse return .{ .publication = publication };
    if (!hubRepoComponentIsSafe(source.owner) or !hubRepoComponentIsSafe(source.name) or !modelVariantIsSafe(source.variant)) return .{ .rejected = true };
    const selection = download.parseVariantRevision(source.variant) catch return .{ .rejected = true };
    var names = std.ArrayListUnmanaged([]const u8).empty;
    const base = try std.fmt.allocPrint(allocator, "{s}/{s}", .{ source.owner, source.name });
    try names.append(allocator, base);
    const qualified = if (std.mem.eql(u8, selection.variant, "auto")) base else try std.fmt.allocPrint(allocator, "{s}:{s}", .{ base, selection.variant });
    if (qualified.ptr != base.ptr) try names.append(allocator, qualified);
    if (source.resolved_revision) |revision| {
        if (immutableHubRevision(revision)) {
            try names.append(allocator, try std.fmt.allocPrint(allocator, "{s}@{s}", .{ qualified, revision }));
            if (!std.mem.eql(u8, base, qualified)) try names.append(allocator, try std.fmt.allocPrint(allocator, "{s}@{s}", .{ base, revision }));
        }
    }
    return .{ .names = try names.toOwnedSlice(allocator), .publication = publication };
}
pub fn immutableHubRevision(revision: []const u8) bool {
    if (revision.len != 40) return false;
    for (revision) |c| if (!std.ascii.isHex(c)) return false;
    return true;
}

/// Resolve a receipt-backed selector within the requested installation scope.
/// Both native HTTP execution and direct extractor APIs use this authority.
/// Exact legacy paths/defaults are handled by callers before this scan.
pub fn resolveInstalledModelSelector(allocator: std.mem.Allocator, io: Io, models_dir: []const u8, requested: []const u8, task: ?[]const u8) !?[]u8 {
    var inventory = try @import("selection.zig").Inventory.loadStable(allocator, io, models_dir);
    defer inventory.deinit();
    const selected = (try inventory.lookup(requested, task)) orelse return null;
    return try allocator.dupe(u8, selected);
}

pub fn modelInTaskScope(models_dir: []const u8, path: []const u8, task_type: ?[]const u8) bool {
    const task = task_type orelse return true;
    const root = std.mem.trimEnd(u8, models_dir, "/");
    if (!std.mem.startsWith(u8, path, root) or (path.len > root.len and path[root.len] != '/')) return false;
    const relative = std.mem.trimStart(u8, path[root.len..], "/");
    const first = relative[0 .. std.mem.indexOfScalar(u8, relative, '/') orelse relative.len];
    return !isLegacyTaskDir(first) or std.mem.eql(u8, first, task);
}

pub const ModelRegistry = struct {
    allocator: std.mem.Allocator,
    models_dir: []const u8,

    pub fn init(allocator: std.mem.Allocator, models_dir: []const u8) ModelRegistry {
        return .{
            .allocator = allocator,
            .models_dir = models_dir,
        };
    }

    pub fn deinit(_: *ModelRegistry) void {}

    /// Discover models in the models directory.
    pub fn discover(self: *ModelRegistry, io: Io) ![]ModelEntry {
        return self.discoverWithKindMode(io, .manifest, .{});
    }

    /// Discover model paths without loading manifests to classify model kind.
    /// Callers that already load manifests should prefer this to avoid parsing
    /// every manifest twice on listing-style paths.
    pub fn discoverShallow(self: *ModelRegistry, io: Io) ![]ModelEntry {
        return self.discoverWithKindMode(io, .path, .{});
    }

    /// Enumerate installation paths using literal storage names. Public
    /// selector ownership is derived separately, without parsing architecture.
    pub fn discoverInstallations(self: *ModelRegistry, io: Io) ![]ModelEntry {
        return self.discoverInstallationsWithControl(io, .{});
    }

    pub fn discoverInstallationsWithControl(self: *ModelRegistry, io: Io, control: ExecutionControl) ![]ModelEntry {
        return self.discoverWithKindMode(io, .installations, control);
    }

    fn discoverWithKindMode(self: *ModelRegistry, io: Io, kind_mode: DiscoverKindMode, control: ExecutionControl) ![]ModelEntry {
        var entries = std.ArrayListUnmanaged(ModelEntry).empty;
        errdefer {
            for (entries.items) |entry| {
                self.allocator.free(entry.name);
                self.allocator.free(entry.path);
            }
            entries.deinit(self.allocator);
        }
        var seen = std.StringHashMapUnmanaged(void){};
        defer {
            var it = seen.keyIterator();
            while (it.next()) |key| self.allocator.free(key.*);
            seen.deinit(self.allocator);
        }

        try self.discoverFlat(io, &entries, &seen, kind_mode, control);
        try self.discoverLegacy(io, &entries, &seen, kind_mode, control);

        return try entries.toOwnedSlice(self.allocator);
    }

    fn discoverFlat(
        self: *ModelRegistry,
        io: Io,
        entries: *std.ArrayListUnmanaged(ModelEntry),
        seen: *std.StringHashMapUnmanaged(void),
        kind_mode: DiscoverKindMode,
        control: ExecutionControl,
    ) !void {
        var dir = Dir.cwd().openDir(io, self.models_dir, .{ .iterate = true }) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        defer dir.close(io);

        var iter = dir.iterate();
        while (try iter.next(io)) |entry| {
            try control.check();
            if (entry.name.len == 0 or entry.name[0] == '.') continue;
            const entry_kind = resolvedEntryKind(dir, io, entry) catch |err| switch (err) {
                error.FileNotFound => continue,
                else => return err,
            };
            if (entry_kind != .directory and entry_kind != .sym_link) continue;
            if (isLegacyTaskDir(entry.name)) continue;

            const entry_path = try std.fs.path.join(self.allocator, &.{ self.models_dir, entry.name });
            defer self.allocator.free(entry_path);

            if (isModelDir(io, entry_path)) {
                try self.appendDiscoveredModel(io, entries, seen, entry_path, entry.name, kind_mode, null);
                continue;
            }

            var owner_dir = Dir.cwd().openDir(io, entry_path, .{ .iterate = true }) catch |err| switch (err) {
                error.FileNotFound, error.NotDir => continue,
                else => return err,
            };
            defer owner_dir.close(io);

            var owner_iter = owner_dir.iterate();
            while (try owner_iter.next(io)) |model_entry| {
                try control.check();
                if (model_entry.name.len == 0 or model_entry.name[0] == '.') continue;
                const model_entry_kind = resolvedEntryKind(owner_dir, io, model_entry) catch |err| switch (err) {
                    error.FileNotFound => continue,
                    else => return err,
                };
                if (model_entry_kind != .directory and model_entry_kind != .sym_link) continue;
                const model_path = try std.fs.path.join(self.allocator, &.{ entry_path, model_entry.name });
                defer self.allocator.free(model_path);
                const model_name = try std.fmt.allocPrint(self.allocator, "{s}/{s}", .{ entry.name, model_entry.name });
                defer self.allocator.free(model_name);
                if (install_layout.isInstallContainer(io, model_path)) {
                    try self.discoverContainer(io, entries, seen, model_path, model_name, kind_mode, control);
                    continue;
                }
                if (!isModelDir(io, model_path)) continue;
                try self.appendDiscoveredModel(io, entries, seen, model_path, model_name, kind_mode, null);
            }
        }
    }

    /// Installations inside a repository container (`<owner>/<name>/<install>`).
    /// Only managed installations live here; their receipts supply identity.
    fn discoverContainer(
        self: *ModelRegistry,
        io: Io,
        entries: *std.ArrayListUnmanaged(ModelEntry),
        seen: *std.StringHashMapUnmanaged(void),
        repo_path: []const u8,
        repo_name: []const u8,
        kind_mode: DiscoverKindMode,
        control: ExecutionControl,
    ) !void {
        var repo_dir = Dir.cwd().openDir(io, repo_path, .{ .iterate = true }) catch |err| switch (err) {
            error.FileNotFound, error.NotDir => return,
            else => return err,
        };
        defer repo_dir.close(io);
        var iter = repo_dir.iterate();
        while (try iter.next(io)) |install| {
            try control.check();
            if (install.name.len == 0 or install.name[0] == '.' or install.kind != .directory) continue;
            const install_path = try std.fs.path.join(self.allocator, &.{ repo_path, install.name });
            defer self.allocator.free(install_path);
            if (download.managedDownloadState(self.allocator, io, install_path) != .complete) continue;
            const install_name = try std.fmt.allocPrint(self.allocator, "{s}/{s}", .{ repo_name, install.name });
            defer self.allocator.free(install_name);
            try self.appendDiscoveredModel(io, entries, seen, install_path, if (std.mem.eql(u8, install.name, install_layout.default_install_name)) repo_name else install_name, kind_mode, null);
        }
    }

    fn discoverLegacy(
        self: *ModelRegistry,
        io: Io,
        entries: *std.ArrayListUnmanaged(ModelEntry),
        seen: *std.StringHashMapUnmanaged(void),
        kind_mode: DiscoverKindMode,
        control: ExecutionControl,
    ) !void {
        const subdirs = [_]struct { dir: []const u8, kind: ModelKind }{
            .{ .dir = "embedders", .kind = .embedder },
            .{ .dir = "chunkers", .kind = .chunker },
            .{ .dir = "rerankers", .kind = .reranker },
            .{ .dir = "generators", .kind = .generator },
            .{ .dir = "classifiers", .kind = .classifier },
            .{ .dir = "rewriters", .kind = .rewriter },
            .{ .dir = "readers", .kind = .reader },
            .{ .dir = "memory_modules", .kind = .memory_module },
            .{ .dir = "transcribers", .kind = .transcriber },
            .{ .dir = "extractors", .kind = .extractor },
        };

        for (subdirs) |subdir| {
            try control.check();
            const path = try std.fs.path.join(self.allocator, &.{ self.models_dir, subdir.dir });
            defer self.allocator.free(path);

            var dir = Dir.cwd().openDir(io, path, .{ .iterate = true }) catch |err| switch (err) {
                error.FileNotFound, error.NotDir => continue,
                else => return err,
            };
            defer dir.close(io);

            var iter = dir.iterate();
            while (try iter.next(io)) |entry| {
                try control.check();
                if (entry.name.len == 0 or entry.name[0] == '.') continue;
                const entry_kind = resolvedEntryKind(dir, io, entry) catch |err| switch (err) {
                    error.FileNotFound => continue,
                    else => return err,
                };
                if (entry_kind == .directory or entry_kind == .sym_link) {
                    const entry_path = try std.fs.path.join(self.allocator, &.{ path, entry.name });
                    defer self.allocator.free(entry_path);
                    if (isModelDir(io, entry_path)) {
                        try self.appendDiscoveredModel(io, entries, seen, entry_path, entry.name, kind_mode, subdir.kind);
                    } else {
                        var owner_dir = Dir.cwd().openDir(io, entry_path, .{ .iterate = true }) catch |err| switch (err) {
                            error.FileNotFound, error.NotDir => continue,
                            else => return err,
                        };
                        defer owner_dir.close(io);

                        var owner_iter = owner_dir.iterate();
                        while (try owner_iter.next(io)) |model_entry| {
                            try control.check();
                            if (model_entry.name.len == 0 or model_entry.name[0] == '.') continue;
                            const model_entry_kind = resolvedEntryKind(owner_dir, io, model_entry) catch |err| switch (err) {
                                error.FileNotFound => continue,
                                else => return err,
                            };
                            if (model_entry_kind == .directory or model_entry_kind == .sym_link) {
                                const model_path = try std.fs.path.join(self.allocator, &.{ path, entry.name, model_entry.name });
                                defer self.allocator.free(model_path);
                                if (!isModelDir(io, model_path)) {
                                    continue;
                                }
                                const model_name = try std.fmt.allocPrint(self.allocator, "{s}/{s}", .{ entry.name, model_entry.name });
                                defer self.allocator.free(model_name);
                                try self.appendDiscoveredModel(io, entries, seen, model_path, model_name, kind_mode, subdir.kind);
                            }
                        }
                    }
                }
            }
        }
    }

    /// Pull a model from HuggingFace Hub, printing progress to stderr.
    pub fn pull(
        self: *ModelRegistry,
        io: std.Io,
        ref_str: []const u8,
        hub_config: download.HubConfig,
        tasks_csv: ?[]const u8,
        capabilities_csv: ?[]const u8,
        projector_selection: download.ProjectorSelection,
    ) !void {
        var progress = ProgressPrinter{};
        return self.pullWithProgress(io, ref_str, hub_config, tasks_csv, capabilities_csv, projector_selection, .{
            .callback = ProgressPrinter.onProgress,
            .context = &progress,
        });
    }

    /// Pull a model from HuggingFace Hub, reporting progress to `progress_sink`
    /// on the calling thread. Companion pulls recurse through this boundary,
    /// so its error set must be explicit.
    pub fn pullWithProgress(
        self: *ModelRegistry,
        io: std.Io,
        ref_str: []const u8,
        hub_config: download.HubConfig,
        tasks_csv: ?[]const u8,
        capabilities_csv: ?[]const u8,
        projector_selection: download.ProjectorSelection,
        caller_sink: download.ProgressSink,
    ) anyerror!void {
        // Both CLIs and the linked engine use this path. Preserve the cause
        // and report it here before a caller reduces it to a startup error.
        return self.pullWithProgressImpl(io, ref_str, hub_config, tasks_csv, capabilities_csv, projector_selection, caller_sink) catch |err| {
            pull_diagnostics.report(ref_str, err);
            return err;
        };
    }

    fn pullWithProgressImpl(
        self: *ModelRegistry,
        io: std.Io,
        ref_str: []const u8,
        hub_config: download.HubConfig,
        tasks_csv: ?[]const u8,
        capabilities_csv: ?[]const u8,
        projector_selection: download.ProjectorSelection,
        caller_sink: download.ProgressSink,
    ) !void {
        // Label every report with the model it belongs to.
        var labeler = ProgressLabeler{ .inner = caller_sink, .model = ref_str };
        const progress_sink = labeler.sink();
        const ref = try parsePullModelRef(ref_str);
        if (hub_config.memory_module and (tasks_csv != null or capabilities_csv != null or
            !std.mem.eql(u8, (try download.parseVariantRevision(ref.variant)).variant, "auto") or projector_selection != .auto))
            return error.InvalidModelVariant;
        const resolved_models_dir = try resolveModelsDirForWriteAlloc(self.allocator, io, self.models_dir);
        defer self.allocator.free(resolved_models_dir);

        // Every installation under this models directory shares one
        // content-addressed store, so identical artifacts across models and
        // variants are downloaded and stored once.
        const blob_store_dir = try blob_store.storeDirAlloc(self.allocator, resolved_models_dir);
        defer self.allocator.free(blob_store_dir);
        var store_config = hub_config;
        if (store_config.blob_store_dir == null) store_config.blob_store_dir = blob_store_dir;

        // Move earlier releases' installations of this repository into its
        // container first. Migration renames under the publication protocol,
        // so a re-pull of a legacy installation reuses its verified files.
        _ = try model_store.migrateLegacy(self.allocator, io, resolved_models_dir, ref.owner, ref.name);
        const locked = try install_layout.lockPullDestination(self.allocator, io, resolved_models_dir, ref);
        defer locked.deinit(self.allocator, io);
        const dest = locked.path;

        // Immutable catalog pulls are idempotent. Do this before staging:
        // even creating a hard link changes the live artifact's ctime and
        // needlessly invalidates a loaded model's coherency signature.
        if (tasks_csv == null and capabilities_csv == null) {
            const cached = if (qwen3vl_catalog.findGenerationBundleForHubRef(ref.owner, ref.name, ref.variant)) |bundle| blk: {
                const descriptor = try qwen3vl_catalog.generationBundleManifestAlloc(self.allocator, bundle);
                defer self.allocator.free(descriptor);
                break :blk try download.installedPinnedBundleMatches(self.allocator, io, dest, .{
                    .artifacts = &bundle.artifacts(),
                    .generated = &.{.{ .path = download.bundle_descriptor_filename, .bytes = descriptor }},
                }, store_config, progress_sink);
            } else if (qwen3vl_catalog.findGenerationSafetensorsBundleForHubRef(ref.owner, ref.name, ref.variant)) |bundle|
                try download.installedPinnedBundleMatches(self.allocator, io, dest, .{
                    .artifacts = &bundle.artifacts(),
                    .generated = &.{.{ .path = download.bundle_descriptor_filename, .bytes = qwen3vl_catalog.generation_safetensors_bundle_manifest }},
                }, store_config, progress_sink)
            else if (qwen3vl_catalog.isRerankerBundleRef(ref.owner, ref.name, ref.variant))
                try download.installedPinnedBundleMatches(self.allocator, io, dest, .{
                    .artifacts = &qwen3vl_catalog.rerankerArtifacts(),
                    .generated = &.{.{ .path = download.bundle_descriptor_filename, .bytes = qwen3vl_catalog.reranker_bundle_manifest }},
                }, store_config, progress_sink)
            else if (memorilla_catalog.findBundleForHubRef(ref.owner, ref.name, ref.variant)) |bundle|
                try download.installedPinnedBundleMatches(self.allocator, io, dest, .{
                    .artifacts = bundle.artifacts(),
                    .generated = &.{.{ .path = "model_manifest.json", .bytes = bundle.generated_model_manifest.? }},
                }, store_config, progress_sink)
            else if (qwen3_embedding_catalog.findBundleForHubRef(ref.owner, ref.name, ref.variant)) |bundle|
                try download.installedPinnedBundleMatches(self.allocator, io, dest, .{ .artifacts = bundle.artifacts() }, store_config, progress_sink)
            else if (embedding_gemma2_catalog.findBundleForHubRef(ref.owner, ref.name, ref.variant)) |bundle|
                try download.installedPinnedBundleMatches(self.allocator, io, dest, .{ .artifacts = bundle.artifacts() }, store_config, progress_sink)
            else if (qwen3_reranker_catalog.findBundleForHubRef(ref.owner, ref.name, ref.variant)) |bundle|
                try download.installedPinnedBundleMatches(self.allocator, io, dest, .{ .artifacts = bundle.artifacts() }, store_config, progress_sink)
            else
                false;
            if (cached) {
                var publication = try @import("catalog_publication.zig").Publication.prepare(self.allocator, io, resolved_models_dir, std.mem.trimStart(u8, dest[resolved_models_dir.len..], "/"));
                defer publication.deinit();
                try publication.recoverDestination();
                try download.finishVerifiedManagedInstall(self.allocator, io, dest);
                try publication.finish();
                return;
            }
        }

        var transaction = blk: {
            // begin() can restore a backup after an interrupted publication.
            var publication = try @import("catalog_publication.zig").Publication.prepare(self.allocator, io, resolved_models_dir, std.mem.trimStart(u8, dest[resolved_models_dir.len..], "/"));
            defer publication.deinit();
            try publication.recoverDestination();
            try publication.finish();
            var pending = try download.ManagedModelTransaction.beginWithLease(self.allocator, io, dest, try publication.writeLease());
            errdefer pending.deinit(io);
            break :blk pending;
        };
        defer transaction.deinit(io);

        if (qwen3vl_catalog.findGenerationBundleForHubRef(ref.owner, ref.name, ref.variant)) |bundle| {
            try download.downloadPinnedQwen3VlGenerationBundle(
                self.allocator,
                io,
                ref.owner,
                ref.name,
                ref.variant,
                bundle,
                transaction.staging,
                store_config,
                progress_sink,
            );
        } else if (qwen3vl_catalog.findGenerationSafetensorsBundleForHubRef(ref.owner, ref.name, ref.variant)) |bundle| {
            try download.downloadPinnedQwen3VlGenerationSafetensorsBundle(
                self.allocator,
                io,
                ref.owner,
                ref.name,
                ref.variant,
                bundle,
                transaction.staging,
                store_config,
                progress_sink,
            );
        } else if (qwen3vl_catalog.isRerankerBundleRef(ref.owner, ref.name, ref.variant)) {
            try download.downloadPinnedQwen3VlRerankerBundle(
                self.allocator,
                io,
                ref.owner,
                ref.name,
                ref.variant,
                transaction.staging,
                store_config,
                progress_sink,
            );
        } else if (memorilla_catalog.findBundleForHubRef(ref.owner, ref.name, ref.variant)) |bundle| {
            try download.downloadPinnedQwen3EmbeddingBundle(
                self.allocator,
                io,
                ref.owner,
                ref.name,
                ref.variant,
                bundle,
                transaction.staging,
                store_config,
                progress_sink,
            );
        } else if (qwen3_embedding_catalog.findBundleForHubRef(ref.owner, ref.name, ref.variant)) |bundle| {
            try download.downloadPinnedQwen3EmbeddingBundle(
                self.allocator,
                io,
                ref.owner,
                ref.name,
                ref.variant,
                bundle,
                transaction.staging,
                store_config,
                progress_sink,
            );
        } else if (embedding_gemma2_catalog.findBundleForHubRef(ref.owner, ref.name, ref.variant)) |bundle| {
            try download.downloadPinnedEmbeddingGemma2Bundle(
                self.allocator,
                io,
                ref.owner,
                ref.name,
                ref.variant,
                bundle,
                transaction.staging,
                store_config,
                progress_sink,
            );
        } else if (qwen3_reranker_catalog.findBundleForHubRef(ref.owner, ref.name, ref.variant)) |bundle| {
            try download.downloadPinnedQwen3RerankerBundle(
                self.allocator,
                io,
                ref.owner,
                ref.name,
                ref.variant,
                bundle,
                transaction.staging,
                store_config,
                progress_sink,
            );
        } else {
            try download.downloadModel(
                self.allocator,
                io,
                ref.owner,
                ref.name,
                ref.variant,
                transaction.staging,
                store_config,
                projector_selection,
                progress_sink,
            );
        }
        // Only the canonical safetensors source receives this trained OCR
        // profile. Never infer executable prompt behavior from a path name.
        const variant_revision = try download.parseVariantRevision(ref.variant);
        if (lightonocr3.isHubSource(ref.owner, ref.name, variant_revision.variant)) {
            try download.writeManagedArtifactAndUpdatePlan(self.allocator, io, transaction.staging, "model_manifest.json", lightonocr3.manifest_json);
        }
        if (store_config.memory_module) {
            var scratch = std.heap.ArenaAllocator.init(self.allocator);
            defer scratch.deinit();
            _ = try @import("memory_module.zig").load(scratch.allocator(), io, transaction.staging);
            try download.writeManagedArtifactAndUpdatePlan(self.allocator, io, transaction.staging, "model_manifest.json", @import("memory_module.zig").manifest);
        } else try self.writePulledModelManifest(io, transaction.staging, tasks_csv, capabilities_csv);
        try download.validateManagedDownloadLimits(self.allocator, io, transaction.staging, store_config);
        try download.completeManagedDownload(self.allocator, io, transaction.staging);

        // Gemma4 QAT gguf checkpoints ship a sibling MTP assistant repo that
        // enables self-speculative decoding; fetch it best-effort so the
        // drafter is on disk when speculation is enabled. Missing companion
        // repos must not fail the primary pull. The companion never inherits
        // the caller's task/capability overrides (it is a drafter, not a
        // servable generator), and an already-installed companion is not
        // re-fetched on primary re-pulls. It runs before the primary commits
        // so that a cancellation during it leaves nothing installed; any
        // other companion failure is logged and the primary still commits.
        if (try gemma4MtpAssistantCompanionRefAlloc(self.allocator, ref)) |companion_ref| {
            defer self.allocator.free(companion_ref);
            const companion_installed = blk: {
                const companion_parsed = ModelRef.parse(companion_ref) catch break :blk false;
                const companion_dest = (try installedModelDirAlloc(self.allocator, io, resolved_models_dir, companion_parsed)) orelse break :blk false;
                defer self.allocator.free(companion_dest);
                break :blk true;
            };
            if (!companion_installed) {
                self.pullWithProgress(io, companion_ref, store_config, null, null, projector_selection, caller_sink) catch |err| {
                    std.log.warn(
                        "optional Gemma4 MTP assistant pull failed for {s}: {s}",
                        .{ companion_ref, @errorName(err) },
                    );
                };
                // A cancel during the companion (from the progress callback or
                // the task's Io) cancels the whole pull. Checked here rather
                // than by error name because this call is recursive.
                try progress_sink.checkCancelled();
                try io.checkCancel();
            }
        }
        var publication = try @import("catalog_publication.zig").Publication.prepare(self.allocator, io, resolved_models_dir, std.mem.trimStart(u8, dest[resolved_models_dir.len..], "/"));
        defer publication.deinit();
        try publication.commit(&transaction);
        try publication.finish();
    }

    /// Companion MTP assistant ref for a Gemma4 QAT gguf model
    /// (`owner/...-qat-q4_0-gguf` -> `owner/...-qat-q4_0-unquantized-assistant`),
    /// or null when the ref has no known companion. The assistant name never
    /// ends in `-gguf`, so the companion pull cannot recurse further.
    fn gemma4MtpAssistantCompanionRefAlloc(
        allocator: std.mem.Allocator,
        ref: ModelRef,
    ) !?[]const u8 {
        const suffix = "-gguf";
        if (!std.mem.endsWith(u8, ref.name, suffix)) return null;
        if (ascii_compat.indexOfIgnoreCase(ref.name, "gemma-4-") == null) return null;
        if (ascii_compat.indexOfIgnoreCase(ref.name, "-qat-") == null) return null;
        return try std.fmt.allocPrint(
            allocator,
            "{s}/{s}-unquantized-assistant",
            .{ ref.owner, ref.name[0 .. ref.name.len - suffix.len] },
        );
    }

    fn appendDiscoveredModel(
        self: *ModelRegistry,
        io: Io,
        entries: *std.ArrayListUnmanaged(ModelEntry),
        seen: *std.StringHashMapUnmanaged(void),
        model_path: []const u8,
        display_name: []const u8,
        kind_mode: DiscoverKindMode,
        kind_hint: ?ModelKind,
    ) !void {
        if (seen.contains(model_path)) return;

        const seen_path = try self.allocator.dupe(u8, model_path);
        seen.put(self.allocator, seen_path, {}) catch |err| {
            self.allocator.free(seen_path);
            return err;
        };

        var gliner_architecture: @import("../models/gliner_boundary.zig").Architecture = .unknown;
        var load_error: ?anyerror = null;
        const kind = switch (kind_mode) {
            .manifest => blk: {
                var manifest = manifest_mod.loadFromDir(self.allocator, model_path) catch |err| {
                    // Candidate-local failures describe this model only; keep
                    // listing the rest. Resource failures still abort the scan.
                    if (!manifest_mod.isListingCandidateRejection(err)) return err;
                    load_error = err;
                    if (kind_hint) |hint| break :blk hint;
                    if (containsAsciiIgnoreCase(model_path, "gliner")) break :blk .extractor;
                    break :blk inferModelKindFromPath(model_path);
                };
                defer manifest.deinit();
                gliner_architecture = manifest.gliner_architecture;
                break :blk modelKindFromManifestType(manifest.model_type);
            },
            .path, .installations => kind_hint orelse inferModelKindFromPath(model_path),
        };

        const owned_name = if (kind_mode == .installations) try self.allocator.dupe(u8, display_name) else managedModelRequestNameAlloc(self.allocator, io, model_path) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => null,
        } orelse try self.allocator.dupe(u8, display_name);
        errdefer self.allocator.free(owned_name);
        const owned_path = try self.allocator.dupe(u8, model_path);
        errdefer self.allocator.free(owned_path);
        try entries.append(self.allocator, .{
            .name = owned_name,
            .kind = kind,
            .path = owned_path,
            .variant = "f32",
            .gliner_architecture = gliner_architecture,
            .load_error = load_error,
        });
    }

    fn writePulledModelManifest(
        self: *ModelRegistry,
        io: Io,
        dest_dir: []const u8,
        tasks_csv: ?[]const u8,
        capabilities_csv: ?[]const u8,
    ) !void {
        var existing = try manifest_mod.loadFromManagedPlanDir(self.allocator, dest_dir);
        defer existing.deinit();
        if (existing.memorilla_profile != null and (tasks_csv != null or capabilities_csv != null))
            return error.UnsupportedMemorillaArtifact;
        if (existing.model_manifest_path != null and tasks_csv == null and capabilities_csv == null and
            !isGlinerDecisionCandidate(&existing) and existing.gliner_specialty_profile == null)
        {
            if (!existing.laya_declared or !existing.hasCapability("typed_decisions") or existing.hasTask("decide")) return;

            // Keep the published manifest's other fields intact. Re-synthesizing
            // it would discard model-specific metadata supplied by its author.
            const original = try Dir.cwd().readFileAlloc(io, existing.model_manifest_path.?, self.allocator, .limited(c_file.default_read_file_max_bytes));
            defer self.allocator.free(original);
            const updated = try addDecideTaskToManifest(self.allocator, original);
            defer self.allocator.free(updated);
            try download.writeManagedArtifactAndUpdatePlan(self.allocator, io, dest_dir, "model_manifest.json", updated);
            return;
        }

        const manifest_json = try synthesizePulledModelManifestJsonFromPlan(self.allocator, dest_dir, tasks_csv, capabilities_csv);
        defer self.allocator.free(manifest_json);
        try download.writeManagedArtifactAndUpdatePlan(
            self.allocator,
            io,
            dest_dir,
            "model_manifest.json",
            manifest_json,
        );
    }

    fn addDecideTaskToManifest(allocator: std.mem.Allocator, original: []const u8) ![]u8 {
        var arena = std.heap.ArenaAllocator.init(allocator);
        defer arena.deinit();
        const a = arena.allocator();
        var parsed = try std.json.parseFromSlice(std.json.Value, a, original, .{});
        defer parsed.deinit();
        if (parsed.value != .object) return error.InvalidModelManifest;
        if (parsed.value.object.getPtr("tasks")) |tasks| {
            if (tasks.* != .array) return error.InvalidModelManifest;
            try tasks.array.append(.{ .string = "decide" });
        } else {
            var tasks: std.array_list.Managed(std.json.Value) = .init(a);
            try tasks.append(.{ .string = "decide" });
            try parsed.value.object.put(a, "tasks", .{ .array = tasks });
        }
        return std.json.Stringify.valueAlloc(allocator, parsed.value, .{});
    }

    fn resolveModelsDirForWriteAlloc(allocator: std.mem.Allocator, io: std.Io, models_dir: []const u8) ![]u8 {
        if (Dir.cwd().access(io, models_dir, .{})) |_| {
            return try allocator.dupe(u8, models_dir);
        } else |_| {}

        var link_buf: [std.posix.PATH_MAX]u8 = undefined;
        const link_len = Dir.cwd().readLink(io, models_dir, &link_buf) catch {
            return try allocator.dupe(u8, models_dir);
        };
        const link_target = link_buf[0..link_len];
        const resolved_target = if (std.fs.path.isAbsolute(link_target))
            try allocator.dupe(u8, link_target)
        else
            try std.fs.path.join(allocator, &.{ std.fs.path.dirname(models_dir) orelse ".", link_target });
        errdefer allocator.free(resolved_target);
        try std.Io.Dir.cwd().createDirPath(io, resolved_target);
        return resolved_target;
    }

    fn formatBytes(value: u64, buf: *[32]u8) []const u8 {
        const kib = 1024.0;
        const mib = 1024.0 * 1024.0;
        const gib = 1024.0 * 1024.0 * 1024.0;
        const amount = @as(f64, @floatFromInt(value));
        if (amount >= gib) {
            return std.fmt.bufPrint(buf, "{d:.1} GiB", .{amount / gib}) catch "0 B";
        }
        if (amount >= mib) {
            return std.fmt.bufPrint(buf, "{d:.1} MiB", .{amount / mib}) catch "0 B";
        }
        if (amount >= kib) {
            return std.fmt.bufPrint(buf, "{d:.1} KiB", .{amount / kib}) catch "0 B";
        }
        return std.fmt.bufPrint(buf, "{d} B", .{value}) catch "0 B";
    }

    fn formatDurationNs(value_ns: i128, buf: *[32]u8) []const u8 {
        const seconds = @as(f64, @floatFromInt(@max(value_ns, 0))) / @as(f64, std.time.ns_per_s);
        if (seconds >= 60.0) {
            return std.fmt.bufPrint(buf, "{d:.1}m", .{seconds / 60.0}) catch "0.0s";
        }
        return std.fmt.bufPrint(buf, "{d:.1}s", .{seconds}) catch "0.0s";
    }

    fn monotonicNowNs() i128 {
        var ts: std.posix.timespec = undefined;
        return switch (std.posix.errno(std.posix.system.clock_gettime(std.posix.CLOCK.MONOTONIC, &ts))) {
            .SUCCESS => @intCast(@as(i128, ts.sec) * std.time.ns_per_s + ts.nsec),
            else => 0,
        };
    }

    /// Forwards reports to `inner` with `model` set.
    const ProgressLabeler = struct {
        inner: download.ProgressSink,
        model: []const u8,

        fn sink(self: *ProgressLabeler) download.ProgressSink {
            return .{
                .callback = if (self.inner.callback != null) forward else null,
                .context = self,
                .cancelled = self.inner.cancelled,
            };
        }

        fn forward(progress: download.DownloadProgress, raw: ?*anyopaque) void {
            const self: *ProgressLabeler = @ptrCast(@alignCast(raw.?));
            var labeled = progress;
            labeled.model = self.model;
            self.inner.callback.?(labeled, self.inner.context);
        }
    };

    const ProgressPrinter = struct {
        active_file: ?[]const u8 = null,
        started_ns: i128 = 0,

        fn onProgress(p: download.DownloadProgress, raw_ctx: ?*anyopaque) void {
            const ctx = raw_ctx orelse return;
            var self: *ProgressPrinter = @ptrCast(@alignCast(ctx));
            self.print(p);
        }

        fn print(self: *ProgressPrinter, p: download.DownloadProgress) void {
            if (self.active_file == null or !std.mem.eql(u8, self.active_file.?, p.file) or p.bytes_downloaded == 0) {
                self.active_file = p.file;
                self.started_ns = monotonicNowNs();
            }

            if (p.bytes_downloaded == 0) {
                if (p.total_bytes) |total| {
                    var total_buf: [32]u8 = undefined;
                    std.debug.print("  [{d}/{d}] {s} ({s})...\n", .{ p.files_done + 1, p.files_total, p.file, formatBytes(total, &total_buf) });
                } else {
                    std.debug.print("  [{d}/{d}] {s}...\n", .{ p.files_done + 1, p.files_total, p.file });
                }
                return;
            }

            if (p.cached) {
                var total_buf: [32]u8 = undefined;
                var elapsed_buf: [32]u8 = undefined;
                const size = p.total_bytes orelse p.bytes_downloaded;
                std.debug.print("  [{d}/{d}] {s} cached ({s}, verified in {s})\n", .{
                    p.files_done,
                    p.files_total,
                    p.file,
                    formatBytes(size, &total_buf),
                    formatDurationNs(@max(monotonicNowNs() - self.started_ns, 1), &elapsed_buf),
                });
                return;
            }

            const elapsed_ns = @max(monotonicNowNs() - self.started_ns, 1);
            const bytes_per_sec = (@as(f64, @floatFromInt(p.bytes_downloaded)) * @as(f64, std.time.ns_per_s)) / @as(f64, @floatFromInt(elapsed_ns));
            var elapsed_buf: [32]u8 = undefined;

            if (p.total_bytes) |total| {
                if (p.bytes_downloaded < total) {
                    var done_buf: [32]u8 = undefined;
                    var total_buf: [32]u8 = undefined;
                    var rate_buf: [32]u8 = undefined;
                    var eta_buf: [32]u8 = undefined;
                    const pct = (@as(f64, @floatFromInt(p.bytes_downloaded)) * 100.0) / @as(f64, @floatFromInt(total));
                    const remaining_bytes = total - p.bytes_downloaded;
                    const remaining_ns = if (bytes_per_sec > 0)
                        @as(i128, @intFromFloat((@as(f64, @floatFromInt(remaining_bytes)) / bytes_per_sec) * @as(f64, std.time.ns_per_s)))
                    else
                        0;
                    std.debug.print("  [{d}/{d}] {s} {s}/{s} ({d:.0}%) {s}/s {s} eta {s}\n", .{
                        p.files_done + 1,
                        p.files_total,
                        p.file,
                        formatBytes(p.bytes_downloaded, &done_buf),
                        formatBytes(total, &total_buf),
                        pct,
                        formatBytes(@intFromFloat(bytes_per_sec), &rate_buf),
                        formatDurationNs(elapsed_ns, &elapsed_buf),
                        formatDurationNs(remaining_ns, &eta_buf),
                    });
                    return;
                }
                var total_buf: [32]u8 = undefined;
                var rate_buf: [32]u8 = undefined;
                std.debug.print("  [{d}/{d}] {s} done ({s}, {s}/s, {s})\n", .{
                    p.files_done,
                    p.files_total,
                    p.file,
                    formatBytes(total, &total_buf),
                    formatBytes(@intFromFloat(bytes_per_sec), &rate_buf),
                    formatDurationNs(elapsed_ns, &elapsed_buf),
                });
                return;
            }

            var done_buf: [32]u8 = undefined;
            var rate_buf: [32]u8 = undefined;
            std.debug.print("  [{d}/{d}] {s} {s} {s}/s {s}\n", .{
                p.files_done + 1,
                p.files_total,
                p.file,
                formatBytes(p.bytes_downloaded, &done_buf),
                formatBytes(@intFromFloat(bytes_per_sec), &rate_buf),
                formatDurationNs(elapsed_ns, &elapsed_buf),
            });
        }
    };

    fn defaultProgress(p: download.DownloadProgress, _: ?*anyopaque) void {
        if (p.bytes_downloaded == 0) {
            if (p.total_bytes) |total| {
                var total_buf: [32]u8 = undefined;
                std.debug.print("  [{d}/{d}] {s} ({s})...\n", .{ p.files_done + 1, p.files_total, p.file, formatBytes(total, &total_buf) });
            } else {
                std.debug.print("  [{d}/{d}] {s}...\n", .{ p.files_done + 1, p.files_total, p.file });
            }
        } else if (p.cached) {
            var total_buf: [32]u8 = undefined;
            const size = p.total_bytes orelse p.bytes_downloaded;
            std.debug.print("  [{d}/{d}] {s} cached ({s})\n", .{ p.files_done, p.files_total, p.file, formatBytes(size, &total_buf) });
        } else if (p.total_bytes) |total| {
            if (p.bytes_downloaded < total) {
                var done_buf: [32]u8 = undefined;
                var total_buf: [32]u8 = undefined;
                const pct = (@as(f64, @floatFromInt(p.bytes_downloaded)) * 100.0) / @as(f64, @floatFromInt(total));
                std.debug.print("  [{d}/{d}] {s} {s}/{s} ({d:.0}%)\n", .{
                    p.files_done + 1,
                    p.files_total,
                    p.file,
                    formatBytes(p.bytes_downloaded, &done_buf),
                    formatBytes(total, &total_buf),
                    pct,
                });
                return;
            }
            var total_buf: [32]u8 = undefined;
            std.debug.print("  [{d}/{d}] {s} done ({s})\n", .{ p.files_done, p.files_total, p.file, formatBytes(total, &total_buf) });
        } else {
            var done_buf: [32]u8 = undefined;
            std.debug.print("  [{d}/{d}] {s} {s}\n", .{ p.files_done + 1, p.files_total, p.file, formatBytes(p.bytes_downloaded, &done_buf) });
        }
    }
};

fn resolvedEntryKind(dir: Dir, io: Io, entry: Dir.Entry) !std.Io.File.Kind {
    if (entry.kind != .unknown) return entry.kind;
    return (try dir.statFile(io, entry.name, .{ .follow_symlinks = false })).kind;
}

test "registry resolves unknown directory entry kinds" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "model");
    try tmp.dir.writeFile(io, .{ .sub_path = "model.gguf", .data = "model" });

    try std.testing.expectEqual(
        std.Io.File.Kind.directory,
        try resolvedEntryKind(tmp.dir, io, .{ .name = "model", .kind = .unknown, .inode = 0 }),
    );
    try std.testing.expectEqual(
        std.Io.File.Kind.file,
        try resolvedEntryKind(tmp.dir, io, .{ .name = "model.gguf", .kind = .unknown, .inode = 0 }),
    );
}

pub fn isLegacyTaskDir(name: []const u8) bool {
    return std.mem.eql(u8, name, "embedders") or
        std.mem.eql(u8, name, "chunkers") or
        std.mem.eql(u8, name, "rerankers") or
        std.mem.eql(u8, name, "generators") or
        std.mem.eql(u8, name, "classifiers") or
        std.mem.eql(u8, name, "rewriters") or
        std.mem.eql(u8, name, "memory_modules") or
        std.mem.eql(u8, name, "readers") or
        std.mem.eql(u8, name, "transcribers") or
        std.mem.eql(u8, name, "extractors");
}

fn modelKindFromManifestType(model_type: manifest_mod.ModelType) ModelKind {
    return switch (model_type) {
        .embedder => .embedder,
        .chunker => .chunker,
        .reranker => .reranker,
        .generator => .generator,
        .extractor => .extractor,
        .classifier => .classifier,
        .rewriter => .rewriter,
        .reader => .reader,
        .memory_module => .memory_module,
        .transcriber => .transcriber,
    };
}

fn inferModelKindFromPath(path: []const u8) ModelKind {
    var hinted_kind: ?ModelKind = null;
    var it = std.mem.tokenizeAny(u8, path, "/\\");
    while (it.next()) |component| {
        if (std.mem.eql(u8, component, "embedders")) return .embedder;
        if (std.mem.eql(u8, component, "chunkers")) return .chunker;
        if (std.mem.eql(u8, component, "rerankers")) return .reranker;
        if (std.mem.eql(u8, component, "generators")) return .generator;
        if (std.mem.eql(u8, component, "classifiers")) return .classifier;
        if (std.mem.eql(u8, component, "rewriters")) return .rewriter;
        if (std.mem.eql(u8, component, "memory_modules")) return .memory_module;
        if (std.mem.eql(u8, component, "readers")) return .reader;
        if (std.mem.eql(u8, component, "transcribers")) return .transcriber;
        if (std.mem.eql(u8, component, "extractors")) return .extractor;
        if (containsAsciiIgnoreCase(component, "rerank")) hinted_kind = .reranker;
    }
    return hinted_kind orelse .embedder;
}

fn containsAsciiIgnoreCase(haystack: []const u8, needle: []const u8) bool {
    if (needle.len == 0) return true;
    if (haystack.len < needle.len) return false;

    var start: usize = 0;
    while (start + needle.len <= haystack.len) : (start += 1) {
        if (std.ascii.eqlIgnoreCase(haystack[start .. start + needle.len], needle)) return true;
    }
    return false;
}

fn modelTypeName(model_type: manifest_mod.ModelType) []const u8 {
    return switch (model_type) {
        .embedder => "embedder",
        .chunker => "chunker",
        .reranker => "reranker",
        .generator => "generator",
        .extractor => "extractor",
        .classifier => "classifier",
        .rewriter => "rewriter",
        .reader => "reader",
        .memory_module => "memory_module",
        .transcriber => "transcriber",
    };
}

fn appendUniqueOwnedString(
    allocator: std.mem.Allocator,
    items: *std.ArrayListUnmanaged([]const u8),
    value: []const u8,
) !void {
    const trimmed = std.mem.trim(u8, value, &.{ ' ', '\t', '\n', '\r' });
    if (trimmed.len == 0) return;
    for (items.items) |existing| {
        if (std.mem.eql(u8, existing, trimmed)) return;
    }
    try items.append(allocator, try allocator.dupe(u8, trimmed));
}

/// True only if the actual bytes just staged to `dest_dir`/the manifest's
/// resolved paths match a reviewed row in
/// models/gliner_boundary_qualification.zig's production table exactly:
/// backbone, precision, and every one of the five weight/sidecar digests.
/// This is a deliberate, one-time file read done at pull time -- it must
/// never be called from a per-request listing path. Any missing file,
/// unrecognized architecture, or parse failure fails closed to `false`
/// rather than erroring the whole pull; a genuinely broken download is
/// caught by the normal artifact validation elsewhere.
///
/// A directory produced by `antfly-inference-gliner25-convert` carries its
/// own `gliner_boundary_bundle` receipt (`antfly_inference_bundle.json`),
/// which is the only source of truth for which precision its `model.gguf`
/// actually stores -- the manifest's `gguf_path` alone does not say. A plain
/// HuggingFace pull never writes that receipt and is always the published
/// fp32 `model.safetensors` checkpoint, so its identity is derived from that
/// file directly, unchanged from before this function recognized converted
/// bundles.
fn boundaryIdentity(allocator: std.mem.Allocator, manifest: *const manifest_mod.ModelManifest) ?boundary_bundle.Identity {
    if (manifest.gliner_architecture != .boundary) return null;
    const config = manifest.gliner_boundary_config orelse return null;
    const sidecars = manifest.boundarySidecarDigests() catch return null;
    if (manifest.gliner_boundary_bundle) |receipt| {
        const weight_path = manifest.gguf_path orelse return null;
        var region = c_file.MmapRegion.init(allocator, weight_path) catch return null;
        defer region.deinit();
        return boundary_bundle.Identity{
            .backbone = config.backbone,
            .precision = receipt.value.precision,
            .weight = boundary_bundle.Digest.of(region.data),
            .sidecars = sidecars,
        };
    }
    const weight_path = manifest.safetensors_path orelse return null;
    var reader = safetensors_mod.MMapReader.openFileAbsolute(allocator, weight_path) catch return null;
    defer reader.deinit();
    return boundary_bundle.Identity{
        .backbone = config.backbone,
        .precision = .fp32,
        .weight = boundary_bundle.Digest.ofMapped(reader.file_bytes),
        .sidecars = sidecars,
    };
}

fn boundaryIdentityIsQualified(allocator: std.mem.Allocator, manifest: *const manifest_mod.ModelManifest) bool {
    const identity = boundaryIdentity(allocator, manifest) orelse return false;
    return gliner_qualification.hasQualifiedIdentity(identity);
}

const gliner_multi_decide_weight_pin = boundary_bundle.FilePin{
    .path = "model.safetensors",
    .size_bytes = 1_149_461_028,
    .sha256 = "9efe0f88c99f2aa794452e9559dc60e98d60d9fa2bf1b60cf2710411b6da5b4e",
};
const gliner_multi_decide_sidecar_pins = [_]boundary_bundle.FilePin{
    .{ .path = "config.json", .size_bytes = 3152, .sha256 = "be5123080c0f3f01b938bc46a5dd0d7a2e515a34f6df798dfd70ed04c277c8bf" },
    .{ .path = "encoder_config/config.json", .size_bytes = 858, .sha256 = "d0ebbcb8b458e285a39e12cc315cbaf3d1c6f631e7281e6b22dd5b4071183f83" },
    .{ .path = "tokenizer.json", .size_bytes = 16035853, .sha256 = "c62446df87ae18ec98b133f8f84fc449a07cc89bbf8ef192a4cb5f9c53777a7a" },
    .{ .path = "tokenizer_config.json", .size_bytes = 646, .sha256 = "fd4a31dc2f1f17e31638c5f0e783b81cdb2fbe6bddd116a8d9e5d50d78148cf1" },
};

const boundary_decide_features = gliner_qualification.Features.initMany(&.{
    .classification_single,
    .classification_context,
    .schema_descriptions,
    .word_whitespace,
    .overlap_flat,
    .offset_utf8,
    .decoder_auto,
    .single_window,
    .confidence,
});

fn isExactMultiDecideIdentity(identity: boundary_bundle.Identity) bool {
    if (identity.backbone != .multi or identity.precision != .fp32) return false;
    identity.weight.verify(gliner_multi_decide_weight_pin) catch return false;
    for (identity.sidecars, gliner_multi_decide_sidecar_pins) |digest, pin| digest.verify(pin) catch return false;
    return true;
}

/// Publication requires the immutable multi-Decide artifact and reviewed
/// feature rows on both production backends. Repository spelling and caller
/// task/capability hints are never inputs to this decision.
fn boundaryDecisionIdentityIsQualified(allocator: std.mem.Allocator, manifest: *const manifest_mod.ModelManifest) bool {
    const identity = boundaryIdentity(allocator, manifest) orelse return false;
    if (!isExactMultiDecideIdentity(identity) or !gliner_qualification.hasQualifiedTypedDecisionIdentity(identity)) return false;
    gliner_qualification.supportsFeatures(identity, .native, boundary_decide_features) catch return false;
    gliner_qualification.supportsFeatures(identity, .metal, boundary_decide_features) catch return false;
    return true;
}

test "boundary typed decisions require exact multi-Decide identity independent of alias" {
    const sidecars = [4]boundary_bundle.Digest{
        .{ .size_bytes = 3152, .sha256 = "be5123080c0f3f01b938bc46a5dd0d7a2e515a34f6df798dfd70ed04c277c8bf".* },
        .{ .size_bytes = 858, .sha256 = "d0ebbcb8b458e285a39e12cc315cbaf3d1c6f631e7281e6b22dd5b4071183f83".* },
        .{ .size_bytes = 16035853, .sha256 = "c62446df87ae18ec98b133f8f84fc449a07cc89bbf8ef192a4cb5f9c53777a7a".* },
        .{ .size_bytes = 646, .sha256 = "fd4a31dc2f1f17e31638c5f0e783b81cdb2fbe6bddd116a8d9e5d50d78148cf1".* },
    };
    var identity = boundary_bundle.Identity{
        .backbone = .multi,
        .precision = .fp32,
        .weight = .{ .size_bytes = 1149461028, .sha256 = "9efe0f88c99f2aa794452e9559dc60e98d60d9fa2bf1b60cf2710411b6da5b4e".* },
        .sidecars = sidecars,
    };
    try std.testing.expect(isExactMultiDecideIdentity(identity));
    // multi-v1 has identical geometry and sidecar tokenizer bytes, but
    // different weights and config receipts; family similarity grants none.
    identity.weight.sha256 = "c1ff4ec0bc00031c15530b8f3c33d3677f27949e6a0cb52e1247a6224b6c5395".*;
    try std.testing.expect(!isExactMultiDecideIdentity(identity));
    identity.weight.sha256 = "9efe0f88c99f2aa794452e9559dc60e98d60d9fa2bf1b60cf2710411b6da5b4e".*;
    identity.backbone = .base;
    try std.testing.expect(!isExactMultiDecideIdentity(identity));
}

/// The published Decide contract is granted only to the reviewed checkpoint
/// bytes. Repository/path spelling is intentionally irrelevant: local copies
/// of the same immutable artifact qualify, while changed weights fail closed.
fn spanIdentity(allocator: std.mem.Allocator, manifest: *const manifest_mod.ModelManifest) ?decide_qualification.Identity {
    if (!std.mem.eql(u8, manifest.gliner_model_type, "gliner2") or manifest.gliner_architecture != .span or (!manifest.gliner_span_declared and manifest.gliner_specialty_profile == null)) return null;
    var weight: decide_qualification.Digest = undefined;
    var companion: ?decide_qualification.Digest = null;
    var inventory: decide_qualification.TensorInventory = undefined;
    if (manifest.gguf_path) |encoder_path| {
        const head_path = manifest.gliner_head_gguf_path orelse return null;
        var encoder = c_file.MmapRegion.init(allocator, encoder_path) catch return null;
        defer encoder.deinit();
        var head = c_file.MmapRegion.init(allocator, head_path) catch return null;
        defer head.deinit();
        var encoder_file = gguf_format.parse(allocator, encoder.data) catch return null;
        defer encoder_file.deinit(allocator);
        var head_file = gguf_format.parse(allocator, head.data) catch return null;
        defer head_file.deinit(allocator);
        weight = decide_qualification.Digest.of(encoder.data);
        companion = decide_qualification.Digest.of(head.data);
        inventory = .{ .count = encoder_file.tensors.len + head_file.tensors.len, .all_f32 = false };
    } else {
        const weight_path = manifest.safetensors_path orelse return null;
        var reader = safetensors_mod.MMapReader.openFileAbsolute(allocator, weight_path) catch return null;
        defer reader.deinit();
        var all_f32 = true;
        var tensors = reader.header.tensors.iterator();
        while (tensors.next()) |entry| if (entry.value_ptr.dtype != .f32) {
            all_f32 = false;
            break;
        };
        weight = decide_qualification.Digest.ofMapped(reader.file_bytes);
        inventory = .{ .count = reader.header.tensors.count(), .all_f32 = all_f32 };
    }
    const identity = decide_qualification.Identity{
        .encoder_family = switch (manifest.gliner_span_encoder_family) {
            .deberta => .deberta,
            .modern_bert => .modern_bert,
            .unknown => return null,
        },
        .geometry = .{
            .hidden_size = manifest.hidden_size,
            .intermediate_size = manifest.intermediate_size,
            .num_hidden_layers = manifest.num_hidden_layers,
            .num_attention_heads = manifest.num_attention_heads,
            .vocab_size = manifest.bert_vocab_size,
            .max_position_embeddings = manifest.max_position_embeddings,
        },
        .markers = .{
            .p = manifest.gliner_token_p,
            .c = manifest.gliner_token_c,
            .e = manifest.gliner_token_e,
            .r = manifest.gliner_token_r,
            .l = manifest.gliner_token_l,
            .sep_struct = manifest.gliner_token_sep_struct,
            .sep_text = manifest.gliner_token_sep_text,
        },
        .inventory = inventory,
        .weight = weight,
        .weight_companion = companion,
        .sidecars = .{
            .config = manifest.gliner_span_config_digest orelse return null,
            .encoder_config = manifest.gliner_span_encoder_digest orelse return null,
            .tokenizer = manifest.gliner_span_tokenizer_digest orelse return null,
            .tokenizer_config = manifest.gliner_span_tokenizer_config_digest orelse return null,
            .special_tokens_map = manifest.gliner_span_special_tokens_digest,
        },
    };
    return identity;
}

fn decideIdentity(allocator: std.mem.Allocator, manifest: *const manifest_mod.ModelManifest) ?decide_qualification.Identity {
    const identity = spanIdentity(allocator, manifest) orelse return null;
    if (decide_qualification.qualifiedVariant(identity) == null) return null;
    return identity;
}

fn decideIdentityIsQualified(allocator: std.mem.Allocator, manifest: *const manifest_mod.ModelManifest) bool {
    return decideIdentity(allocator, manifest) != null;
}

fn isKnownDecideSource(source: managed_receipt.DownloadSource) bool {
    return std.ascii.eqlIgnoreCase(source.owner, "fastino") and
        (std.ascii.eqlIgnoreCase(source.name, "GLiNER2.5-Decide") or
            std.ascii.eqlIgnoreCase(source.name, "GLiNER2.5-Decide-1B"));
}

fn isKnownDecideStagingSource(allocator: std.mem.Allocator, dest_dir: []const u8) !bool {
    var plan = try managed_receipt.loadValidatedPlan(allocator, std.Options.debug_io, dest_dir);
    defer plan.deinit();
    const source = plan.parsed.value.source orelse return false;
    return isKnownDecideSource(source);
}

fn isKnownSpecialtyStagingSource(allocator: std.mem.Allocator, dest_dir: []const u8) !bool {
    var plan = try managed_receipt.loadValidatedPlan(allocator, std.Options.debug_io, dest_dir);
    defer plan.deinit();
    const source = plan.parsed.value.source orelse return false;
    for (specialty_qualification.artifacts) |artifact| {
        const name = artifact.repository["fastino/".len..];
        if (std.ascii.eqlIgnoreCase(source.owner, "fastino") and std.ascii.eqlIgnoreCase(source.name, name)) return true;
    }
    return false;
}

fn isGlinerDecisionCandidate(manifest: *const manifest_mod.ModelManifest) bool {
    if (manifest.gliner_architecture != .span or !manifest.gliner_span_declared) return false;
    return switch (manifest.gliner_span_encoder_family) {
        .deberta, .modern_bert => true,
        .unknown => false,
    };
}

fn appendQualifiedDecisionTasks(allocator: std.mem.Allocator, qualified: bool, tasks: *std.ArrayListUnmanaged([]const u8)) !void {
    if (!qualified) return;
    try appendUniqueOwnedString(allocator, tasks, "extract");
    try appendUniqueOwnedString(allocator, tasks, "decide");
}

fn appendQualifiedDecisionCapabilities(allocator: std.mem.Allocator, qualified: bool, capabilities: *std.ArrayListUnmanaged([]const u8)) !void {
    if (!qualified) return;
    try appendUniqueOwnedString(allocator, capabilities, "classification");
    try appendUniqueOwnedString(allocator, capabilities, "typed_decisions");
}

test "GLiNER qualified Decide publication emits complete extractor contract and unqualified candidates emit none" {
    const a = std.testing.allocator;
    var tasks = std.ArrayListUnmanaged([]const u8).empty;
    defer {
        for (tasks.items) |value| a.free(value);
        tasks.deinit(a);
    }
    var capabilities = std.ArrayListUnmanaged([]const u8).empty;
    defer {
        for (capabilities.items) |value| a.free(value);
        capabilities.deinit(a);
    }
    try appendQualifiedDecisionTasks(a, false, &tasks);
    try appendQualifiedDecisionCapabilities(a, false, &capabilities);
    try std.testing.expectEqual(@as(usize, 0), tasks.items.len);
    try std.testing.expectEqual(@as(usize, 0), capabilities.items.len);
    try appendQualifiedDecisionTasks(a, true, &tasks);
    try appendQualifiedDecisionCapabilities(a, true, &capabilities);
    try std.testing.expectEqual(@as(usize, 2), tasks.items.len);
    try std.testing.expectEqualStrings("extract", tasks.items[0]);
    try std.testing.expectEqualStrings("decide", tasks.items[1]);
    try std.testing.expectEqual(@as(usize, 2), capabilities.items.len);
    try std.testing.expectEqualStrings("classification", capabilities.items[0]);
    try std.testing.expectEqualStrings("typed_decisions", capabilities.items[1]);
    try std.testing.expectEqual(manifest_mod.ModelType.extractor, manifestTypeFromTasks(tasks.items, .classifier));
}

test "GLiNER decision candidate routing follows parsed family contract instead of repository name" {
    var manifest = manifest_mod.ModelManifest{
        .allocator = std.testing.allocator,
        .gliner_architecture = .span,
        .gliner_span_declared = true,
        .gliner_span_encoder_family = .modern_bert,
    };
    try std.testing.expect(isGlinerDecisionCandidate(&manifest));
    manifest.gliner_span_encoder_family = .deberta;
    try std.testing.expect(isGlinerDecisionCandidate(&manifest));
    manifest.gliner_span_encoder_family = .unknown;
    try std.testing.expect(!isGlinerDecisionCandidate(&manifest));
    manifest.gliner_span_encoder_family = .modern_bert;
    manifest.gliner_span_declared = false;
    try std.testing.expect(!isGlinerDecisionCandidate(&manifest));
    manifest.gliner_span_declared = true;
    manifest.gliner_architecture = .boundary;
    try std.testing.expect(!isGlinerDecisionCandidate(&manifest));
}

fn appendManifestTasks(
    allocator: std.mem.Allocator,
    manifest: *const manifest_mod.ModelManifest,
    tasks: *std.ArrayListUnmanaged([]const u8),
    qualified_boundary: bool,
) !void {
    if (!manifest.hasSupportedGlinerRuntime() and !qualified_boundary) return;
    for (manifest.tasks) |task| try appendUniqueOwnedString(allocator, tasks, task);

    switch (manifest.model_type) {
        .embedder => try appendUniqueOwnedString(allocator, tasks, "embed"),
        .chunker => try appendUniqueOwnedString(allocator, tasks, "chunk"),
        .reranker => try appendUniqueOwnedString(allocator, tasks, "rerank"),
        .generator => try appendUniqueOwnedString(allocator, tasks, "generate"),
        .extractor => if (!manifest.laya_declared) try appendUniqueOwnedString(allocator, tasks, "extract"),
        .classifier => if (!manifest.laya_declared) try appendUniqueOwnedString(allocator, tasks, "classify"),
        .rewriter => try appendUniqueOwnedString(allocator, tasks, "rewrite"),
        .memory_module => try appendUniqueOwnedString(allocator, tasks, "memory_module"),
        .reader => try appendUniqueOwnedString(allocator, tasks, "read"),
        .transcriber => {
            try appendUniqueOwnedString(allocator, tasks, "transcribe");
            try appendUniqueOwnedString(allocator, tasks, "read");
        },
    }

    try appendSupplementalTasks(allocator, manifest, tasks, qualified_boundary);
}

fn appendSupplementalTasks(
    allocator: std.mem.Allocator,
    manifest: *const manifest_mod.ModelManifest,
    tasks: *std.ArrayListUnmanaged([]const u8),
    qualified_boundary: bool,
) !void {
    if (!manifest.hasSupportedGlinerRuntime() and !qualified_boundary) return;
    if (manifest.gliner_classification_head == .label_marker_mlp) {
        try appendUniqueOwnedString(allocator, tasks, "extract");
        return;
    }
    if (manifest.hasCapability("extraction")) {
        try appendUniqueOwnedString(allocator, tasks, "extract");
    }
    if (std.mem.eql(u8, manifest.gliner_model_type, "gliner2")) {
        try appendUniqueOwnedString(allocator, tasks, "extract");
    }
    if (manifest.laya_declared and manifest.hasCapability("typed_decisions")) {
        try appendUniqueOwnedString(allocator, tasks, "decide");
    }
}

test "gliner boundary registry withholds tasks until runtime support exists" {
    const allocator = std.testing.allocator;
    var declared_tasks = [_][]const u8{"extract"};
    var declared_capabilities = [_][]const u8{ "classification", "relations", "extraction" };
    var manifest = manifest_mod.ModelManifest{
        .allocator = allocator,
        .model_type = .extractor,
        .gliner_architecture = .boundary,
        .tasks = &declared_tasks,
        .capabilities = &declared_capabilities,
    };
    var tasks = std.ArrayListUnmanaged([]const u8).empty;
    defer {
        for (tasks.items) |task| allocator.free(task);
        tasks.deinit(allocator);
    }
    var capabilities = std.ArrayListUnmanaged([]const u8).empty;
    defer {
        for (capabilities.items) |capability| allocator.free(capability);
        capabilities.deinit(allocator);
    }
    // An unreviewed digest/variant: architecture is recognized as boundary,
    // but nothing established that THIS artifact matches a production row,
    // so synthesis must still withhold tasks and capabilities.
    try appendManifestTasks(allocator, &manifest, &tasks, false);
    try appendSupplementalTasks(allocator, &manifest, &tasks, false);
    try appendInferredCapabilities(allocator, &manifest, &declared_tasks, &capabilities, false);
    try std.testing.expectEqual(@as(usize, 0), tasks.items.len);
    try std.testing.expectEqual(@as(usize, 0), capabilities.items.len);
}

test "gliner boundary registry serves tasks and derived capabilities once the artifact is qualified" {
    const allocator = std.testing.allocator;
    var declared_tasks = [_][]const u8{};
    var declared_capabilities = [_][]const u8{};
    var config = gliner_boundary.HeadConfig{};
    var manifest = manifest_mod.ModelManifest{
        .allocator = allocator,
        .model_type = .extractor,
        .gliner_architecture = .boundary,
        .tasks = &declared_tasks,
        .capabilities = &declared_capabilities,
        .gliner_boundary_config = .{
            .version = gliner_boundary.config_version,
            .architecture_version = gliner_boundary.architecture_version,
            .max_len = 4096,
            .backbone = .base,
            .head = config,
            .encoder = undefined,
        },
    };
    var tasks = std.ArrayListUnmanaged([]const u8).empty;
    defer {
        for (tasks.items) |task| allocator.free(task);
        tasks.deinit(allocator);
    }
    var capabilities = std.ArrayListUnmanaged([]const u8).empty;
    defer {
        for (capabilities.items) |capability| allocator.free(capability);
        capabilities.deinit(allocator);
    }
    // Caller has independently matched this artifact's exact consumed bytes
    // against a production row (see boundaryIdentityIsQualified below); only
    // then may synthesis advertise it.
    try appendManifestTasks(allocator, &manifest, &tasks, true);
    try appendInferredCapabilities(allocator, &manifest, tasks.items, &capabilities, true);
    try std.testing.expect(taskListContains(tasks.items, "extract"));
    try std.testing.expect(taskListContains(capabilities.items, "extraction"));
    try std.testing.expect(taskListContains(capabilities.items, "classification"));
    try std.testing.expect(taskListContains(capabilities.items, "relations"));
    try std.testing.expect(taskListContains(capabilities.items, "records"));

    // A head config that genuinely disables relations/records must not
    // advertise capabilities the artifact itself does not implement.
    for (tasks.items) |task| allocator.free(task);
    tasks.clearRetainingCapacity();
    for (capabilities.items) |cap| allocator.free(cap);
    capabilities.clearRetainingCapacity();
    config.enable_relations = false;
    config.enable_records = false;
    manifest.gliner_boundary_config.?.head = config;
    try appendManifestTasks(allocator, &manifest, &tasks, true);
    try appendInferredCapabilities(allocator, &manifest, tasks.items, &capabilities, true);
    try std.testing.expect(taskListContains(tasks.items, "extract"));
    try std.testing.expect(taskListContains(capabilities.items, "extraction"));
    try std.testing.expect(!taskListContains(capabilities.items, "relations"));
    try std.testing.expect(!taskListContains(capabilities.items, "records"));
}

fn taskListContains(tasks: []const []const u8, needle: []const u8) bool {
    for (tasks) |task| {
        if (std.mem.eql(u8, task, needle)) return true;
    }
    return false;
}

fn sparse3DOutputLayoutName(layout: manifest_mod.Sparse3DOutputLayout) []const u8 {
    return switch (layout) {
        .batch_seq => "batch_seq",
        .seq_batch => "seq_batch",
    };
}

fn inferredSparse3DOutputLayout(
    manifest: *const manifest_mod.ModelManifest,
) ?manifest_mod.Sparse3DOutputLayout {
    return manifest.sparse_3d_output_layout;
}

fn appendInferredCapabilities(
    allocator: std.mem.Allocator,
    manifest: *const manifest_mod.ModelManifest,
    tasks: []const []const u8,
    capabilities: *std.ArrayListUnmanaged([]const u8),
    qualified_boundary: bool,
) !void {
    if (!manifest.hasSupportedGlinerRuntime() and !qualified_boundary) return;
    for (manifest.capabilities) |cap| try appendUniqueOwnedString(allocator, capabilities, cap);

    if (manifest.gliner_classification_head == .label_marker_mlp) {
        try appendUniqueOwnedString(allocator, capabilities, "classification");
        return;
    }

    if (taskListContains(tasks, "embed") and manifest.sparse_3d_output_layout != null) {
        try appendUniqueOwnedString(allocator, capabilities, "sparse");
    }

    // Entity extraction and classification are structural to every boundary
    // checkpoint; relations and records are declared per artifact in its own
    // reviewed config.json and only advertised when that config enables them.
    if (qualified_boundary) {
        try appendUniqueOwnedString(allocator, capabilities, "extraction");
        try appendUniqueOwnedString(allocator, capabilities, "classification");
        if (manifest.gliner_boundary_config) |config| {
            if (config.head.enable_relations) try appendUniqueOwnedString(allocator, capabilities, "relations");
            if (config.head.enable_records) try appendUniqueOwnedString(allocator, capabilities, "records");
        }
    }
}

fn appendCsvTasks(
    allocator: std.mem.Allocator,
    tasks: *std.ArrayListUnmanaged([]const u8),
    csv: []const u8,
) !void {
    var it = std.mem.tokenizeScalar(u8, csv, ',');
    while (it.next()) |raw_task| {
        try appendUniqueOwnedString(allocator, tasks, normalizeTaskHint(raw_task));
    }
}

fn normalizeTaskHint(raw_task: []const u8) []const u8 {
    return if (std.mem.eql(u8, raw_task, "embedders"))
        "embed"
    else if (std.mem.eql(u8, raw_task, "rerankers"))
        "rerank"
    else if (std.mem.eql(u8, raw_task, "chunkers"))
        "chunk"
    else if (std.mem.eql(u8, raw_task, "generators"))
        "generate"
    else if (std.mem.eql(u8, raw_task, "classifiers"))
        "classify"
    else if (std.mem.eql(u8, raw_task, "rewriters"))
        "rewrite"
    else if (std.mem.eql(u8, raw_task, "readers"))
        "read"
    else if (std.mem.eql(u8, raw_task, "transcribers"))
        "transcribe"
    else if (std.mem.eql(u8, raw_task, "extractors"))
        "extract"
    else if (std.mem.eql(u8, raw_task, "vads") or std.mem.eql(u8, raw_task, "voice-activity"))
        "vad"
    else if (std.mem.eql(u8, raw_task, "diarizers") or std.mem.eql(u8, raw_task, "diarization") or std.mem.eql(u8, raw_task, "speaker-diarization"))
        "diarize"
    else
        raw_task;
}

/// Voice activity detection models (Silero) are frame classifiers over audio.
/// They keep the classifier registry kind but advertise the `vad` task and an
/// audio input so dictation and session requests can find them.
pub const vad_task = "vad";

/// Speaker diarizers (Nemotron 3 Diarization) are audio frame classifiers
/// too, advertised with the `diarize` task.
pub const diarize_task = "diarize";

fn tasksIncludeAudioFrameClassifier(tasks: []const []const u8) bool {
    for (tasks) |task| if (std.mem.eql(u8, task, vad_task) or std.mem.eql(u8, task, diarize_task)) return true;
    return false;
}

fn appendCsvCapabilities(
    allocator: std.mem.Allocator,
    capabilities: *std.ArrayListUnmanaged([]const u8),
    csv: []const u8,
) !void {
    var it = std.mem.tokenizeScalar(u8, csv, ',');
    while (it.next()) |raw_capability| {
        try appendUniqueOwnedString(allocator, capabilities, raw_capability);
    }
}

fn appendInferredInputs(
    allocator: std.mem.Allocator,
    manifest: *const manifest_mod.ModelManifest,
    effective_type: manifest_mod.ModelType,
    inputs: *std.ArrayListUnmanaged([]const u8),
) !void {
    const gguf_projector_kind = if (manifest.gguf_projector_path) |projector_path|
        projector_format.detectPath(allocator, projector_path) catch .unknown
    else
        .unknown;
    const gguf_projector_has_image = switch (gguf_projector_kind) {
        .clip_qwen3vl_image, .clip_inkling2v_image, .clip_gemma4_image, .clip_gemma4_image_audio => true,
        else => false,
    };
    const gguf_projector_has_audio = switch (gguf_projector_kind) {
        .clip_gemma4_audio, .clip_gemma4_image_audio => true,
        else => false,
    };

    if (manifest.inputs.len > 0 and effective_type == manifest.model_type) {
        for (manifest.inputs) |input| try appendUniqueOwnedString(allocator, inputs, input);
        // Refresh manifests synthesized by older Antfly versions, which
        // treated every GGUF projector as image-only. Recognized projector
        // metadata is authoritative about the modalities it can serve.
        if (effective_type == .embedder or effective_type == .generator) {
            if (gguf_projector_has_image) try appendUniqueOwnedString(allocator, inputs, "image");
            if (gguf_projector_has_audio) try appendUniqueOwnedString(allocator, inputs, "audio");
        }
        return;
    }

    const has_visual = manifest.visual_model_path != null or
        manifest.visual_projection_path != null or
        gguf_projector_has_image or
        // Native Moondream2 checkpoints carry the vision tower in model.safetensors.
        std.mem.eql(u8, manifest.config_model_arch, "moondream1") or (manifest.isInkling2() and !manifest.usesGgufWeights()) or
        (manifest.gguf_projector_path != null and gguf_projector_kind == .unknown);
    const has_audio = manifest.audio_model_path != null or
        manifest.audio_projection_path != null or
        gguf_projector_has_audio;

    switch (effective_type) {
        .embedder => {
            try appendUniqueOwnedString(allocator, inputs, "text");
            if (has_visual) try appendUniqueOwnedString(allocator, inputs, "image");
            if (has_audio) try appendUniqueOwnedString(allocator, inputs, "audio");
        },
        .chunker, .reranker, .generator, .extractor, .classifier, .rewriter => {
            try appendUniqueOwnedString(allocator, inputs, "text");
            if (effective_type == .generator and has_visual) {
                try appendUniqueOwnedString(allocator, inputs, "image");
            }
            if (effective_type == .generator and has_audio) {
                try appendUniqueOwnedString(allocator, inputs, "audio");
            }
        },
        .memory_module => try appendUniqueOwnedString(allocator, inputs, "text"),
        .reader => try appendUniqueOwnedString(allocator, inputs, "image"),
        .transcriber => try appendUniqueOwnedString(allocator, inputs, "audio"),
    }
}

fn appendJsonString(
    buf: *std.ArrayListUnmanaged(u8),
    allocator: std.mem.Allocator,
    value: []const u8,
) !void {
    try buf.append(allocator, '"');
    for (value) |ch| {
        switch (ch) {
            '"', '\\' => {
                try buf.append(allocator, '\\');
                try buf.append(allocator, ch);
            },
            '\n' => try buf.appendSlice(allocator, "\\n"),
            '\r' => try buf.appendSlice(allocator, "\\r"),
            '\t' => try buf.appendSlice(allocator, "\\t"),
            else => {
                if (ch < 0x20) {
                    const escaped = try std.fmt.allocPrint(allocator, "\\u{X:0>4}", .{@as(u8, ch)});
                    defer allocator.free(escaped);
                    try buf.appendSlice(allocator, escaped);
                } else {
                    try buf.append(allocator, ch);
                }
            },
        }
    }
    try buf.append(allocator, '"');
}

fn appendJsonStringArray(
    buf: *std.ArrayListUnmanaged(u8),
    allocator: std.mem.Allocator,
    values: []const []const u8,
) !void {
    try buf.append(allocator, '[');
    for (values, 0..) |value, idx| {
        if (idx > 0) try buf.append(allocator, ',');
        try appendJsonString(buf, allocator, value);
    }
    try buf.append(allocator, ']');
}

fn manifestTypeFromTasks(tasks: []const []const u8, fallback: manifest_mod.ModelType) manifest_mod.ModelType {
    for (tasks) |task| {
        if (std.mem.eql(u8, task, "extract") or std.mem.eql(u8, task, "extractors")) return .extractor;
    }
    if (tasksIncludeAudioFrameClassifier(tasks)) return .classifier;
    for (tasks) |task| {
        if (std.mem.eql(u8, task, "rerank") or std.mem.eql(u8, task, "rerankers")) return .reranker;
    }
    for (tasks) |task| {
        if (std.mem.eql(u8, task, "classify") or std.mem.eql(u8, task, "classifiers")) return .classifier;
    }
    for (tasks) |task| {
        if (std.mem.eql(u8, task, "generate") or std.mem.eql(u8, task, "generators")) return .generator;
    }
    // A transcriber also serves "read" (audio documents), so it is named
    // before the reader: the other order publishes a speech model as an
    // image reader, and its audio requests are refused.
    for (tasks) |task| {
        if (std.mem.eql(u8, task, "transcribe") or std.mem.eql(u8, task, "transcribers")) return .transcriber;
    }
    for (tasks) |task| {
        if (std.mem.eql(u8, task, "read") or std.mem.eql(u8, task, "readers")) return .reader;
    }
    for (tasks) |task| {
        if (std.mem.eql(u8, task, "rewrite") or std.mem.eql(u8, task, "rewriters")) return .rewriter;
    }
    for (tasks) |task| {
        if (std.mem.eql(u8, task, "chunk") or std.mem.eql(u8, task, "chunkers")) return .chunker;
    }
    for (tasks) |task| {
        if (std.mem.eql(u8, task, "embed") or std.mem.eql(u8, task, "embedders")) return .embedder;
    }
    return fallback;
}

/// Synthesize `model_manifest.json` contents for an already-published,
/// fully-materialized model directory (as opposed to
/// `synthesizePulledModelManifestJsonFromPlan`, which reads a `pull`
/// transaction's staging plan). Exported so a local conversion tool (for
/// example `gliner25-convert`, which never goes through `pull`'s network/
/// staging path) can synthesize the same reviewed-identity-gated manifest
/// for a directory it just finished writing to disk.
pub fn synthesizePulledModelManifestJson(
    allocator: std.mem.Allocator,
    dest_dir: []const u8,
    tasks_csv: ?[]const u8,
    capabilities_csv: ?[]const u8,
) ![]u8 {
    return synthesizePulledModelManifestJsonInternal(
        allocator,
        dest_dir,
        tasks_csv,
        capabilities_csv,
        .published,
    );
}

fn synthesizePulledModelManifestJsonFromPlan(
    allocator: std.mem.Allocator,
    dest_dir: []const u8,
    tasks_csv: ?[]const u8,
    capabilities_csv: ?[]const u8,
) ![]u8 {
    return synthesizePulledModelManifestJsonInternal(
        allocator,
        dest_dir,
        tasks_csv,
        capabilities_csv,
        .staging_plan,
    );
}

const PulledManifestSource = enum { published, staging_plan };

fn qualifiedLimitsJsonAlloc(allocator: std.mem.Allocator, boundary_identity: ?@import("../models/gliner_boundary_bundle.zig").Identity, boundary_config: ?gliner_boundary.Config, decide_identity: ?decide_qualification.Identity) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Profile = struct { backend: []const u8, features: []const []const u8, lengths: gliner_qualification.LengthContract };
    var profiles: std.ArrayList(Profile) = .empty;
    if (boundary_identity) |identity| for (gliner_qualification.publishedProfiles()) |entry| {
        if (!std.meta.eql(identity, entry.identity)) continue;
        var features: std.ArrayList([]const u8) = .empty;
        var iterator = entry.features.iterator();
        while (iterator.next()) |feature| try features.append(a, @tagName(feature));
        try profiles.append(a, .{ .backend = @tagName(entry.backend), .features = features.items, .lengths = entry.lengths });
    };
    return try std.json.Stringify.valueAlloc(allocator, .{
        .profiles = profiles.items,
        .boundary_profiles_role = if (boundary_identity != null) @as(?[]const u8, "measured_coverage") else null,
        .boundary_runtime = if (boundary_identity != null and boundary_config != null) .{
            .max_body_words = boundary_config.?.max_len,
            .default_max_sequence_tokens = @import("../extractors/gliner_boundary_qualification.zig").sequenceLimit(&boundary_config.?, (@import("../architectures/gliner/boundary_engine.zig").Limits{}).max_sequence_tokens),
            .geometry_admission = "exact_model_backend_and_request_budgets",
        } else null,
        .decide = if (decide_identity) |identity| try decide_qualification.requestLimits(identity) else null,
        .span_extraction_status = if (decide_identity) |identity| if (decide_qualification.supportsSpanExtraction(identity)) @as(?[]const u8, "parity_only_no_nonempty_eval") else null else null,
        .span_windows = if (decide_identity) |identity| if (decide_qualification.supportsSpanExtraction(identity)) @import("../models/gliner_span_window_limits.zig").qualified else null else null,
        .runtime_revalidates_artifact = true,
    }, .{});
}

test "qualified limits JSON shares serving geometry and window bounds" {
    const a = std.testing.allocator;
    var boundary_config = std.mem.zeroes(gliner_boundary.Config);
    boundary_config.max_len = 4096;
    boundary_config.encoder.family = .deberta;
    const raw = try qualifiedLimitsJsonAlloc(a, gliner_qualification.fastino_gliner25_base_v1, boundary_config, decide_qualification.pinned_fp32_identity);
    defer a.free(raw);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
    defer parsed.deinit();
    const root = parsed.value.object;
    try std.testing.expect(root.get("runtime_revalidates_artifact").?.bool);
    try std.testing.expect(root.get("profiles").?.array.items.len > 0);
    try std.testing.expectEqualStrings("measured_coverage", root.get("boundary_profiles_role").?.string);
    const boundary_runtime = root.get("boundary_runtime").?.object;
    try std.testing.expectEqual(@as(i64, 4096), boundary_runtime.get("max_body_words").?.integer);
    try std.testing.expectEqual(@as(i64, 16384), boundary_runtime.get("default_max_sequence_tokens").?.integer);
    const published = root.get("decide").?.object;
    const enforced = (try decide_qualification.requestLimits(decide_qualification.pinned_fp32_identity)).?;
    try std.testing.expectEqual(@as(i64, @intCast(enforced.sequence_tokens)), published.get("sequence_tokens").?.integer);
    try std.testing.expectEqual(@as(i64, @intCast(enforced.prepared_sequences)), published.get("prepared_sequences").?.integer);
    try std.testing.expectEqualStrings("parity_only_no_nonempty_eval", root.get("span_extraction_status").?.string);
    const windows = root.get("span_windows").?.object;
    const bounds = @import("../models/gliner_span_window_limits.zig").qualified;
    try std.testing.expectEqual(@as(i64, @intCast(bounds.max_windows)), windows.get("max_windows").?.integer);
    try std.testing.expectEqual(@as(i64, @intCast(bounds.max_request_tokens)), windows.get("max_request_tokens").?.integer);
    try std.testing.expectEqual(@as(i64, @intCast(bounds.max_document_bytes)), windows.get("max_document_bytes").?.integer);
    try std.testing.expectEqual(@as(i64, @intCast(bounds.max_document_words)), windows.get("max_document_words").?.integer);
    const absent = try qualifiedLimitsJsonAlloc(a, null, null, null);
    defer a.free(absent);
    const none = try std.json.parseFromSlice(std.json.Value, a, absent, .{});
    defer none.deinit();
    try std.testing.expect(none.value.object.get("decide").? == .null);
    try std.testing.expect(none.value.object.get("span_windows").? == .null);
}

fn synthesizePulledModelManifestJsonInternal(
    allocator: std.mem.Allocator,
    dest_dir: []const u8,
    tasks_csv: ?[]const u8,
    capabilities_csv: ?[]const u8,
    source: PulledManifestSource,
) ![]u8 {
    var manifest = switch (source) {
        .published => try manifest_mod.loadFromDir(allocator, dest_dir),
        .staging_plan => try manifest_mod.loadFromManagedPlanDir(allocator, dest_dir),
    };
    defer manifest.deinit();

    // A one-time, pull-scoped check: hash the actual downloaded weight file
    // and compare it against the reviewed production table. This must never
    // run on the per-request listing path (loadListingFromDir), only here,
    // where the artifact was just staged to disk.
    const boundary_identity = boundaryIdentity(allocator, &manifest);
    const qualified_boundary = if (boundary_identity) |identity| gliner_qualification.hasQualifiedIdentity(identity) else false;
    const span_identity = spanIdentity(allocator, &manifest);
    const specialty_profile: ?specialty_qualification.Profile = if (manifest.gliner_specialty_profile != null) blk: {
        const identity = span_identity orelse return error.UnsupportedGlinerSpecialtyArtifact;
        break :blk try specialty_qualification.require(identity);
    } else null;
    if (specialty_profile == null and source == .staging_plan and try isKnownSpecialtyStagingSource(allocator, dest_dir))
        return error.UnsupportedGlinerSpecialtyArtifact;
    const decide_identity = if (span_identity) |identity| if (decide_qualification.qualifiedVariant(identity) != null) identity else null else null;
    const qualified_decide = decide_identity != null;
    const qualified_boundary_decide = boundaryDecisionIdentityIsQualified(allocator, &manifest);
    const decision_candidate = isGlinerDecisionCandidate(&manifest);
    const known_decide_source = source == .staging_plan and try isKnownDecideStagingSource(allocator, dest_dir);
    // Preserve the reviewed original Decide source's fail-closed pull
    // contract. Other valid future span-family artifacts may be installed,
    // but remain unadvertised until their exact bytes join the qualification
    // table; caller-supplied tasks/capabilities cannot bypass that gate.
    if (!qualified_decide and (known_decide_source or
        (decision_candidate and (tasks_csv != null or capabilities_csv != null))))
        return error.UnsupportedGlinerDecisionArtifact;
    if (qualified_decide) manifest.gliner_classification_head = .label_marker_mlp;

    if (!manifest.hasSupportedGlinerRuntime() and !qualified_boundary and (tasks_csv != null or capabilities_csv != null))
        return error.UnsupportedGlinerBoundaryRuntime;

    var tasks = std.ArrayListUnmanaged([]const u8).empty;
    defer {
        for (tasks.items) |task| allocator.free(task);
        tasks.deinit(allocator);
    }
    if (!decision_candidate or qualified_decide) {
        if (tasks_csv) |csv| {
            try appendCsvTasks(allocator, &tasks, csv);
            try appendSupplementalTasks(allocator, &manifest, &tasks, qualified_boundary);
        } else {
            try appendManifestTasks(allocator, &manifest, &tasks, qualified_boundary);
        }
    }
    if (qualified_decide) {
        // A newly qualified span family may still be absent from the coarse
        // pre-qualification runtime predicate above. Publish the complete
        // extractor contract from exact artifact identity, not that coarse
        // candidate check.
        try appendQualifiedDecisionTasks(allocator, true, &tasks);
    }
    if (qualified_boundary_decide) try appendUniqueOwnedString(allocator, &tasks, "decide");

    // A read-only LightOnOCR installation still loads the integrated decoder.
    // Tasks select public routes; they must not replace its runtime identity.
    const lighton_profile = manifest.isLightOnOcr3();
    if (lighton_profile) {
        for (tasks.items) |task| {
            if (!std.mem.eql(u8, task, "generate") and !std.mem.eql(u8, task, "read"))
                return error.InvalidModelManifest;
        }
    }
    const manifest_type = if (lighton_profile) .generator else manifestTypeFromTasks(tasks.items, manifest.model_type);

    var inputs = std.ArrayListUnmanaged([]const u8).empty;
    defer {
        for (inputs.items) |input| allocator.free(input);
        inputs.deinit(allocator);
    }
    if (tasksIncludeAudioFrameClassifier(tasks.items))
        try appendUniqueOwnedString(allocator, &inputs, "audio")
    else
        try appendInferredInputs(allocator, &manifest, manifest_type, &inputs);

    var capabilities = std.ArrayListUnmanaged([]const u8).empty;
    defer {
        for (capabilities.items) |cap| allocator.free(cap);
        capabilities.deinit(allocator);
    }
    if (!decision_candidate or qualified_decide) {
        try appendInferredCapabilities(allocator, &manifest, tasks.items, &capabilities, qualified_boundary);
        if (capabilities_csv) |csv| try appendCsvCapabilities(allocator, &capabilities, csv);
    }
    if (qualified_decide) {
        // A raw or old synthesized manifest may still claim NER/relations.
        // Never carry those claims forward from the zero-output 1B checkpoint.
        if (decide_identity.?.encoder_family == .modern_bert) {
            var i: usize = 0;
            while (i < capabilities.items.len) {
                const capability = capabilities.items[i];
                if (std.mem.eql(u8, capability, "named_entity_recognition") or std.mem.eql(u8, capability, "relations") or std.mem.eql(u8, capability, "extraction")) {
                    allocator.free(capabilities.orderedRemove(i));
                } else i += 1;
            }
        }
        try appendQualifiedDecisionCapabilities(allocator, true, &capabilities);
        for (tasks.items) |task| if (!std.mem.eql(u8, task, "extract") and !std.mem.eql(u8, task, "decide")) return error.InvalidModelManifest;
        for (capabilities.items) |capability| if (!std.mem.eql(u8, capability, "classification") and !std.mem.eql(u8, capability, "typed_decisions")) return error.InvalidModelManifest;
    }
    if (specialty_profile) |profile| {
        const allowed_capability = if (profile == .pii) "named_entity_recognition" else "classification";
        for (tasks.items) |task| if (!std.mem.eql(u8, task, "extract")) return error.InvalidModelManifest;
        for (capabilities.items) |capability| if (!std.mem.eql(u8, capability, allowed_capability)) return error.InvalidModelManifest;
    }
    if (qualified_boundary_decide) try appendUniqueOwnedString(allocator, &capabilities, "typed_decisions");
    // Reserved public capability: neither an alias nor a caller-supplied CSV
    // may publish it for a merely similar boundary artifact.
    // EmbeddingGemma 2 decides by embedding similarity, not typed decisions;
    // its manifest derives `decide` from the architecture itself.
    const similarity_decider = manifest.embedding_style == .embedding_gemma2 and manifest.hasCapability("embedding_similarity");
    if (!qualified_decide and !qualified_boundary_decide and !manifest.laya_declared) {
        if ((taskListContains(tasks.items, "decide") and !similarity_decider) or taskListContains(capabilities.items, "typed_decisions"))
            return error.UnsupportedGlinerDecisionArtifact;
    }

    const sparse_3d_output_layout = inferredSparse3DOutputLayout(&manifest);

    var body = std.ArrayListUnmanaged(u8).empty;
    errdefer body.deinit(allocator);

    try body.appendSlice(allocator, "{\"type\":");
    try appendJsonString(&body, allocator, modelTypeName(manifest_type));
    try body.appendSlice(allocator, ",\"tasks\":");
    try appendJsonStringArray(&body, allocator, tasks.items);

    if (capabilities.items.len > 0) {
        try body.appendSlice(allocator, ",\"capabilities\":");
        try appendJsonStringArray(&body, allocator, capabilities.items);
    }
    if (inputs.items.len > 0) {
        try body.appendSlice(allocator, ",\"inputs\":");
        try appendJsonStringArray(&body, allocator, inputs.items);
    }
    if (specialty_profile) |profile| {
        try body.appendSlice(allocator, ",\"gliner_specialty_profile\":");
        try appendJsonString(&body, allocator, @tagName(profile));
    }
    if (qualified_decide or specialty_profile == .gliguard)
        try body.appendSlice(allocator, ",\"gliner_classification_head\":\"label_marker_mlp\"");
    if (qualified_boundary or qualified_decide) {
        const limits = try qualifiedLimitsJsonAlloc(allocator, boundary_identity, manifest.gliner_boundary_config, decide_identity);
        defer allocator.free(limits);
        try body.appendSlice(allocator, ",\"qualified_limits\":");
        try body.appendSlice(allocator, limits);
    }
    if (specialty_profile != null) {
        try body.appendSlice(allocator, ",\"qualified_limits\":{\"specialty\":{\"sequence_tokens\":512,\"physical_batch_items\":");
        try body.appendSlice(allocator, "8");
        try body.appendSlice(allocator, "}}");
    }
    if (sparse_3d_output_layout) |layout| {
        try body.appendSlice(allocator, ",\"sparse_3d_output_layout\":");
        try appendJsonString(&body, allocator, sparse3DOutputLayoutName(layout));
    }
    try body.append(allocator, '}');

    return try body.toOwnedSlice(allocator);
}

/// Check if a directory is a model directory (leaf) rather than an owner directory.
/// A model dir contains config.json, tokenizer.json, genai_config.json, a GGUF file, or an onnx/ subdir.
pub fn isModelDir(io: Io, path: []const u8) bool {
    const allocator = if (build_options.link_libc) std.heap.c_allocator else std.heap.smp_allocator;
    var receipt = managed_receipt.loadValidated(allocator, io, path) catch return false;
    if (receipt) |*validated| {
        validated.deinit();
        // Receipt validation already requires at least one supported model
        // payload, including payloads nested below the model root.
        return true;
    }
    // A repository container holds installations, not model content, even
    // when one installation is named like a model subdirectory (`onnx`).
    if (install_layout.isInstallContainer(io, path)) return false;
    const publicationStable = struct {
        fn check(alloc: std.mem.Allocator, check_io: Io, model_path: []const u8) bool {
            return !download.managedDownloadPublicationBlocked(alloc, check_io, model_path);
        }
    }.check;
    const indicators = [_][]const u8{ "config.json", "tokenizer.json", "genai_config.json", "antfly_metadata.json", "document_agent.json" };
    for (indicators) |filename| {
        const file_path = std.fs.path.join(allocator, &.{ path, filename }) catch continue;
        defer allocator.free(file_path);
        var f = Dir.cwd().openFile(io, file_path, .{}) catch continue;
        f.close(io);
        return publicationStable(allocator, io, path);
    }
    // Check for a top-level model payload.
    var dir = Dir.cwd().openDir(io, path, .{ .iterate = true }) catch return false;
    defer dir.close(io);
    var iter = dir.iterate();
    while (iter.next(io) catch null) |entry| {
        const entry_kind = resolvedEntryKind(dir, io, entry) catch continue;
        if (entry_kind == .file and (std.mem.endsWith(u8, entry.name, ".gguf") or std.mem.endsWith(u8, entry.name, ".onnx")))
            return publicationStable(allocator, io, path);
    }
    // Check for onnx/ subdirectory
    const onnx_path = std.fs.path.join(allocator, &.{ path, "onnx" }) catch return false;
    defer allocator.free(onnx_path);
    var onnx_dir = Dir.cwd().openDir(io, onnx_path, .{}) catch return false;
    onnx_dir.close(io);
    return publicationStable(allocator, io, path);
}

test "parse model ref" {
    const ref = try ModelRef.parse("BAAI/bge-small-en-v1.5:i8");
    try std.testing.expectEqualStrings("BAAI", ref.owner);
    try std.testing.expectEqualStrings("bge-small-en-v1.5", ref.name);
    try std.testing.expectEqualStrings("i8", ref.variant);
}

test "parse model ref no variant" {
    const ref = try ModelRef.parse("BAAI/bge-small-en-v1.5");
    try std.testing.expectEqualStrings("BAAI", ref.owner);
    try std.testing.expectEqualStrings("bge-small-en-v1.5", ref.name);
    try std.testing.expectEqualStrings("auto", ref.variant);
}

test "parse model ref hybrid variant" {
    const ref = try ModelRef.parse("openai/clip-vit-base-patch32:hybrid");
    try std.testing.expectEqualStrings("openai", ref.owner);
    try std.testing.expectEqualStrings("clip-vit-base-patch32", ref.name);
    try std.testing.expectEqualStrings("hybrid", ref.variant);
}

test "format bytes uses scaled human-readable units" {
    var buf: [32]u8 = undefined;
    try std.testing.expectEqualStrings("999 B", ModelRegistry.formatBytes(999, &buf));
    try std.testing.expectEqualStrings("1.0 KiB", ModelRegistry.formatBytes(1024, &buf));
    try std.testing.expectEqualStrings("1.5 KiB", ModelRegistry.formatBytes(1536, &buf));
    try std.testing.expectEqualStrings("1.0 MiB", ModelRegistry.formatBytes(1024 * 1024, &buf));
    try std.testing.expectEqualStrings("1.0 GiB", ModelRegistry.formatBytes(1024 * 1024 * 1024, &buf));
}

test "format duration uses seconds then minutes" {
    var buf: [32]u8 = undefined;
    try std.testing.expectEqualStrings("0.5s", ModelRegistry.formatDurationNs(std.time.ns_per_s / 2, &buf));
    try std.testing.expectEqualStrings("59.0s", ModelRegistry.formatDurationNs(59 * std.time.ns_per_s, &buf));
    try std.testing.expectEqualStrings("1.5m", ModelRegistry.formatDurationNs(90 * std.time.ns_per_s, &buf));
}

test "discover skips empty owner subdirectories and keeps multistage readers" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "readers/monkt/paddleocr-onnx");
    try tmp.dir.writeFile(io, .{
        .sub_path = "readers/monkt/paddleocr-onnx/antfly_metadata.json",
        .data =
        \\{
        \\  "model_type": "paddleocr",
        \\  "pipeline_type": "multistage_ocr",
        \\  "stages": {}
        \\}
        ,
    });
    try tmp.dir.createDirPath(io, "readers/monkt/empty-placeholder");
    try tmp.dir.createDirPath(io, "readers/monkt/.paddleocr-onnx.antfly-download-backup");
    try tmp.dir.writeFile(io, .{
        .sub_path = "readers/monkt/.paddleocr-onnx.antfly-download-backup/antfly_metadata.json",
        .data = "{\"model_type\":\"paddleocr\",\"pipeline_type\":\"multistage_ocr\",\"stages\":{}}",
    });

    const models_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(models_dir);

    var reg = ModelRegistry.init(allocator, models_dir);
    const models = try reg.discover(io);
    defer {
        for (models) |model| {
            allocator.free(model.name);
            allocator.free(model.path);
        }
        allocator.free(models);
    }

    try std.testing.expectEqual(@as(usize, 1), models.len);
    try std.testing.expectEqualStrings("monkt/paddleocr-onnx", models[0].name);
}

test "discovery keeps listing when one model directory is malformed" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    // ONNX-only span bundle: valid. Adding safetensors without encoder
    // geometry makes the manifest unreadable.
    try tmp.dir.createDirPath(io, "acme/good-gliner");
    try tmp.dir.writeFile(io, .{ .sub_path = "acme/good-gliner/config.json", .data = "{\"model_type\":\"extractor\",\"max_width\":8}" });
    try tmp.dir.writeFile(io, .{ .sub_path = "acme/good-gliner/model.onnx", .data = "" });
    try tmp.dir.createDirPath(io, "acme/bad-gliner");
    try tmp.dir.writeFile(io, .{ .sub_path = "acme/bad-gliner/config.json", .data = "{\"model_type\":\"extractor\",\"max_width\":8}" });
    try tmp.dir.writeFile(io, .{ .sub_path = "acme/bad-gliner/model.onnx", .data = "" });
    try tmp.dir.writeFile(io, .{ .sub_path = "acme/bad-gliner/model.safetensors", .data = "" });

    const models_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(models_dir);
    var reg = ModelRegistry.init(allocator, models_dir);
    const models = try reg.discover(io);
    defer {
        for (models) |model| {
            allocator.free(model.name);
            allocator.free(model.path);
        }
        allocator.free(models);
    }

    try std.testing.expectEqual(@as(usize, 2), models.len);
    var saw_good = false;
    var saw_bad = false;
    for (models) |model| {
        if (std.mem.eql(u8, model.name, "acme/good-gliner")) {
            saw_good = true;
            try std.testing.expect(model.load_error == null);
        } else if (std.mem.eql(u8, model.name, "acme/bad-gliner")) {
            saw_bad = true;
            try std.testing.expectEqual(@as(?anyerror, error.MissingGlinerSpanEncoderConfig), model.load_error);
            try std.testing.expectEqual(ModelKind.extractor, model.kind);
        }
    }
    try std.testing.expect(saw_good and saw_bad);
}

test "shallow discovery cleans up every allocation failure" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "owner/model-a");
    try tmp.dir.writeFile(io, .{ .sub_path = "owner/model-a/config.json", .data = "{}" });
    try tmp.dir.createDirPath(io, "owner/model-b");
    try tmp.dir.writeFile(io, .{ .sub_path = "owner/model-b/config.json", .data = "{}" });

    const models_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer allocator.free(models_dir);

    const Runner = struct {
        fn run(alloc: std.mem.Allocator, root: []const u8) !void {
            var registry = ModelRegistry.init(alloc, root);
            const models = try registry.discoverShallow(std.testing.io);
            defer {
                for (models) |model| {
                    alloc.free(model.name);
                    alloc.free(model.path);
                }
                if (models.len > 0) alloc.free(models);
            }
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(allocator, Runner.run, .{models_dir});
}

test "model discovery rejects incomplete or invalid managed downloads" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "models/owner/model");
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/owner/model/config.json",
        .data = "{}",
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/owner/model/.antfly-download-in-progress",
        .data = "{\"version\":1,\"state\":\"in_progress\"}",
    });

    const model_dir = try std.fs.path.join(
        allocator,
        &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "models/owner/model" },
    );
    defer allocator.free(model_dir);
    try std.testing.expect(!isModelDir(io, model_dir));

    try tmp.dir.deleteFile(io, "models/owner/model/.antfly-download-in-progress");
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/owner/model/model.onnx",
        .data = "payload",
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/owner/model/.antfly-download-complete.json",
        .data = "{\"version\":1,\"artifacts\":[{\"path\":\"config.json\",\"size\":2},{\"path\":\"model.onnx\",\"size\":7}]}",
    });
    try std.testing.expect(isModelDir(io, model_dir));

    try tmp.dir.deleteFile(io, "models/owner/model/model.onnx");
    try std.testing.expect(!isModelDir(io, model_dir));
}

test "pull manifest synthesis operates on private staging and remains receipted" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "staging" });
    defer allocator.free(model_dir);
    try download.beginManagedDownload(allocator, io, model_dir);
    const decoder_path = try std.fs.path.join(allocator, &.{ model_dir, "model.gguf" });
    defer allocator.free(decoder_path);
    try Dir.cwd().writeFile(io, .{ .sub_path = decoder_path, .data = "decoder" });
    const plan_path = try std.fs.path.join(allocator, &.{ model_dir, download.managed_download_plan_filename });
    defer allocator.free(plan_path);
    try Dir.cwd().writeFile(io, .{
        .sub_path = plan_path,
        .data = "{\"version\":1,\"artifacts\":[{\"path\":\"model.gguf\",\"size\":7}]}",
    });

    var registry = ModelRegistry.init(allocator, model_dir);
    try registry.writePulledModelManifest(io, model_dir, "generate", null);
    var plan = try managed_receipt.loadValidatedPlan(allocator, io, model_dir);
    defer plan.deinit();
    try std.testing.expect(plan.find("model_manifest.json") != null);

    try download.completeManagedDownload(allocator, io, model_dir);
    var manifest = try manifest_mod.loadFromDir(allocator, model_dir);
    defer manifest.deinit();
    try std.testing.expectEqual(manifest_mod.ModelType.generator, manifest.model_type);
}

test "pull publishes EmbeddingGemma 2 similarity decisions without typed decisions" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "staging" });
    defer allocator.free(model_dir);
    try download.beginManagedDownload(allocator, io, model_dir);
    const config = @embedFile("../architectures/embedding_gemma2_config.json");
    const tokenizer = "{\"added_tokens\":[]}";
    for ([_][2][]const u8{
        .{ "config.json", config },
        .{ "tokenizer.json", tokenizer },
        .{ "model.safetensors", "payload" },
    }) |file| {
        const path = try std.fs.path.join(allocator, &.{ model_dir, file[0] });
        defer allocator.free(path);
        try Dir.cwd().writeFile(io, .{ .sub_path = path, .data = file[1] });
    }
    const plan_path = try std.fs.path.join(allocator, &.{ model_dir, download.managed_download_plan_filename });
    defer allocator.free(plan_path);
    const plan_json = try std.fmt.allocPrint(
        allocator,
        "{{\"version\":1,\"artifacts\":[{{\"path\":\"config.json\",\"size\":{d}}},{{\"path\":\"tokenizer.json\",\"size\":{d}}},{{\"path\":\"model.safetensors\",\"size\":7}}]}}",
        .{ config.len, tokenizer.len },
    );
    defer allocator.free(plan_json);
    try Dir.cwd().writeFile(io, .{ .sub_path = plan_path, .data = plan_json });

    var registry = ModelRegistry.init(allocator, model_dir);
    try registry.writePulledModelManifest(io, model_dir, null, null);
    var manifest = try manifest_mod.loadFromManagedPlanDir(allocator, model_dir);
    defer manifest.deinit();
    try std.testing.expectEqual(manifest_mod.EmbeddingStyle.embedding_gemma2, manifest.embedding_style);
    try std.testing.expect(manifest.hasTask("embed"));
    try std.testing.expect(manifest.hasTask("decide"));
    try std.testing.expect(manifest.hasCapability("embedding_similarity"));
    try std.testing.expect(!manifest.hasCapability("typed_decisions"));
    // Caller-supplied typed decisions stay reserved for qualified deciders.
    try std.testing.expectError(error.UnsupportedGlinerDecisionArtifact, registry.writePulledModelManifest(io, model_dir, null, "typed_decisions"));
}

test "pull upgrades a large Laya manifest without tasks and preserves metadata" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "staging" });
    defer allocator.free(model_dir);
    try download.beginManagedDownload(allocator, io, model_dir);
    const config = "{\"model_type\":\"modernbert\",\"laya\":{}}";
    const vendor_data = try allocator.alloc(u8, 4 * 1024 * 1024);
    defer allocator.free(vendor_data);
    @memset(vendor_data, 'x');
    const source_manifest = try std.fmt.allocPrint(
        allocator,
        "{{\"type\":\"classifier\",\"capabilities\":[\"classification\",\"typed_decisions\"],\"source\":{{\"vendor_field\":\"{s}\"}}}}",
        .{vendor_data},
    );
    defer allocator.free(source_manifest);
    const config_path = try std.fs.path.join(allocator, &.{ model_dir, "config.json" });
    defer allocator.free(config_path);
    try Dir.cwd().writeFile(io, .{ .sub_path = config_path, .data = config });
    const manifest_path = try std.fs.path.join(allocator, &.{ model_dir, "model_manifest.json" });
    defer allocator.free(manifest_path);
    try Dir.cwd().writeFile(io, .{ .sub_path = manifest_path, .data = source_manifest });
    const weight_path = try std.fs.path.join(allocator, &.{ model_dir, "model.safetensors" });
    defer allocator.free(weight_path);
    try Dir.cwd().writeFile(io, .{ .sub_path = weight_path, .data = "payload" });
    const plan_path = try std.fs.path.join(allocator, &.{ model_dir, download.managed_download_plan_filename });
    defer allocator.free(plan_path);
    const plan_json = try std.fmt.allocPrint(
        allocator,
        "{{\"version\":1,\"artifacts\":[{{\"path\":\"config.json\",\"size\":{d}}},{{\"path\":\"model_manifest.json\",\"size\":{d}}},{{\"path\":\"model.safetensors\",\"size\":7}}]}}",
        .{ config.len, source_manifest.len },
    );
    defer allocator.free(plan_json);
    try Dir.cwd().writeFile(io, .{ .sub_path = plan_path, .data = plan_json });

    var registry = ModelRegistry.init(allocator, model_dir);
    try registry.writePulledModelManifest(io, model_dir, null, null);
    var manifest = try manifest_mod.loadFromManagedPlanDir(allocator, model_dir);
    defer manifest.deinit();
    try std.testing.expect(manifest.hasTask("decide"));
    const first = try Dir.cwd().readFileAlloc(io, manifest.model_manifest_path.?, allocator, .limited(c_file.default_read_file_max_bytes));
    defer allocator.free(first);
    try std.testing.expect(std.mem.indexOf(u8, first, "\"vendor_field\":\"xxxx") != null);

    try registry.writePulledModelManifest(io, model_dir, null, null);
    const second = try Dir.cwd().readFileAlloc(io, manifest.model_manifest_path.?, allocator, .limited(c_file.default_read_file_max_bytes));
    defer allocator.free(second);
    try std.testing.expectEqualStrings(first, second);
    var plan = try managed_receipt.loadValidatedPlan(allocator, io, model_dir);
    defer plan.deinit();
    try std.testing.expect(plan.find("model_manifest.json") != null);
}

test "decision task augmentation keeps existing manifest tasks" {
    const source = "{\"type\":\"classifier\",\"tasks\":[\"extract\"],\"capabilities\":[\"typed_decisions\"]}";
    const updated = try ModelRegistry.addDecideTaskToManifest(std.testing.allocator, source);
    defer std.testing.allocator.free(updated);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, updated, .{});
    defer parsed.deinit();
    const tasks = parsed.value.object.get("tasks").?.array.items;
    try std.testing.expectEqual(@as(usize, 2), tasks.len);
    try std.testing.expectEqualStrings("extract", tasks[0].string);
    try std.testing.expectEqualStrings("decide", tasks[1].string);
}

test "managed discovery recognizes receipted nested payloads" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "model/artifacts");
    try tmp.dir.writeFile(io, .{ .sub_path = "model/artifacts/model.gguf", .data = "decoder" });
    try tmp.dir.writeFile(io, .{
        .sub_path = "model/.antfly-download-complete.json",
        .data = "{\"version\":1,\"artifacts\":[{\"path\":\"artifacts/model.gguf\",\"size\":7}]}",
    });
    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "model" });
    defer allocator.free(model_dir);
    try std.testing.expect(isModelDir(io, model_dir));
}

test "managed discovery preserves distinct receipt request names for coexisting variants" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "models/owner/model--antfly-0123456789abcdef");
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/owner/model--antfly-0123456789abcdef/model.gguf",
        .data = "decoder",
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/owner/model--antfly-0123456789abcdef/.antfly-download-complete.json",
        .data =
        \\{"version":2,"source":{"owner":"owner","name":"model","variant":"gguf:Q4_K_M"},"artifacts":[{"path":"model.gguf","size":7}]}
        ,
    });
    try tmp.dir.createDirPath(io, "models/owner/model--antfly-fedcba9876543210");
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/owner/model--antfly-fedcba9876543210/model.gguf",
        .data = "decoder",
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/owner/model--antfly-fedcba9876543210/.antfly-download-complete.json",
        .data =
        \\{"version":2,"source":{"owner":"owner","name":"model","variant":"gguf:Q8_0"},"artifacts":[{"path":"model.gguf","size":7}]}
        ,
    });
    try tmp.dir.createDirPath(io, "models/owner/auto-model");
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/owner/auto-model/model.gguf",
        .data = "decoder",
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/owner/auto-model/.antfly-download-complete.json",
        .data =
        \\{"version":2,"source":{"owner":"owner","name":"auto-model","variant":"auto"},"artifacts":[{"path":"model.gguf","size":7}]}
        ,
    });

    const models_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "models" });
    defer allocator.free(models_dir);
    var registry = ModelRegistry.init(allocator, models_dir);
    const models = try registry.discoverShallow(io);
    defer {
        for (models) |model| {
            allocator.free(model.name);
            allocator.free(model.path);
        }
        allocator.free(models);
    }

    try std.testing.expectEqual(@as(usize, 3), models.len);
    var saw_q4 = false;
    var saw_q8 = false;
    var saw_auto = false;
    for (models) |model| {
        saw_q4 = saw_q4 or std.mem.eql(u8, model.name, "owner/model:gguf:Q4_K_M");
        saw_q8 = saw_q8 or std.mem.eql(u8, model.name, "owner/model:gguf:Q8_0");
        saw_auto = saw_auto or std.mem.eql(u8, model.name, "owner/auto-model");
    }
    try std.testing.expect(saw_q4);
    try std.testing.expect(saw_q8);
    try std.testing.expect(saw_auto);
}

test "synthesized pulled manifest marks splade embedders as sparse" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "models/sparse-encoder-testing/splade-bert-tiny-nq-onnx/onnx");
    try tmp.dir.createDirPath(io, "models/sparse-encoder-testing/splade-bert-tiny-nq-onnx/1_SpladePooling");
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/sparse-encoder-testing/splade-bert-tiny-nq-onnx/config.json",
        .data = "{\"model_type\":\"bert\"}",
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/sparse-encoder-testing/splade-bert-tiny-nq-onnx/onnx/model.onnx",
        .data = "",
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/sparse-encoder-testing/splade-bert-tiny-nq-onnx/1_SpladePooling/config.json",
        .data = "{}",
    });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "models/sparse-encoder-testing/splade-bert-tiny-nq-onnx" });
    defer allocator.free(model_dir);

    const manifest_json = try synthesizePulledModelManifestJson(allocator, model_dir, "embed", null);
    defer allocator.free(manifest_json);

    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"type\":\"embedder\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"tasks\":[\"embed\"]") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"capabilities\":[\"sparse\"]") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"sparse_3d_output_layout\":\"batch_seq\"") != null);
}

test "synthesized pulled manifest accepts plural task directory hints" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "models/florence-reader");
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/florence-reader/config.json",
        .data = "{\"model_type\":\"florence2\"}",
    });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "models/florence-reader" });
    defer allocator.free(model_dir);

    const manifest_json = try synthesizePulledModelManifestJson(allocator, model_dir, "readers", null);
    defer allocator.free(manifest_json);

    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"type\":\"reader\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"tasks\":[\"read\"]") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"inputs\":[\"image\"]") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"capabilities\"") == null);
}

test "synthesized pulled manifest keeps a speech model a transcriber without a task hint" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "models/whisper-tiny");
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/whisper-tiny/config.json",
        .data = "{\"model_type\":\"whisper\"}",
    });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "models/whisper-tiny" });
    defer allocator.free(model_dir);

    const manifest_json = try synthesizePulledModelManifestJson(allocator, model_dir, null, null);
    defer allocator.free(manifest_json);

    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"type\":\"transcriber\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"tasks\":[\"transcribe\",\"read\"]") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"inputs\":[\"audio\"]") != null);
}

test "synthesized pulled manifest records a vad task as an audio classifier" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "models/silero-vad/onnx");
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/silero-vad/config.json",
        .data = "{}",
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "models/silero-vad/onnx/model.onnx", .data = "" });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "models/silero-vad" });
    defer allocator.free(model_dir);

    const manifest_json = try synthesizePulledModelManifestJson(allocator, model_dir, "vad", null);
    defer allocator.free(manifest_json);

    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"type\":\"classifier\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"tasks\":[\"vad\"]") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"inputs\":[\"audio\"]") != null);
    try std.testing.expectEqualStrings("vad", normalizeTaskHint("vads"));
}

test "synthesized pulled manifest keeps generate read gguf as generator" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "models/google/gemma-4-E4B-it-qat-q4_0-gguf");
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/google/gemma-4-E4B-it-qat-q4_0-gguf/gemma-4-E4B_q4_0-it.gguf",
        .data = "",
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/google/gemma-4-E4B-it-qat-q4_0-gguf/gemma-4-E4B-it-mmproj.gguf",
        .data = "",
    });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "models/google/gemma-4-E4B-it-qat-q4_0-gguf" });
    defer allocator.free(model_dir);

    const manifest_json = try synthesizePulledModelManifestJson(allocator, model_dir, "generate,read", "text,image,audio");
    defer allocator.free(manifest_json);

    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"type\":\"generator\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"tasks\":[\"generate\",\"read\"]") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"capabilities\":[\"text\",\"image\",\"audio\"]") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"inputs\":[\"text\",\"image\"]") != null);
}

test "synthesized pulled manifest infers a multimodal decoder GGUF as generator" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "models/ggml-org/gemma-4-E4B-it-GGUF");
    const metadata = [_]gguf_format.MetadataEntry{
        .{ .key = "general.architecture", .value = .{ .string = "gemma4" } },
    };
    var layout = try gguf_writer.buildLayout(allocator, &metadata, &.{});
    defer layout.deinit(allocator);
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/ggml-org/gemma-4-E4B-it-GGUF/gemma-4-E4B-it-Q4_0.gguf",
        .data = layout.header_bytes,
    });
    const projector_metadata = [_]gguf_format.MetadataEntry{
        .{ .key = "general.architecture", .value = .{ .string = "clip" } },
        .{ .key = "clip.vision.projector_type", .value = .{ .string = "gemma4v" } },
        .{ .key = "clip.audio.projector_type", .value = .{ .string = "gemma4a" } },
    };
    var projector_layout = try gguf_writer.buildLayout(allocator, &projector_metadata, &.{});
    defer projector_layout.deinit(allocator);
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/ggml-org/gemma-4-E4B-it-GGUF/mmproj-gemma-4-E4B-it-Q8_0.gguf",
        .data = projector_layout.header_bytes,
    });

    const model_dir = try std.fs.path.join(allocator, &.{
        ".zig-cache",
        "tmp",
        tmp.sub_path[0..],
        "models/ggml-org/gemma-4-E4B-it-GGUF",
    });
    defer allocator.free(model_dir);

    const manifest_json = try synthesizePulledModelManifestJson(allocator, model_dir, null, null);
    defer allocator.free(manifest_json);

    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"type\":\"generator\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"tasks\":[\"generate\"]") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"inputs\":[\"text\",\"image\",\"audio\"]") != null);

    try tmp.dir.writeFile(io, .{
        .sub_path = "models/ggml-org/gemma-4-E4B-it-GGUF/model_manifest.json",
        .data = "{\"type\":\"generator\",\"tasks\":[\"generate\"],\"inputs\":[\"text\",\"image\"]}",
    });
    const upgraded_json = try synthesizePulledModelManifestJson(allocator, model_dir, "generate", null);
    defer allocator.free(upgraded_json);
    try std.testing.expect(std.mem.indexOf(u8, upgraded_json, "\"inputs\":[\"text\",\"image\",\"audio\"]") != null);
}

test "synthesized pulled manifest treats rerank-named sequence classifiers as rerankers" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "models/mixedbread-ai/mxbai-rerank-base-v1/onnx");
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/mixedbread-ai/mxbai-rerank-base-v1/config.json",
        .data = "{\"architectures\":[\"XLMRobertaForSequenceClassification\"],\"model_type\":\"xlm-roberta\"}",
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/mixedbread-ai/mxbai-rerank-base-v1/onnx/model.onnx",
        .data = "",
    });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "models/mixedbread-ai/mxbai-rerank-base-v1" });
    defer allocator.free(model_dir);

    const manifest_json = try synthesizePulledModelManifestJson(allocator, model_dir, null, null);
    defer allocator.free(manifest_json);

    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"type\":\"reranker\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"tasks\":[\"rerank\"]") != null);
}

test "synthesized pulled manifest preserves explicit sparse capability" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "models/plain-embedder/onnx");
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/plain-embedder/config.json",
        .data = "{\"model_type\":\"bert\"}",
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/plain-embedder/onnx/model.onnx",
        .data = "",
    });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "models/plain-embedder" });
    defer allocator.free(model_dir);

    const manifest_json = try synthesizePulledModelManifestJson(allocator, model_dir, "embed", "sparse");
    defer allocator.free(manifest_json);

    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"capabilities\":[\"sparse\"]") != null);
}

test "synthesized pulled manifest does not infer sparse from path name alone" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(io, "models/not-really-splade/onnx");
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/not-really-splade/config.json",
        .data = "{\"model_type\":\"bert\"}",
    });
    try tmp.dir.writeFile(io, .{
        .sub_path = "models/not-really-splade/onnx/model.onnx",
        .data = "",
    });

    const model_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "models/not-really-splade" });
    defer allocator.free(model_dir);

    const manifest_json = try synthesizePulledModelManifestJson(allocator, model_dir, "embed", null);
    defer allocator.free(manifest_json);

    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"type\":\"embedder\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"capabilities\"") == null);
}

fn isManagedVariantInstallLeaf(requested_name: []const u8, candidate: []const u8) bool {
    return install_layout.isLegacyVariantLeaf(requested_name, candidate);
}

/// Resolve a legacy model name by variant suffix.
/// If `requested` isn't found in the directory, looks for sibling entries
/// prefixed with "requested-" and accepts only a single matching directory.
/// Managed variant directories are deliberately excluded: their suffix is an
/// opaque cache hash, and validated receipt identities must resolve them.
/// `requested` may include an owner directory (for example `owner/model`).
/// Returns null only for a missing directory or missing match; allocation and
/// directory iteration failures remain actionable to callers.
pub fn resolveVariant(allocator: std.mem.Allocator, io: Io, models_dir: []const u8, requested: []const u8) !?[]const u8 {
    const requested_dir = std.fs.path.dirname(requested);
    const requested_name = std.fs.path.basename(requested);
    const prefix = try std.fmt.allocPrint(allocator, "{s}-", .{requested_name});
    defer allocator.free(prefix);

    const search_dir = if (requested_dir) |relative_dir|
        try std.fs.path.join(allocator, &.{ models_dir, relative_dir })
    else
        try allocator.dupe(u8, models_dir);
    defer allocator.free(search_dir);

    var dir = Dir.cwd().openDir(io, search_dir, .{ .iterate = true }) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    defer dir.close(io);

    var best_name: ?[]const u8 = null;
    defer if (best_name) |name| allocator.free(name);

    var iter = dir.iterate();
    while (try iter.next(io)) |entry| {
        const entry_kind = resolvedEntryKind(dir, io, entry) catch |err| switch (err) {
            error.FileNotFound => continue,
            else => return err,
        };
        if (entry_kind != .directory) continue;
        if (std.mem.startsWith(u8, entry.name, prefix) and
            !isManagedVariantInstallLeaf(requested_name, entry.name))
        {
            const candidate = try std.fs.path.join(allocator, &.{ search_dir, entry.name });
            defer allocator.free(candidate);
            if (!isModelDir(io, candidate)) continue;
            if (best_name != null) return error.AmbiguousModelIdentifier;
            best_name = try allocator.dupe(u8, entry.name);
        }
    }

    if (best_name) |bn| {
        return try std.fs.path.join(allocator, &.{ search_dir, bn });
    }
    return null;
}

test "resolveVariant preserves allocation failure" {
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    try std.testing.expectError(
        error.OutOfMemory,
        resolveVariant(failing.allocator(), std.testing.io, "/models", "acme/model"),
    );
}

test "resolveVariant treats a missing model directory as no match" {
    try std.testing.expect(try resolveVariant(
        std.testing.allocator,
        std.testing.io,
        "/definitely-not-an-antfly-model-directory",
        "acme/model",
    ) == null);
}

test "parse hf: prefix" {
    const ref = try ModelRef.parse("hf:BAAI/bge-small-en-v1.5:i8");
    try std.testing.expectEqualStrings("BAAI", ref.owner);
    try std.testing.expectEqualStrings("bge-small-en-v1.5", ref.name);
    try std.testing.expectEqualStrings("i8", ref.variant);
}

test "parse hf: prefix no variant" {
    const ref = try ModelRef.parse("hf:BAAI/bge-small-en-v1.5");
    try std.testing.expectEqualStrings("BAAI", ref.owner);
    try std.testing.expectEqualStrings("bge-small-en-v1.5", ref.name);
    try std.testing.expectEqualStrings("auto", ref.variant);
}

test "parse invalid ref" {
    const result = ModelRef.parse("no-slash");
    try std.testing.expectError(error.InvalidModelRef, result);
    try std.testing.expectError(error.InvalidModelRef, ModelRef.parse("../outside:gguf"));
    try std.testing.expectError(error.InvalidModelRef, ModelRef.parse("owner/nested/model:gguf"));
    try std.testing.expectError(error.InvalidModelRef, ModelRef.parse("owner/model:"));
    try std.testing.expectError(error.InvalidModelRef, ModelRef.parse("../model"));
    try std.testing.expectError(error.InvalidModelRef, ModelRef.parse("owner/../model"));
    try std.testing.expectError(error.InvalidModelRef, ModelRef.parse("owner/model/extra"));
    try std.testing.expectError(error.InvalidModelRef, ModelRef.parse("owner\\escape/model"));
    try std.testing.expectError(error.InvalidModelRef, ModelRef.parse("owner/model:gguf/escape"));
    try std.testing.expectError(error.InvalidModelRef, ModelRef.parse("owner/model:q4::extra"));
    try std.testing.expectError(error.InvalidModelRef, ModelRef.parse("owner/model:.."));
}

test "model variants use the public request identifier grammar" {
    try std.testing.expect(modelVariantIsSafe("auto"));
    try std.testing.expect(modelVariantIsSafe("gguf:Q4_K_M"));
    try std.testing.expect(!modelVariantIsSafe(""));
    try std.testing.expect(!modelVariantIsSafe("gguf/escape"));
    try std.testing.expect(!modelVariantIsSafe("gguf\\escape"));
    try std.testing.expect(!modelVariantIsSafe("q4::extra"));
    try std.testing.expect(!modelVariantIsSafe(".."));
    try std.testing.expect(!modelVariantIsSafe("q4\n"));
}

test "explicit model variants use distinct stable install directories" {
    const allocator = std.testing.allocator;
    const q4 = try modelInstallDirAlloc(allocator, "/models", try ModelRef.parse("owner/model:gguf:Q4_K_M"));
    defer allocator.free(q4);
    const q8 = try modelInstallDirAlloc(allocator, "/models", try ModelRef.parse("owner/model:gguf:Q8_0"));
    defer allocator.free(q8);
    const auto = try modelInstallDirAlloc(allocator, "/models", try ModelRef.parse("owner/model"));
    defer allocator.free(auto);

    try std.testing.expect(!std.mem.eql(u8, q4, q8));
    // One container per repository; readable installation names inside it.
    const colon = "%3A";
    try std.testing.expectEqualStrings("/models/owner/model/gguf" ++ colon ++ "Q4_K_M", q4);
    try std.testing.expectEqualStrings("/models/owner/model/default", auto);

    // Pre-container locations remain resolvable until migrated.
    const legacy_q4 = try legacyModelInstallDirAlloc(allocator, "/models", try ModelRef.parse("owner/model:gguf:Q4_K_M"));
    defer allocator.free(legacy_q4);
    try std.testing.expect(std.mem.startsWith(u8, legacy_q4, "/models/owner/model--antfly-"));
}

test "discovery and selection resolve installations inside repository containers" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const models = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "models" });
    defer a.free(models);
    for ([_]struct { dir: []const u8, variant: []const u8 }{
        .{ .dir = "models/owner/model/default", .variant = "auto" },
        .{ .dir = "models/owner/model/onnx", .variant = "onnx" },
    }) |install| {
        try tmp.dir.createDirPath(io, install.dir);
        var path_buf: [256]u8 = undefined;
        try tmp.dir.writeFile(io, .{ .sub_path = try std.fmt.bufPrint(&path_buf, "{s}/model.onnx", .{install.dir}), .data = "onnx" });
        var receipt_buf: [512]u8 = undefined;
        const receipt = try std.fmt.bufPrint(&receipt_buf,
            \\{{"version":2,"source":{{"owner":"owner","name":"model","variant":"{s}"}},"artifacts":[{{"path":"model.onnx","size":4}}]}}
        , .{install.variant});
        try tmp.dir.writeFile(io, .{ .sub_path = try std.fmt.bufPrint(&path_buf, "{s}/" ++ managed_receipt.complete_filename, .{install.dir}), .data = receipt });
    }

    var reg = ModelRegistry.init(a, models);
    defer reg.deinit();
    const found = try reg.discoverInstallations(io);
    defer {
        for (found) |entry| {
            a.free(entry.name);
            a.free(entry.path);
        }
        a.free(found);
    }
    // Both installations are models; the container named like model content is not.
    try std.testing.expectEqual(@as(usize, 2), found.len);

    // The bare repository selector belongs to the default installation; the
    // explicit variant keeps its qualified selector.
    const bare = (try resolveInstalledModelSelector(a, io, models, "owner/model", null)).?;
    defer a.free(bare);
    try std.testing.expect(std.mem.endsWith(u8, bare, "owner/model/default"));
    const trailing = try std.fmt.allocPrint(a, "{s}/", .{models});
    defer a.free(trailing);
    const trailing_bare = (try resolveInstalledModelSelector(a, io, trailing, "owner/model", null)).?;
    defer a.free(trailing_bare);
    try std.testing.expectEqualStrings(bare, trailing_bare);
    const qualified = (try resolveInstalledModelSelector(a, io, models, "owner/model:onnx", null)).?;
    defer a.free(qualified);
    try std.testing.expect(std.mem.endsWith(u8, qualified, "owner/model/onnx"));

    const container = try std.fs.path.join(a, &.{ models, "owner/model" });
    defer a.free(container);
    try std.testing.expect(!isModelDir(io, container));
    const installed = (try installedModelDirAlloc(a, io, models, try ModelRef.parse("owner/model:onnx"))).?;
    defer a.free(installed);
    try std.testing.expect(std.mem.endsWith(u8, installed, "owner/model/onnx"));
}

test "bare model resolution checks receipt ownership and accepts a hand-placed default" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer a.free(root);
    const leaf = "acme/model/default";
    try tmp.dir.createDirPath(io, leaf);
    try tmp.dir.writeFile(io, .{ .sub_path = leaf ++ "/README", .data = "notes" });
    try std.testing.expect(try defaultModelDirAlloc(a, io, root, "acme/model") == null);
    try tmp.dir.writeFile(io, .{ .sub_path = leaf ++ "/model.onnx", .data = "onnx" });
    const manual = (try defaultModelDirAlloc(a, io, root, "acme/model")).?;
    defer a.free(manual);
    for ([_][]const u8{ "gguf", "auto" }) |variant| {
        const receipt = try std.fmt.allocPrint(a,
            \\{{"version":2,"source":{{"owner":"acme","name":"model","variant":"{s}"}},"artifacts":[{{"path":"model.onnx","size":4}}]}}
        , .{variant});
        defer a.free(receipt);
        try tmp.dir.writeFile(io, .{ .sub_path = leaf ++ "/" ++ managed_receipt.complete_filename, .data = receipt });
        const managed = try defaultModelDirAlloc(a, io, root, "acme/model");
        defer if (managed) |path| a.free(path);
        if (std.mem.eql(u8, variant, "auto")) try std.testing.expectEqualStrings(manual, managed.?) else try std.testing.expect(managed == null);
    }
}

test "resolveVariant ignores opaque managed variant install hashes" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "models/owner/model--antfly-0123456789abcdef");

    const models_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "models" });
    defer allocator.free(models_dir);
    try std.testing.expect(try resolveVariant(allocator, io, models_dir, "owner/model") == null);
}

test "resolveVariant retains legacy suffix resolution" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "models/owner/model-q4_0");
    try tmp.dir.writeFile(io, .{ .sub_path = "models/owner/model-q4_0/model.gguf", .data = "weights" });

    const models_dir = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "models" });
    defer allocator.free(models_dir);
    const resolved = (try resolveVariant(allocator, io, models_dir, "owner/model")) orelse
        return error.ExpectedVariantResolution;
    defer allocator.free(resolved);

    const expected = try std.fs.path.join(allocator, &.{ models_dir, "owner", "model-q4_0" });
    defer allocator.free(expected);
    try std.testing.expectEqualStrings(expected, resolved);
}

test "pull preserves the pinned Qwen3 BF16 executable profile through manifest finalization" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const model_dir = try std.fs.path.join(alloc, &.{ ".zig-cache", "tmp", tmp.sub_path[0..], "staging" });
    defer alloc.free(model_dir);
    try download.beginManagedDownload(alloc, io, model_dir);
    const config_path = try std.fs.path.join(alloc, &.{ model_dir, "model.safetensors" });
    defer alloc.free(config_path);
    try Dir.cwd().writeFile(io, .{ .sub_path = config_path, .data = "payload" });
    const plan_path = try std.fs.path.join(alloc, &.{ model_dir, download.managed_download_plan_filename });
    defer alloc.free(plan_path);
    try Dir.cwd().writeFile(io, .{
        .sub_path = plan_path,
        .data = "{\"version\":2,\"source\":{\"owner\":\"Qwen\",\"name\":\"Qwen3-Embedding-0.6B\",\"variant\":\"bf16-safetensors-bundle-v1\"},\"artifacts\":[{\"path\":\"model.safetensors\",\"size\":7}]}",
    });
    const manifest = qwen3_embedding_catalog.bundles[2].generated_model_manifest.?;
    try download.writeManagedArtifactAndUpdatePlan(alloc, io, model_dir, "model_manifest.json", manifest);
    var registry = ModelRegistry.init(alloc, model_dir);
    try registry.writePulledModelManifest(io, model_dir, null, null);
    var plan = try managed_receipt.loadValidatedPlan(alloc, io, model_dir);
    defer plan.deinit();
    const artifact = plan.find("model_manifest.json").?;
    try std.testing.expectEqual(manifest.len, artifact.size);
    try std.testing.expectEqualStrings(qwen3_embedding_catalog.gguf_bundle_model_manifest_sha256, artifact.sha256.?);
    var loaded = try manifest_mod.loadFromManagedPlanDir(alloc, model_dir);
    defer loaded.deinit();
    try std.testing.expectEqual(manifest_mod.ModelType.embedder, loaded.model_type);
    try std.testing.expect(loaded.embedding_profile.isResolved());
    try std.testing.expectEqual(manifest_mod.PoolingStrategy.last, loaded.pooling);
}

test "model refs accept independent formats and revisions" {
    for ([_][]const u8{ "BAAI/bge-m3@main", "BAAI/bge-m3:onnx@feature/export", "BAAI/bge-m3:onnx@v1.0", "hf:BAAI/bge-m3@main" }) |raw| {
        const ref = try ModelRef.parse(raw);
        try std.testing.expectEqualStrings("BAAI", ref.owner);
        try std.testing.expectEqualStrings("bge-m3", ref.name);
        const requested = try download.parseVariantRevision(ref.variant);
        try std.testing.expect(requested.revision != null);
    }
    try std.testing.expectError(error.InvalidModelRef, ModelRef.parse("BAAI/bge-m3:onnx@../../main"));
    try std.testing.expectError(error.InvalidModelRef, ModelRef.parse("BAAI/bge-m3:onnx@main?x=1"));
}

test "pull progress reports carry the model they belong to" {
    const Capture = struct {
        model: []const u8 = "",
        file: []const u8 = "",
        fn report(progress: download.DownloadProgress, raw: ?*anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.model = progress.model;
            self.file = progress.file;
        }
    };
    var capture = Capture{};
    var cancelled = std.atomic.Value(bool).init(false);
    const caller: download.ProgressSink = .{ .callback = Capture.report, .context = &capture, .cancelled = &cancelled };
    var labeler = ModelRegistry.ProgressLabeler{ .inner = caller, .model = "owner/companion" };
    const sink = labeler.sink();
    sink.callback.?(.{ .file = "model.gguf", .bytes_downloaded = 0, .total_bytes = null, .files_done = 0, .files_total = 1 }, sink.context);
    try std.testing.expectEqualStrings("owner/companion", capture.model);
    try std.testing.expectEqualStrings("model.gguf", capture.file);
    // Cancellation still reaches the download through the labeled sink.
    cancelled.store(true, .release);
    try std.testing.expectError(error.Canceled, sink.checkCancelled());
    // A caller without a callback gets none.
    var bare = ModelRegistry.ProgressLabeler{ .inner = .{}, .model = "owner/model" };
    try std.testing.expect(bare.sink().callback == null);
}

test "LightOnOCR3 pulled manifest preserves OCR identity when tasks are overridden" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = @embedFile("../models/testdata/lightonocr3/config.json") });
    try tmp.dir.writeFile(io, .{ .sub_path = "model.safetensors", .data = "" });
    const model_dir = try tmp.dir.realPathFileAlloc(io, ".", allocator);
    defer allocator.free(model_dir);
    for ([_]struct { csv: []const u8, read: bool, generate: bool }{
        .{ .csv = "generate,read", .read = true, .generate = true },
        .{ .csv = "read", .read = true, .generate = false },
        .{ .csv = "generate", .read = false, .generate = true },
    }) |case| {
        try tmp.dir.writeFile(io, .{ .sub_path = "model_manifest.json", .data = lightonocr3.manifest_json });
        const json = try synthesizePulledModelManifestJson(allocator, model_dir, case.csv, null);
        defer allocator.free(json);
        try tmp.dir.writeFile(io, .{ .sub_path = "model_manifest.json", .data = json });
        var installed = try manifest_mod.loadFromDir(allocator, model_dir);
        defer installed.deinit();
        try std.testing.expect(installed.isLightOnOcr3());
        try std.testing.expectEqual(manifest_mod.ModelType.generator, installed.model_type);
        try std.testing.expectEqual(case.read, installed.hasTask("read"));
        try std.testing.expectEqual(case.generate, installed.hasTask("generate"));
        try std.testing.expectEqual(@import("../models/compatibility.zig").Level.compatible, @import("../models/compatibility.zig").assess(&installed, "qwen3_5").level);
    }
    try std.testing.expectError(error.InvalidModelManifest, synthesizePulledModelManifestJson(allocator, model_dir, "embed", null));
    try std.testing.expectEqualStrings(lightonocr3.pinned_ref, resolveFriendlyRef("LightOnOCR3-0.8B").?);
    try std.testing.expectEqualStrings(lightonocr3.pinned_ref_4b, resolveFriendlyRef("LightOnOCR3-4B").?);
}

test "native Moondream2 manifests declare image input for reader and generator roles" {
    const allocator = std.testing.allocator;
    const manifest = manifest_mod.ModelManifest{ .allocator = allocator, .config_model_arch = "moondream1" };
    for ([_]manifest_mod.ModelType{ .reader, .generator }) |role| {
        var inputs = std.ArrayListUnmanaged([]const u8).empty;
        defer {
            for (inputs.items) |item| allocator.free(item);
            inputs.deinit(allocator);
        }
        try appendInferredInputs(allocator, &manifest, role, &inputs);
        var has_image = false;
        for (inputs.items) |item| has_image = has_image or std.mem.eql(u8, item, "image");
        try std.testing.expect(has_image);
    }
}

test "gliner boundary Transformers wrapper pull manifest qualifies the unchanged real weights" {
    const source = @import("antfly_platform").env.getenv("ANTFLY_GLINER25_BASE_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "encoder_config");
    const directory = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(directory);
    // Copy into the fixture so read-only caches, separate filesystems, and
    // sandboxed test runs need only read access to the source model.
    inline for (.{ "model.safetensors", "encoder_config/config.json", "tokenizer.json", "tokenizer_config.json" }) |name| {
        const from = try std.fs.path.join(a, &.{ source, name });
        defer a.free(from);
        try Dir.cwd().copyFile(from, tmp.dir, name, io, .{ .permissions = std.Io.File.Permissions.default_file });
    }
    const config = try @import("../architectures/gliner/boundary_parity_test.zig").fixtureBytes(a, "models/base/config_transformers.json");
    defer a.free(config);
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = config });
    const manifest_json = try synthesizePulledModelManifestJson(a, directory, null, null);
    defer a.free(manifest_json);
    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"tasks\":[\"extract\"]") != null);
    try std.testing.expect(std.mem.indexOf(u8, manifest_json, "\"qualified_limits\"") != null);
    try tmp.dir.writeFile(io, .{ .sub_path = "model_manifest.json", .data = manifest_json });
    var manifest = try manifest_mod.loadFromDir(a, directory);
    defer manifest.deinit();
    const identity = boundaryIdentity(a, &manifest) orelse return error.TestExpectedQualifiedIdentity;
    try std.testing.expect(gliner_qualification.hasQualifiedIdentity(identity));
    try std.testing.expectEqual(gliner_qualification.fastino_gliner25_base_v1_transformers.fingerprint(), identity.fingerprint());
    // A valid but unreviewed config must not gain extraction advertisement.
    const changed = try std.mem.replaceOwned(u8, a, config, "\"transformers_version\": \"5.8.0\"", "\"transformers_version\": \"5.8.1\"");
    defer a.free(changed);
    // The replacement also changes the inline encoder declaration, so keep
    // its sidecar consistent while still producing an unreviewed identity.
    const encoder_path = try std.fs.path.join(a, &.{ source, "encoder_config/config.json" });
    defer a.free(encoder_path);
    const original_encoder = try c_file.readFile(a, encoder_path);
    defer a.free(original_encoder);
    const changed_encoder = try std.mem.replaceOwned(u8, a, original_encoder, "5.8.0", "5.8.1");
    defer a.free(changed_encoder);
    try tmp.dir.writeFile(io, .{ .sub_path = "encoder_config/config.json", .data = changed_encoder });
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = changed });
    const unreviewed = try synthesizePulledModelManifestJson(a, directory, null, null);
    defer a.free(unreviewed);
    try std.testing.expect(std.mem.indexOf(u8, unreviewed, "\"tasks\":[\"extract\"]") == null);
}

test "specialty managed pull requalifies existing task manifests before publication" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const fixtures = @import("../architectures/gliner/boundary_parity_test.zig");
    inline for (.{ specialty_qualification.Profile.pii, specialty_qualification.Profile.gliguard }) |profile| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        try tmp.dir.createDirPath(io, "encoder_config");
        var artifacts: std.ArrayList(managed_receipt.ArtifactReceipt) = .empty;
        defer artifacts.deinit(a);
        inline for (.{ "config.json", "encoder_config/config.json", "tokenizer_config.json" }) |name| {
            const bytes = try fixtures.fixtureBytes(a, "specialty/" ++ @tagName(profile) ++ "/" ++ name);
            defer a.free(bytes);
            try tmp.dir.writeFile(io, .{ .sub_path = name, .data = bytes });
            try artifacts.append(a, .{ .path = name, .size = bytes.len });
        }
        const artifact = specialty_qualification.artifacts[@backingInt(profile)];
        const tokenizer = try std.json.Stringify.valueAlloc(a, .{ .added_tokens = .{
            .{ .id = artifact.markers.p, .content = "[P]" },
            .{ .id = artifact.markers.c, .content = "[C]" },
            .{ .id = artifact.markers.e, .content = "[E]" },
            .{ .id = artifact.markers.r, .content = "[R]" },
            .{ .id = artifact.markers.l, .content = "[L]" },
            .{ .id = artifact.markers.sep_struct, .content = "[SEP_STRUCT]" },
            .{ .id = artifact.markers.sep_text, .content = "[SEP_TEXT]" },
        } }, .{});
        defer a.free(tokenizer);
        try tmp.dir.writeFile(io, .{ .sub_path = "tokenizer.json", .data = tokenizer });
        try artifacts.append(a, .{ .path = "tokenizer.json", .size = tokenizer.len });
        try tmp.dir.writeFile(io, .{ .sub_path = "model.safetensors", .data = "" });
        try artifacts.append(a, .{ .path = "model.safetensors", .size = 0 });
        const manifest_json = try std.json.Stringify.valueAlloc(a, .{
            .type = "extractor",
            .tasks = .{"extract"},
            .inputs = .{"text"},
            .capabilities = .{if (profile == .pii) "named_entity_recognition" else "classification"},
            .gliner_specialty_profile = @tagName(profile),
        }, .{});
        defer a.free(manifest_json);
        try tmp.dir.writeFile(io, .{ .sub_path = "model_manifest.json", .data = manifest_json });
        try artifacts.append(a, .{ .path = "model_manifest.json", .size = manifest_json.len });
        const path = try tmp.dir.realPathFileAlloc(io, ".", a);
        defer a.free(path);
        try download.beginManagedDownload(a, io, path);
        const plan = try std.json.Stringify.valueAlloc(a, managed_receipt.DownloadReceipt{
            .version = 2,
            .source = .{ .owner = "fastino", .name = artifact.repository["fastino/".len..], .variant = "auto", .requested_revision = artifact.revision, .resolved_revision = artifact.revision, .selected_format = "safetensors" },
            .artifacts = artifacts.items,
        }, .{});
        defer a.free(plan);
        try tmp.dir.writeFile(io, .{ .sub_path = managed_receipt.plan_filename, .data = plan });
        var registry = ModelRegistry.init(a, path);
        defer registry.deinit();
        // An existing Antfly task manifest cannot bypass authentication of
        // the staged weights/tokenizer. Neither fixture is a pinned artifact.
        try std.testing.expectError(error.UnsupportedGlinerSpecialtyArtifact, registry.writePulledModelManifest(io, path, null, null));
        try std.testing.expectEqual(download.ManagedDownloadState.incomplete, download.managedDownloadState(a, io, path));
    }
}

test "resolveVariant rejects multiple legacy suffixes" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "models/owner/model-q4");
    try tmp.dir.createDirPath(io, "models/owner/model-q8");
    try tmp.dir.writeFile(io, .{ .sub_path = "models/owner/model-q4/model.gguf", .data = "weights" });
    try tmp.dir.writeFile(io, .{ .sub_path = "models/owner/model-q8/model.gguf", .data = "weights" });
    const root = try tmp.dir.realPathFileAlloc(io, "models", a);
    defer a.free(root);
    try std.testing.expectError(error.AmbiguousModelIdentifier, resolveVariant(a, io, root, "owner/model"));
}

test "resolveVariant ignores empty and incomplete legacy candidates" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "models/owner/model-q4");
    try tmp.dir.writeFile(io, .{ .sub_path = "models/owner/model-q4/model.gguf", .data = "weights" });
    try tmp.dir.createDirPath(io, "models/owner/model-z");
    try tmp.dir.createDirPath(io, "models/owner/model-incomplete");
    try tmp.dir.writeFile(io, .{ .sub_path = "models/owner/model-incomplete/model.gguf", .data = "weights" });
    try tmp.dir.writeFile(io, .{ .sub_path = "models/owner/model-incomplete/.antfly-download-in-progress", .data = "pending" });
    const root = try tmp.dir.realPathFileAlloc(io, "models", a);
    defer a.free(root);
    const path = (try resolveVariant(a, io, root, "owner/model")).?;
    defer a.free(path);
    try std.testing.expect(std.mem.endsWith(u8, path, "model-q4"));
}

test "memory module pull discovers a user checkpoint with no built-in model entry" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const local_http = @import("httpx");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = @embedFile("testdata/hub_snapshot_server.py") });
    const address = local_http.socket.Address{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };
    var listener = try local_http.TcpListener.init(address, io);
    const port = listener.getLocalAddress().ip4.port;
    listener.deinit();
    var port_buf: [16]u8 = undefined;
    var child = try std.process.spawn(io, .{
        .argv = &.{ "python3", "server.py", try std.fmt.bufPrint(&port_buf, "{d}", .{port}), "memory-module" },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    });
    defer child.kill(io);
    try io.sleep(std.Io.Duration.fromMilliseconds(200), .awake);
    const temporary = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(temporary);
    const root = try std.fs.path.join(a, &.{ temporary, "models" });
    defer a.free(root);
    const base_url = try std.fmt.allocPrint(a, "http://127.0.0.1:{d}", .{port});
    defer a.free(base_url);
    var registry = ModelRegistry.init(a, root);
    defer registry.deinit();
    try registry.pullWithProgress(io, "hf:owner/model", .{ .base_url = base_url, .memory_module = true }, null, null, .auto, .{});
    const selected = (try resolveInstalledModelSelector(a, io, root, "owner/model", "memory_modules")) orelse return error.ModelNotFound;
    defer a.free(selected);
    var dir = try std.Io.Dir.cwd().openDir(io, selected, .{});
    defer dir.close(io);
    try dir.access(io, "module/memory.safetensors", .{});
    try std.testing.expectError(error.FileNotFound, dir.access(io, "unrelated.safetensors", .{}));
    const entries = try registry.discover(io);
    defer {
        for (entries) |entry| {
            a.free(entry.name);
            a.free(entry.path);
        }
        a.free(entries);
    }
    try std.testing.expectEqual(@as(usize, 1), entries.len);
    if (entries[0].load_error) |err| return err;
    try std.testing.expectEqual(ModelKind.memory_module, entries[0].kind);
}

test "model selection registry pull publishes catalog generations and recovers cancellation" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const local_http = @import("httpx");
    const publication = @import("catalog_publication.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "server.py", .data = @embedFile("testdata/hub_snapshot_server.py") });
    const address = local_http.socket.Address{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = 0 } };
    var listener = try local_http.TcpListener.init(address, io);
    const port = listener.getLocalAddress().ip4.port;
    listener.deinit();
    var port_buf: [16]u8 = undefined;
    var child = try std.process.spawn(io, .{
        .argv = &.{ "python3", "server.py", try std.fmt.bufPrint(&port_buf, "{d}", .{port}), "onnx-only" },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .inherit,
        .stderr = .inherit,
    });
    defer child.kill(io);
    try io.sleep(std.Io.Duration.fromMilliseconds(200), .awake);
    const temporary = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(temporary);
    const root = try std.fs.path.join(a, &.{ temporary, "models" });
    defer a.free(root);
    const base_url = try std.fmt.allocPrint(a, "http://127.0.0.1:{d}", .{port});
    defer a.free(base_url);
    var registry = ModelRegistry.init(a, root);
    defer registry.deinit();
    try registry.pullWithProgress(io, "owner/model:onnx", .{ .base_url = base_url }, null, null, .auto, .{});
    const first = try publication.read(a, io, root);
    try std.testing.expectEqual(.publication, first.kind);
    var cache = @import("selection.zig").Cache.init(a);
    defer cache.deinit();
    const pin = "owner/model:onnx@0123456789abcdef0123456789abcdef01234567";
    const selected = (try cache.resolveSelection(a, io, root, pin, null)).?;
    defer a.free(selected.path);
    const cancelled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.Canceled, registry.pullWithProgress(io, "owner/model:onnx", .{ .base_url = base_url }, null, null, .auto, .{ .cancelled = &cancelled }));
    try std.testing.expectEqual(.publication, (try publication.read(a, io, root)).kind);
    const preserved = (try cache.resolveSelection(a, io, root, pin, null)).?;
    defer a.free(preserved.path);
    try std.testing.expectEqual(selected.publication, preserved.publication);
}

test "model selection unrelated failed pull recovers the journaled publication" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "models/acme/first");
    try tmp.dir.writeFile(io, .{ .sub_path = "models/acme/first/model.gguf", .data = "decoder" });
    try tmp.dir.writeFile(io, .{ .sub_path = "models/acme/first/.antfly-download-complete.json", .data =
        \\{"version":2,"source":{"owner":"acme","name":"first","variant":"gguf","resolved_revision":"0123456789abcdef0123456789abcdef01234567"},"artifacts":[{"path":"model.gguf","size":7}]}
    });
    const root = try tmp.dir.realPathFileAlloc(io, "models", a);
    defer a.free(root);
    const publication = @import("catalog_publication.zig");
    var interrupted = try publication.Publication.begin(a, io, root, "acme/first");
    // Simulate process death between the two publication renames.
    try std.Io.Dir.rename(tmp.dir, "models/acme/first", tmp.dir, "models/acme/.first.antfly-download-backup", io);
    interrupted.deinit();
    try std.testing.expectError(error.ModelArtifactsChanging, publication.read(a, io, root));
    var registry = ModelRegistry.init(a, root);
    defer registry.deinit();
    // Recovery must precede B's network operation; even its failure must leave
    // A restored, rather than turning the interrupted publication into a 404.
    registry.pullWithProgress(io, "other/model:onnx", .{ .base_url = "http://127.0.0.1:1" }, null, null, .auto, .{}) catch {};
    try std.testing.expectEqual(.publication, (try publication.read(a, io, root)).kind);
    var cache = @import("selection.zig").Cache.init(a);
    defer cache.deinit();
    const selected = (try cache.resolveSelection(a, io, root, "acme/first:gguf@0123456789abcdef0123456789abcdef01234567", null)).?;
    defer a.free(selected.path);
    try std.testing.expect(std.mem.endsWith(u8, selected.path, "/acme/first"));
}

test "chat can locate a hand-placed flat model containing just an ONNX file" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "models/acme/manual");
    try tmp.dir.writeFile(io, .{ .sub_path = "models/acme/manual/model.onnx", .data = "model" });
    const models = try tmp.dir.realPathFileAlloc(io, "models", a);
    defer a.free(models);
    const path = (try installedModelDirAlloc(a, io, models, try ModelRef.parse("acme/manual"))).?;
    defer a.free(path);
    try std.testing.expect(std.mem.endsWith(u8, path, "acme/manual"));
}

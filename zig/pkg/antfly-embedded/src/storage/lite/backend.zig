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
const platform_sync = @import("antfly_platform").sync;
const db_mod = @import("antfly_source_root").antfly_sources.physical_db;
const db_core = @import("../db/core.zig");
const db_types = @import("../db/types.zig");
const backend_erased = @import("../backend_erased.zig");
const background_runtime = @import("../background_runtime.zig");
const maintenance = @import("../maintenance.zig");
const bridge = @import("bridge.zig");
const capabilities = @import("capabilities.zig");
const docstore = @import("docstore.zig");
const index_storage = @import("index_storage.zig");
const native_catalog_sink = @import("native_catalog_sink.zig");
/// Key prefix of every native-catalog index record (index content, not
/// definitions) in the index catalog.
pub const native_catalog_prefix = native_catalog_sink.reserved_prefix;
const resource_manager_mod = @import("../resource_manager.zig");

const Allocator = std.mem.Allocator;
const native_index_base_path = "__antfly_lite";
const native_index_layout = "native_index_catalog_pages";
const root_namespace_alias_catalog_key = "system/lite-root-namespace-alias";
const artifact_profile_catalog_key = "system/lite-artifact-profile";
const root_incarnation_catalog_prefix = "system/lite-root-incarnation/";
const embedded_artifact_profile = "embedded-v1";
const standalone_artifact_profile = "standalone-v1";

pub const native = @import("native.zig");
pub const CheckReport = native.CheckReport;
pub const StableSnapshotReport = native.StableSnapshotReport;
pub const VacuumReport = native.VacuumReport;
pub const ReclamationOptions = docstore.reclamation.Options;

pub const Profile = capabilities.Profile;
pub const supported_inference_modes = capabilities.supported_inference_modes;
pub const Capabilities = capabilities.Capabilities;
pub const InferenceStatus = capabilities.InferenceStatus;
pub const InferenceOpenOptions = capabilities.InferenceOpenOptions;
pub const capabilitiesForProfile = capabilities.capabilitiesForProfile;
pub const capabilitiesForProfileWithInferenceStatus = capabilities.capabilitiesForProfileWithInferenceStatus;
pub const inferenceStatusForProfile = capabilities.inferenceStatusForProfile;
pub const inferenceStatusForProfileWithOptions = capabilities.inferenceStatusForProfileWithOptions;

pub const EngineKind = enum {
    /// Internal LSM bridge for explicit storage-engine development.
    bridge_lsm_container,

    /// Native v1 `.aflite` file engine. It owns real Lite pages and checkpoint
    /// roots and is the public default for newly-created Lite files.
    native_single_file,
};

pub const EngineSelection = enum {
    /// Open and create public Lite files as native v1.
    auto,
    bridge_lsm_container,
    native_single_file,
};

pub const OpenOptions = struct {
    file_key_provider: ?native.FileKeyProvider = null,
    file_cipher: ?native.FileCipherSuite = null,
    mounted_file_key: ?*const native.FileKey = null,
    redo_recovery_base: ?native.RedoRecoveryCursor = null,
    externally_locked: bool = false,
    reclamation: docstore.reclamation.Options = .{},
    engine: EngineSelection = .auto,
    read_only: bool = false,
    no_sync: bool = false,
    resource_manager: ?*resource_manager_mod.ResourceManager = null,
    /// Optional caller-owned runtime for the complete native-single-file
    /// lifecycle. Bridge mode rejects it because that engine is native-only.
    io: ?std.Io = null,
    /// See `docstore.Store.ride_along_idle_ns`'s own doc comment.
    ride_along_idle_ns: ?u64 = null,
};

pub const CreateOptions = struct {
    file_key_provider: ?native.FileKeyProvider = null,
    file_cipher: ?native.FileCipherSuite = null,
    generation_key: ?*const native.GenerationKey = null,
    page_size: u32 = native.default_page_size,
    externally_locked: bool = false,
    reclamation: docstore.reclamation.Options = .{},
    exclusive: bool = false,
    no_sync: bool = false,
    resource_manager: ?*resource_manager_mod.ResourceManager = null,
    writer_lock_marker: []const u8 = "",
    io: ?std.Io = null,
    /// See `docstore.Store.ride_along_idle_ns`'s own doc comment.
    ride_along_idle_ns: ?u64 = null,
    /// See `docstore.Store.CreateOptions.use_redo_log`'s own doc comment.
    use_redo_log: ?bool = null,
};

pub fn isAflitePath(path: []const u8) bool {
    return std.mem.endsWith(u8, path, ".aflite");
}

pub const StorageStatus = struct {
    reclamation: ?docstore.reclamation.Status = null,
    format: []const u8 = "aflite",
    engine: []const u8,
    primary_layout: []const u8,
    replay_layout: []const u8,
    index_layout: []const u8,
    index_namespace: ?[]const u8 = null,
    format_version: ?u32 = null,
    page_size: ?u32 = null,
    active_checkpoint: ?u8 = null,
    checkpoint_sequence: ?u64 = null,
    /// Last commit a redo-log fold published into the checkpoint tree.
    redo_folded_through: ?u64 = null,
    page_count: ?u64 = null,
    fsync: ?bool = null,
};

pub fn Status(comptime Stats: type) type {
    return struct {
        storage: StorageStatus,
        stats: Stats,
        pending_work: db_core.PendingWorkStats,
        inference: InferenceStatus,
        capabilities: Capabilities,

        pub fn deinit(self: *@This(), allocator: Allocator) void {
            if (Stats == db_types.DBStats) {
                db_types.freeDBStats(allocator, self.stats);
            }
            self.* = undefined;
        }
    };
}

pub const FullStatus = Status(db_types.DBStats);

pub fn checkFile(allocator: Allocator, path: []const u8) !CheckReport {
    if (!isAflitePath(path)) return error.InvalidArgument;
    return try native.checkFile(allocator, path);
}

pub fn copyStableSnapshotFile(allocator: Allocator, source_path: []const u8, dest_path: []const u8, replace: bool) !StableSnapshotReport {
    if (!isAflitePath(source_path) or !isAflitePath(dest_path)) return error.InvalidArgument;
    return try native.copyStableSnapshot(allocator, source_path, dest_path, replace);
}

pub const Handle = struct {
    const NamespaceRuntime = struct {
        name: []u8,
        key_prefix: []u8,
        index_base_path: []u8,
        runtime_store: *backend_erased.Store,

        pub fn deinit(self: *NamespaceRuntime, allocator: Allocator) void {
            self.runtime_store.deinit();
            allocator.destroy(self.runtime_store);
            allocator.free(self.index_base_path);
            allocator.free(self.key_prefix);
            allocator.free(self.name);
            self.* = undefined;
        }
    };

    allocator: Allocator,
    engine: EngineKind,
    bridge_storage: ?*bridge.ContainerStorage = null,
    native_docstore: ?*docstore.Store = null,
    native_index_storage: ?*index_storage.Store = null,
    native_runtime_store: ?*backend_erased.Store = null,
    /// Backs `opts.index_backends.text_main_native_catalog_sink` for every
    /// `.native_catalog`-backed managed index this handle opens. Shared,
    /// not per-namespace: `native_catalog_backend.Sink`'s `scope` parameter
    /// (each index's own path) disambiguates callers.
    native_catalog_sink: ?*native_catalog_sink.Sink = null,
    namespace_mutex: std.atomic.Mutex = .unlocked,
    namespace_runtimes: std.StringHashMapUnmanaged(NamespaceRuntime) = .empty,
    root_namespace_alias: ?[]u8 = null,
    owned_resource_manager: ?*resource_manager_mod.ResourceManager = null,
    /// Guards `deinit` against running twice on the same `Handle`. A caller
    /// that explicitly closes a handle mid-scope and also leaves an
    /// `errdefer`/`defer` registered earlier in the same scope (a common,
    /// easy-to-hit pattern: see `crash_consistency_test.zig`'s `DbHandle`)
    /// will invoke `deinit` a second time whenever anything *later* in that
    /// scope returns an error. Before this flag, the second call read
    /// `self.engine` and every other field out of memory `deinit` had
    /// already set to `undefined` (poisoned to a repeating bit pattern in
    /// safety-checked builds), so the switch below could take the wrong
    /// branch entirely and dereference garbage -- observed as a
    /// segmentation fault inside `bridge.zig`'s hashmap iterator, reached
    /// through the `.bridge_lsm_container` arm despite every real handle in
    /// that failure actually being `.native_single_file`. `deinit` only
    /// needs to check this field, not reset it on exit: it is set `true`
    /// *after* `self.* = undefined`, so it is the one field a stale second
    /// call can still read correctly, and `undefined` already guarantees
    /// nothing else in `self` is safe to touch once it is set.
    closed: bool = false,

    /// Scope is a trusted authorization boundary chosen by the embedding host.
    /// The returned adapter borrows this handle and the key provider.
    pub fn secretStore(self: *Handle, allocator: Allocator, scope: []const u8, provider: @import("../../common/secret_record.zig").KeyProvider) !@import("secret_store.zig").Store {
        const docs = self.native_docstore orelse return error.UnsupportedOperation;
        return @import("secret_store.zig").Store.init(allocator, docs, scope, provider);
    }

    pub fn open(allocator: Allocator, path: []const u8, opts: OpenOptions) !Handle {
        if (!isAflitePath(path)) return error.InvalidArgument;

        const engine = switch (opts.engine) {
            .auto => EngineKind.native_single_file,
            .bridge_lsm_container => EngineKind.bridge_lsm_container,
            .native_single_file => EngineKind.native_single_file,
        };

        if (engine == .bridge_lsm_container and (opts.file_key_provider != null or opts.mounted_file_key != null or opts.file_cipher != null)) return error.UnsupportedOperation;
        return switch (engine) {
            .bridge_lsm_container => if (opts.io != null) error.BorrowedIoUnsupported else try openBridgeLsmContainer(allocator, path, opts),
            .native_single_file => try openNativeSingleFile(allocator, path, opts),
        };
    }

    pub fn create(allocator: Allocator, path: []const u8, exclusive: bool) !Handle {
        return try createWithOptions(allocator, path, .{ .exclusive = exclusive });
    }

    pub fn createWithOptions(allocator: Allocator, path: []const u8, opts: CreateOptions) !Handle {
        if (!isAflitePath(path)) return error.InvalidArgument;
        return try createNativeSingleFile(allocator, path, opts);
    }

    /// Opens an existing file or atomically creates it. Exclusive creation and
    /// the retry close the check/create race when two processes start together;
    /// the file's writer lock remains the final single-writer authority.
    pub fn openOrCreate(allocator: Allocator, path: []const u8, opts: OpenOptions) !Handle {
        return open(allocator, path, opts) catch |err| switch (err) {
            error.FileNotFound => if (opts.mounted_file_key != null) error.FileNotFound else createWithOptions(allocator, path, .{
                .file_key_provider = opts.file_key_provider,
                .file_cipher = opts.file_cipher,
                .externally_locked = opts.externally_locked,
                .reclamation = opts.reclamation,
                .exclusive = true,
                .no_sync = opts.no_sync,
                .resource_manager = opts.resource_manager,
                .io = opts.io,
            }) catch |create_err| switch (create_err) {
                error.PathAlreadyExists => try open(allocator, path, opts),
                else => return create_err,
            },
            else => return err,
        };
    }

    pub fn deinit(self: *Handle) void {
        // Idempotent: see `closed`'s doc comment. Must be the very first
        // thing this function does, before anything below reads another
        // field -- a second call after a prior `deinit` has nothing else
        // in `self` it can safely read.
        if (self.closed) return;
        switch (self.engine) {
            .bridge_lsm_container => {
                if (comptime builtin.os.tag == .freestanding) {
                    unreachable;
                } else {
                    if (self.bridge_storage) |storage| {
                        storage.deinit();
                        self.allocator.destroy(storage);
                        self.bridge_storage = null;
                    }
                }
            },
            .native_single_file => {
                var runtimes = self.namespace_runtimes.valueIterator();
                while (runtimes.next()) |runtime| runtime.deinit(self.allocator);
                self.namespace_runtimes.deinit(self.allocator);
                if (self.root_namespace_alias) |alias| self.allocator.free(alias);
                if (self.native_index_storage) |storage| {
                    self.allocator.destroy(storage);
                    self.native_index_storage = null;
                }
                if (self.native_catalog_sink) |sink| {
                    self.allocator.destroy(sink);
                    self.native_catalog_sink = null;
                }
                if (self.native_runtime_store) |runtime_store| {
                    runtime_store.deinit();
                    self.allocator.destroy(runtime_store);
                    self.native_runtime_store = null;
                }
                if (self.native_docstore) |store| {
                    if (self.owned_resource_manager) |manager| if (store.artifact_registry) |registry| {
                        registry.adoptOwnedResources(manager, self.allocator);
                        self.owned_resource_manager = null;
                    };
                    store.close();
                    self.allocator.destroy(store);
                    self.native_docstore = null;
                }
                if (self.owned_resource_manager) |manager| {
                    manager.deinit(self.allocator);
                    self.allocator.destroy(manager);
                    self.owned_resource_manager = null;
                }
            },
        }
        self.* = undefined;
        self.closed = true;
    }

    pub fn configureDbOpenOptions(self: *Handle, opts: *db_mod.OpenOptions) !void {
        switch (self.engine) {
            .bridge_lsm_container => {
                const storage = self.bridge_storage.?.storage();
                opts.storage = storage;
                opts.index_backends.text_lsm_storage = storage;
                opts.index_backends.dense_lsm_storage = storage;
                opts.index_backends.vector_block_storage = storage;
                opts.index_backends.generation_storage = storage;
                opts.index_backends.sparse_lsm_storage = storage;
                opts.index_backends.graph_lsm_storage = storage;
                opts.index_repair_checkpoint_storage = storage;
                opts.physical_root_mode = .external_backend;
            },
            .native_single_file => {
                platform_sync.lockYielding(&self.namespace_mutex);
                defer self.namespace_mutex.unlock();
                self.configureQuerySnapshot(opts, "");
                if (opts.resource_manager == null) {
                    opts.resource_manager = self.native_docstore.?.resource_manager;
                }
                opts.primary_backend = .{ .mem = .{} };
                opts.primary_runtime_store = self.native_runtime_store.?;
                const storage = self.native_index_storage.?.storage();
                // Full-text's own metadata/catalog (segment ranges, active
                // segment set, generation metadata, and small segments
                // themselves) is a native-catalog view, not an embedded LSM
                // instance stored through the virtual filesystem below: see
                // storage/native_catalog_backend.zig and
                // lite/native_catalog_sink.zig. Sparse's own postings/chunk
                // metadata is the same native-catalog view (see
                // sparse/sparse.zig's `.native_catalog` `SparseBackend`), and
                // so is graph's forward/reverse adjacency and metadata (see
                // graph/graph.zig's `openEdgeStore` and
                // docs/design/lite-performance/lite-single-commit-write-path.md
                // §3.3). Dense's HBC metadata/node/postings KV namespaces are
                // implemented the same way (storage/hbc_backend.zig's
                // `OpenedBackend.native_catalog`, reviewed per-site across
                // hbc_adapter.zig's ~20 switches over `env_owner`): measured
                // at 11.4 syncs/update alone and after an unrelated full-text
                // mode in the same process (down from 33-36 on `.lsm`), and
                // across the full primary/indexed/graph/dense/sparse/dense-
                // 8-writer single-process mode lineup
                // (write_amplification_bench_test.zig's "diagnostic" tests).
                // One run of that full lineup hit `error.
                // UnexpectedNativePageKind` on close of an unrelated,
                // dense-free full_text Fixture two Fixtures earlier in the
                // same process; it did not reproduce on immediate retry
                // (same binary, same machine) or in either smaller
                // diagnostic, so it reads as the pre-existing close-time
                // flake the native.zig owner is separately chasing (see this
                // handback's bug-3/open-risk section), not a dense-specific
                // regression -- but it is still an open, not-yet-explained
                // intermittent finding worth tracking.
                opts.index_backends.text_main_backend = .native_catalog;
                opts.index_backends.text_main_native_catalog_sink = self.native_catalog_sink.?.sink();
                opts.index_backends.dense_storage_backend = .native_catalog;
                opts.index_backends.dense_main_native_catalog_sink = self.native_catalog_sink.?.sink();
                opts.index_backends.sparse_backend = .native_catalog;
                opts.index_backends.sparse_main_native_catalog_sink = self.native_catalog_sink.?.sink();
                opts.index_backends.graph_reverse_backend = .native_catalog;
                opts.index_backends.graph_native_catalog_sink = self.native_catalog_sink.?.sink();
                // `.native_catalog` indexes publish segments inline through
                // the catalog sink and never get a file-backed
                // SegmentFileStore (see persistent.zig's index-open gate), so
                // large-payload typed staging needs its own bounded scratch
                // directory. Point it at the real directory that hosts this
                // Lite file -- never the virtual `native_index_base_path`
                // used for index namespacing below.
                opts.index_backends.native_catalog_scratch_dir = std.fs.path.dirname(self.native_docstore.?.file.path) orelse ".";
                opts.index_backends.text_lsm_storage = storage;
                opts.index_backends.dense_lsm_storage = storage;
                opts.index_backends.vector_block_storage = storage;
                opts.index_backends.generation_storage = storage;
                opts.index_backends.sparse_lsm_storage = storage;
                opts.index_backends.graph_lsm_storage = storage;
                opts.index_backends.text_main_lsm_options.storage = storage;
                opts.index_backends.text_wal_lsm_options.storage = storage;
                opts.index_backends.dense_lsm_options.storage = storage;
                opts.index_backends.sparse_lsm_options.storage = storage;
                opts.index_backends.graph_reverse_lsm_options.storage = storage;
                opts.index_repair_checkpoint_storage = storage;
                opts.index_base_path = native_index_base_path;
                opts.index_open_parallelism = 1;
                opts.physical_root_mode = .external_backend;
                opts.external_root_incarnation = try self.durableRootIncarnationLocked("root");
            },
        }
    }

    /// Configures a DB instance to use an isolated logical namespace inside
    /// this Lite file. Runtime stores and index paths are cached per namespace,
    /// so repeated reader/writer opens allocate nothing after the first open.
    pub fn configureDbOpenOptionsForNamespace(self: *Handle, opts: *db_mod.OpenOptions, namespace: []const u8) !void {
        if (self.engine != .native_single_file or namespace.len == 0 or std.mem.indexOfScalar(u8, namespace, 0) != null) {
            return error.InvalidArgument;
        }
        platform_sync.lockYielding(&self.namespace_mutex);
        defer self.namespace_mutex.unlock();

        const canonical_namespace = try canonicalDbNamespaceAlloc(self.allocator, namespace);
        defer self.allocator.free(canonical_namespace);

        var selected = self.namespace_runtimes.getPtr(canonical_namespace);
        if (selected == null) {
            const name = try self.allocator.dupe(u8, canonical_namespace);
            errdefer self.allocator.free(name);
            const root_alias = if (self.root_namespace_alias) |alias| std.mem.eql(u8, alias, canonical_namespace) else false;
            const key_prefix = if (root_alias)
                try self.allocator.dupe(u8, "")
            else
                try std.mem.concat(self.allocator, u8, &.{ "\x02db/", canonical_namespace, "\x00" });
            errdefer self.allocator.free(key_prefix);
            var namespace_digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(canonical_namespace, &namespace_digest, .{});
            const namespace_hex = std.fmt.bytesToHex(namespace_digest, .lower);
            const index_base_path = if (root_alias)
                try self.allocator.dupe(u8, native_index_base_path)
            else
                try std.fmt.allocPrint(self.allocator, "{s}/tables/{s}", .{ native_index_base_path, namespace_hex });
            errdefer self.allocator.free(index_base_path);
            const runtime_store = try self.allocator.create(backend_erased.Store);
            errdefer self.allocator.destroy(runtime_store);
            runtime_store.* = try self.native_docstore.?.runtimeStoreWithPrefix(self.allocator, key_prefix);
            errdefer runtime_store.deinit();
            // Publish one gate for every opener of the durable SQL session
            // namespace. Ordinary table writers keep native group commit.
            if (std.mem.eql(u8, canonical_namespace, "system/api-transaction-sessions"))
                runtime_store.write_gate = &self.native_docstore.?.session_write_mutex;
            try self.namespace_runtimes.putNoClobber(self.allocator, name, .{
                .name = name,
                .key_prefix = key_prefix,
                .index_base_path = index_base_path,
                .runtime_store = runtime_store,
            });
            selected = self.namespace_runtimes.getPtr(name).?;
        }

        const runtime = selected.?;
        self.configureQuerySnapshot(opts, runtime.name);
        if (opts.resource_manager == null) opts.resource_manager = self.native_docstore.?.resource_manager;
        opts.primary_backend = .{ .mem = .{} };
        opts.primary_runtime_store = runtime.runtime_store;
        const storage = self.native_index_storage.?.storage();
        // See the root-namespace configureDbOpenOptions above: full text's
        // own metadata/catalog is native-catalog-backed here too. The
        // per-index `scope` (derived from `opts.index_base_path` below)
        // disambiguates this namespace's indexes from the root's and from
        // every other namespace sharing this same Sink.
        opts.index_backends.text_main_backend = .native_catalog;
        opts.index_backends.text_main_native_catalog_sink = self.native_catalog_sink.?.sink();
        opts.index_backends.dense_storage_backend = .native_catalog;
        opts.index_backends.dense_main_native_catalog_sink = self.native_catalog_sink.?.sink();
        // See the root-namespace configureDbOpenOptions above: sparse and
        // graph are native-catalog-backed here too, same shared sink, scope
        // disambiguated by this namespace's own index paths.
        opts.index_backends.sparse_backend = .native_catalog;
        opts.index_backends.sparse_main_native_catalog_sink = self.native_catalog_sink.?.sink();
        opts.index_backends.graph_reverse_backend = .native_catalog;
        opts.index_backends.graph_native_catalog_sink = self.native_catalog_sink.?.sink();
        // See the root-namespace configureDbOpenOptions above: bound
        // large-payload typed staging to the real host directory, not the
        // virtual per-namespace `index_base_path` set below.
        opts.index_backends.native_catalog_scratch_dir = std.fs.path.dirname(self.native_docstore.?.file.path) orelse ".";
        opts.index_backends.text_lsm_storage = storage;
        opts.index_backends.dense_lsm_storage = storage;
        opts.index_backends.vector_block_storage = storage;
        opts.index_backends.generation_storage = storage;
        opts.index_backends.sparse_lsm_storage = storage;
        opts.index_backends.graph_lsm_storage = storage;
        opts.index_backends.text_main_lsm_options.storage = storage;
        opts.index_backends.text_wal_lsm_options.storage = storage;
        opts.index_backends.dense_lsm_options.storage = storage;
        opts.index_backends.sparse_lsm_options.storage = storage;
        opts.index_backends.graph_reverse_lsm_options.storage = storage;
        opts.index_repair_checkpoint_storage = storage;
        opts.index_base_path = runtime.index_base_path;
        opts.index_open_parallelism = 1;
        opts.physical_root_mode = .external_backend;
        opts.external_root_incarnation = try self.durableRootIncarnationLocked(canonical_namespace);
    }

    fn configureQuerySnapshot(self: *Handle, opts: *db_mod.OpenOptions, namespace: []const u8) void {
        opts.lite_query_snapshot = .{ .handle = self.native_docstore.?, .namespace = namespace, .copy_fn = copyQuerySnapshot, .open_fn = openQuerySnapshot, .close = closeQuerySnapshot };
    }

    fn copyQuerySnapshot(raw: *anyopaque, path: []const u8, limit: u64, token: @import("antfly_cancellation").CancellationToken) !u64 {
        const store: *docstore.Store = @ptrCast(@alignCast(raw));
        const report = try store.copyStableSnapshotBounded(path, false, limit, token);
        return report.checkpoint_sequence;
    }

    fn openQuerySnapshot(a: Allocator, io: std.Io, path: []const u8, namespace: []const u8, raw_options: *anyopaque) !*anyopaque {
        const options: *db_mod.OpenOptions = @ptrCast(@alignCast(raw_options));
        const handle = try a.create(Handle);
        errdefer a.destroy(handle);
        handle.* = try Handle.open(a, path, .{ .read_only = true, .io = io });
        errdefer handle.deinit();
        if (namespace.len != 0) try handle.configureDbOpenOptionsForNamespace(options, namespace) else try handle.configureDbOpenOptions(options);
        return handle;
    }

    fn closeQuerySnapshot(a: Allocator, raw: *anyopaque) void {
        const handle: *Handle = @ptrCast(@alignCast(raw));
        handle.deinit();
        a.destroy(handle);
    }

    fn durableRootIncarnationLocked(self: *Handle, namespace: []const u8) !u128 {
        if (try self.existingRootIncarnation(namespace)) |incarnation| return incarnation;
        const store = self.native_docstore.?;
        if (store.read_only) return 0;
        var entropy: [@sizeOf(u128)]u8 = undefined;
        try store.file.runtime().randomSecure(&entropy);
        var incarnation = std.mem.readInt(u128, &entropy, .little);
        if (incarnation == 0) incarnation = 1;
        var encoded: [@sizeOf(u128)]u8 = undefined;
        std.mem.writeInt(u128, &encoded, incarnation, .little);
        const key = try std.mem.concat(self.allocator, u8, &.{ root_incarnation_catalog_prefix, namespace });
        defer self.allocator.free(key);
        try store.putCatalogRecord(key, &encoded);
        return incarnation;
    }

    /// Read a namespace's durable identity without opening its indexes or
    /// upgrading a legacy artifact. Publication admission must never create it.
    pub fn existingRootIncarnation(self: *Handle, namespace: []const u8) !?u128 {
        std.debug.assert(self.engine == .native_single_file);
        const store = self.native_docstore.?;
        const key = try std.fmt.allocPrint(
            self.allocator,
            "{s}{s}",
            .{ root_incarnation_catalog_prefix, namespace },
        );
        defer self.allocator.free(key);

        if (try store.getCatalogRecordAlloc(self.allocator, key)) |raw| {
            defer self.allocator.free(raw);
            if (raw.len != @sizeOf(u128)) return error.InvalidLiteRootIncarnation;
            const incarnation = std.mem.readInt(u128, raw[0..@sizeOf(u128)], .little);
            if (incarnation == 0) return error.InvalidLiteRootIncarnation;
            return incarnation;
        }
        return null;
    }

    /// Permanently maps an existing embedded root database to a standalone
    /// table namespace. The alias is stored in the `.aflite` catalog, so moving
    /// the file or changing the standalone data directory cannot orphan data.
    pub fn adoptEmbeddedRootAsNamespace(self: *Handle, namespace: []const u8) !void {
        if (self.engine != .native_single_file) return error.InvalidArgument;
        const canonical = try canonicalDbNamespaceAlloc(self.allocator, namespace);
        errdefer self.allocator.free(canonical);
        platform_sync.lockYielding(&self.namespace_mutex);
        defer self.namespace_mutex.unlock();
        if (self.root_namespace_alias) |existing| {
            if (!std.mem.eql(u8, existing, canonical)) return error.LiteRootNamespaceAlreadyAdopted;
            self.allocator.free(canonical);
            return;
        }
        // Changing the namespace mapping after a DB has opened would leave
        // that caller bound to the old prefixed runtime. Fail closed instead
        // of publishing an alias that only future opens observe.
        if (self.namespace_runtimes.get(canonical)) |runtime| {
            if (runtime.key_prefix.len != 0) return error.LiteNamespaceAlreadyOpened;
        }
        try self.native_docstore.?.putCatalogRecord(root_namespace_alias_catalog_key, canonical);
        self.root_namespace_alias = canonical;
    }

    pub fn embeddedRootHasUserDocuments(self: *Handle) !bool {
        if (self.engine != .native_single_file) return false;
        return try self.native_docstore.?.hasLiveDocumentOutsidePrefix("\x02db/");
    }

    pub fn markEmbeddedArtifact(self: *Handle) !void {
        if (self.engine != .native_single_file) return error.InvalidArgument;
        if (try self.isEmbeddedArtifact()) return;
        try self.native_docstore.?.putCatalogRecord(artifact_profile_catalog_key, embedded_artifact_profile);
    }

    pub fn isEmbeddedArtifact(self: *const Handle) !bool {
        return try self.artifactHasProfile(embedded_artifact_profile);
    }

    pub fn markStandaloneArtifact(self: *Handle) !void {
        if (self.engine != .native_single_file) return error.InvalidArgument;
        if (try self.isStandaloneArtifact()) return;
        try self.native_docstore.?.putCatalogRecord(artifact_profile_catalog_key, standalone_artifact_profile);
    }

    /// Adoption transfers catalog authority to standalone metadata. Physical
    /// snapshots preserve this marker, so an offline client cannot create a
    /// second schema/index authority that the server would later overwrite.
    pub fn requireEmbeddedCatalogOwnership(self: *const Handle) !void {
        if (self.hasStandaloneRootAdoption() or try self.isStandaloneArtifact())
            return error.StandaloneLiteCatalogRequiresApi;
    }

    pub fn isStandaloneArtifact(self: *const Handle) !bool {
        return try self.artifactHasProfile(standalone_artifact_profile);
    }

    fn artifactHasProfile(self: *const Handle, expected: []const u8) !bool {
        if (comptime builtin.os.tag == .freestanding) return false;
        if (self.engine != .native_single_file) return false;
        const value = (try self.native_docstore.?.getCatalogRecordAlloc(self.allocator, artifact_profile_catalog_key)) orelse return false;
        defer self.allocator.free(value);
        return std.mem.eql(u8, value, expected);
    }

    pub fn hasStandaloneRootAdoption(self: *const Handle) bool {
        return self.root_namespace_alias != null;
    }

    /// Installs this file as the storage provider for DBs opened by a composed
    /// server runtime. The logical DB path is a stable namespace within the
    /// file; repeated opens reuse the cached runtime and index storage objects.
    pub fn dbOpenConfigurator(self: *Handle) background_runtime.DbOpenConfigurator {
        return .{ .ptr = self, .configure_fn = configureDbOpenOpaque };
    }

    fn configureDbOpenOpaque(ptr: *anyopaque, path: []const u8, raw_options: *anyopaque) anyerror!void {
        const self: *Handle = @ptrCast(@alignCast(ptr));
        const opts: *db_mod.OpenOptions = @ptrCast(@alignCast(raw_options));
        try self.configureDbOpenOptionsForNamespace(opts, path);
    }

    /// Physical metadata address for a logical namespace, including a root
    /// namespace adopted by an existing file. Does not open serving runtimes.
    pub fn documentPrefixAlloc(self: *Handle, allocator: Allocator, namespace: []const u8) ![]u8 {
        const canonical = try canonicalDbNamespaceAlloc(allocator, namespace);
        defer allocator.free(canonical);
        platform_sync.lockYielding(&self.namespace_mutex);
        defer self.namespace_mutex.unlock();
        if (self.root_namespace_alias) |alias| if (std.mem.eql(u8, alias, canonical)) return allocator.dupe(u8, "");
        return std.mem.concat(allocator, u8, &.{ "\x02db/", canonical, "\x00" });
    }

    /// Returns a cached raw store for small system records such as the
    /// standalone metadata catalog. The pointer remains valid until deinit.
    pub fn runtimeStoreForNamespace(self: *Handle, namespace: []const u8) !*backend_erased.Store {
        var opts: db_mod.OpenOptions = .{};
        try self.configureDbOpenOptionsForNamespace(&opts, namespace);
        const canonical_namespace = try canonicalDbNamespaceAlloc(self.allocator, namespace);
        defer self.allocator.free(canonical_namespace);
        platform_sync.lockYielding(&self.namespace_mutex);
        defer self.namespace_mutex.unlock();
        return self.namespace_runtimes.getPtr(canonical_namespace).?.runtime_store;
    }

    pub fn storageStatus(self: *Handle) StorageStatus {
        if (self.native_docstore) |store| store.mutex.lock();
        defer if (self.native_docstore) |store| store.mutex.unlock();
        return switch (self.engine) {
            .native_single_file => blk: {
                const file = &self.native_docstore.?.file;
                const checkpoint = file.activeCheckpoint();
                break :blk .{
                    .reclamation = self.native_docstore.?.reclamationStatusAssumeLocked() catch null,
                    .engine = @tagName(self.engine),
                    .primary_layout = "native_document_pages",
                    .replay_layout = "native_replay_lanes_in_document_catalog",
                    .index_layout = native_index_layout,
                    .index_namespace = native_index_base_path,
                    .format_version = file.header.diskFormatVersion(),
                    .page_size = file.header.page_size,
                    .active_checkpoint = file.header.active_checkpoint,
                    .checkpoint_sequence = checkpoint.commit_sequence,
                    .redo_folded_through = checkpoint.redo_folded_through,
                    .page_count = checkpoint.page_count,
                    .fsync = !file.syncsSkipped(),
                };
            },
            .bridge_lsm_container => .{
                .format = "aflite-internal",
                .engine = @tagName(self.engine),
                .primary_layout = "lsm_container",
                .replay_layout = "lsm_container",
                .index_layout = "lsm_container",
            },
        };
    }

    pub fn fullStatus(self: *Handle, allocator: Allocator, db: *db_mod.DB, profile: Profile) !FullStatus {
        const stats_value = try db.stats(allocator);
        errdefer db_types.freeDBStats(allocator, stats_value);

        return .{
            .storage = self.storageStatus(),
            .stats = stats_value,
            .pending_work = db.pendingWorkStats(),
            .inference = inferenceStatusForProfile(profile),
            .capabilities = capabilitiesForProfile(profile),
        };
    }

    pub fn check(self: *Handle) !CheckReport {
        return try self.checkWithCancel(null);
    }

    /// Atomically replaces the native file generation while preserving this
    /// handle's writer lock and runtime-store object identities.
    pub fn replaceWithPreparedGeneration(self: *Handle, prepared: *Handle) !native.GenerationPublicationOutcome {
        if (self.engine != .native_single_file or prepared.engine != .native_single_file) {
            return error.UnsupportedOperation;
        }
        return try self.native_docstore.?.replaceWithPreparedGeneration(prepared.native_docstore.?);
    }

    pub fn checkWithCancel(self: *Handle, cancel: ?*const maintenance.CancelToken) !CheckReport {
        return switch (self.engine) {
            .bridge_lsm_container => blk: {
                if (cancel) |token| try token.check();
                const report = try self.bridge_storage.?.check();
                if (cancel) |token| try token.check();
                break :blk toCheckReport(report);
            },
            .native_single_file => try self.native_docstore.?.checkWithCancel(cancel),
        };
    }

    pub fn maintenanceSource(self: *Handle) maintenance.Source {
        return .{ .ptr = self, .vtable = &.{ .status = maintenanceStatus, .run = runMaintenance } };
    }

    fn maintenanceStatus(ptr: *anyopaque) maintenance.Status {
        const self: *Handle = @ptrCast(@alignCast(ptr));
        const status = self.storageStatus();
        return .{
            .engine = "lite",
            .format = status.format,
            .fsync = status.fsync,
            // Native checks pin a snapshot; compaction copies outside the
            // foreground gate and reserves writers only for publication.
            .maintenance = .{ .check = true, .compact = true, .vacuum = true, .online = self.engine == .native_single_file },
        };
    }

    fn runMaintenance(ptr: *anyopaque, operation: maintenance.Operation, cancel: *const maintenance.CancelToken) anyerror!maintenance.Result {
        const self: *Handle = @ptrCast(@alignCast(ptr));
        try cancel.check();
        return switch (operation) {
            .check => blk: {
                const report = try self.checkWithCancel(cancel);
                break :blk .{
                    .valid = report.valid,
                    .issue = report.issue,
                    .file_size = report.file_size,
                    .valid_prefix_size = report.valid_prefix_size,
                    .reclaimable_bytes = report.reclaimable_bytes,
                    .live_file_count = report.live_file_count,
                    .live_bytes = report.live_bytes,
                };
            },
            .compact => blk: {
                {
                    platform_sync.lockYielding(&self.namespace_mutex);
                    defer self.namespace_mutex.unlock();
                    var runtimes = self.namespace_runtimes.valueIterator();
                    while (runtimes.next()) |runtime| {
                        try cancel.check();
                        try runtime.runtime_store.sync(true);
                    }
                }
                const report = try self.vacuumWithCancel(cancel);
                break :blk vacuumMaintenanceResult(report);
            },
            .vacuum => vacuumMaintenanceResult(try self.vacuumWithCancel(cancel)),
        };
    }

    fn vacuumMaintenanceResult(report: VacuumReport) maintenance.Result {
        return .{
            .before_size = report.before_size,
            .after_size = report.after_size,
            .reclaimed_bytes = report.reclaimed_bytes,
            .live_file_count = report.live_file_count,
            .live_bytes = report.live_bytes,
        };
    }

    pub fn vacuum(self: *Handle) !VacuumReport {
        return try self.vacuumWithCancel(null);
    }

    fn vacuumWithCancel(self: *Handle, cancel: ?*const maintenance.CancelToken) !VacuumReport {
        return switch (self.engine) {
            .bridge_lsm_container => blk: {
                if (cancel) |token| try token.check();
                const report = try self.bridge_storage.?.vacuum();
                if (cancel) |token| try token.check();
                break :blk toVacuumReport(report);
            },
            .native_single_file => try nativeVacuumReport(self, cancel),
        };
    }

    pub fn copyStableSnapshot(self: *Handle, dest_path: []const u8, replace: bool) !StableSnapshotReport {
        return self.copyStableSnapshotWithProvider(dest_path, replace, null);
    }

    pub fn copyStableSnapshotWithProvider(self: *Handle, dest_path: []const u8, replace: bool, provider: ?native.FileKeyProvider) !StableSnapshotReport {
        return self.copyStableSnapshotWithKeys(dest_path, replace, .{ .existing_file_provider = provider });
    }

    pub fn copyStableSnapshotWithKeys(self: *Handle, dest_path: []const u8, replace: bool, keys: native.SnapshotKeyOptions) !StableSnapshotReport {
        return self.copyStableSnapshotWithLimits(dest_path, replace, keys, std.math.maxInt(u64), null);
    }

    pub fn copyStableSnapshotWithLimits(self: *Handle, dest_path: []const u8, replace: bool, keys: native.SnapshotKeyOptions, limit: u64, cancel: ?*const maintenance.CancelToken) !StableSnapshotReport {
        if (!isAflitePath(dest_path)) return error.InvalidArgument;
        return switch (self.engine) {
            .bridge_lsm_container => error.UnsupportedLiteSnapshot,
            .native_single_file => try self.native_docstore.?.copyStableSnapshotWithLimits(dest_path, replace, keys, limit, cancel),
        };
    }
};

fn openBridgeLsmContainer(allocator: Allocator, path: []const u8, opts: OpenOptions) !Handle {
    var storage = try allocator.create(bridge.ContainerStorage);
    errdefer allocator.destroy(storage);

    storage.* = try bridge.ContainerStorage.openWithOptions(allocator, path, .{
        .read_only = opts.read_only,
    });
    errdefer storage.deinit();

    return .{
        .allocator = allocator,
        .engine = .bridge_lsm_container,
        .bridge_storage = storage,
    };
}

fn openNativeSingleFile(allocator: Allocator, path: []const u8, opts: OpenOptions) !Handle {
    var owned_resource_manager: ?*resource_manager_mod.ResourceManager = null;
    const resource_manager = opts.resource_manager orelse blk: {
        const manager = try allocator.create(resource_manager_mod.ResourceManager);
        manager.* = resource_manager_mod.ResourceManager.init(.{});
        owned_resource_manager = manager;
        break :blk manager;
    };
    errdefer if (owned_resource_manager) |manager| {
        manager.deinit(allocator);
        allocator.destroy(manager);
    };

    const initial_store = try docstore.Store.openWithOptions(allocator, path, .{
        .file_key_provider = opts.file_key_provider,
        .file_cipher = opts.file_cipher,
        .mounted_file_key = opts.mounted_file_key,
        .externally_locked = opts.externally_locked,
        .require_versioned_text = true,
        .reclamation = opts.reclamation,
        .read_only = opts.read_only,
        .no_sync = opts.no_sync,
        .resource_manager = resource_manager,
        .io = opts.io,
        .redo_recovery_base = opts.redo_recovery_base,
        .ride_along_idle_ns = opts.ride_along_idle_ns,
    });
    return try initNativeSingleFile(allocator, initial_store, owned_resource_manager);
}

fn createNativeSingleFile(allocator: Allocator, path: []const u8, opts: CreateOptions) !Handle {
    var owned_resource_manager: ?*resource_manager_mod.ResourceManager = null;
    const resource_manager = opts.resource_manager orelse blk: {
        const manager = try allocator.create(resource_manager_mod.ResourceManager);
        manager.* = resource_manager_mod.ResourceManager.init(.{});
        owned_resource_manager = manager;
        break :blk manager;
    };
    errdefer if (owned_resource_manager) |manager| {
        manager.deinit(allocator);
        allocator.destroy(manager);
    };

    const initial_store = try docstore.Store.createWithOptions(allocator, path, .{
        .file_key_provider = opts.file_key_provider,
        .file_cipher = opts.file_cipher,
        .generation_key = opts.generation_key,
        .page_size = opts.page_size,
        .externally_locked = opts.externally_locked,
        .require_versioned_text = true,
        .reclamation = opts.reclamation,
        .exclusive = opts.exclusive,
        .no_sync = opts.no_sync,
        .resource_manager = resource_manager,
        .writer_lock_marker = opts.writer_lock_marker,
        .io = opts.io,
        .ride_along_idle_ns = opts.ride_along_idle_ns,
        .use_redo_log = opts.use_redo_log,
    });
    return try initNativeSingleFile(allocator, initial_store, owned_resource_manager);
}

fn initNativeSingleFile(
    allocator: Allocator,
    initial_store: docstore.Store,
    owned_resource_manager: ?*resource_manager_mod.ResourceManager,
) !Handle {
    var store_owner = initial_store;
    var close_store_owner = true;
    errdefer if (close_store_owner) store_owner.close();

    const store = try allocator.create(docstore.Store);
    errdefer allocator.destroy(store);

    store.* = store_owner;
    close_store_owner = false;
    errdefer store.close();

    const native_index_storage = try allocator.create(index_storage.Store);
    errdefer allocator.destroy(native_index_storage);
    native_index_storage.* = index_storage.Store.initWithNamespace(allocator, store, native_index_base_path);

    const catalog_sink = try allocator.create(native_catalog_sink.Sink);
    errdefer allocator.destroy(catalog_sink);
    catalog_sink.* = .{ .store = store, .allocator = allocator };

    const runtime_store = try allocator.create(backend_erased.Store);
    errdefer allocator.destroy(runtime_store);

    runtime_store.* = try store.runtimeStore(allocator);
    errdefer runtime_store.deinit();

    // These two catalog reads are the first thing any opener of `store.file`
    // does -- before any `Txn`/`ReadView` of its own exists to protect the
    // checkpoint `docstore.Store.openWithOptions`/`createWithOptions` just
    // recovered. A concurrent writer's own background fold (same process:
    // a maintenance thread; another process: a cross-process writer) can
    // reclaim that checkpoint's pages, or drop its still-unfolded redo-log
    // content, in the gap between recovering it and this call reading
    // through it -- reached by every caller of `initNativeSingleFile`
    // alike, read-only or not: `lite_connection.zig`'s `Owner.
    // refreshMaintenanceSnapshot` opens exactly this way for its own
    // detached maintenance snapshot (read-write, not `read_only`, so
    // `docstore.Store.openWithOptions`'s own `pin_read_checkpoint` never
    // applies to it), and reclamation work that instance later performs
    // itself must not be held back by a pin outliving these two reads --
    // hence a short-lived `ReadView`, released immediately below, rather
    // than relying on (or extending) any longer-lived pin the opener might
    // separately hold for its own lifetime.
    var init_probe_view = try native.ReadView.open(&store.file, store.file.runtime());
    defer init_probe_view.release(store.file.runtime());

    const artifact_profile = try store.file.getCatalogRecordAlloc(allocator, artifact_profile_catalog_key);
    defer if (artifact_profile) |profile| allocator.free(profile);
    if (artifact_profile) |profile| {
        if (!std.mem.eql(u8, profile, embedded_artifact_profile) and
            !std.mem.eql(u8, profile, standalone_artifact_profile))
        {
            return error.InvalidLiteArtifactProfile;
        }
    }
    const root_namespace_alias = try store.file.getCatalogRecordAlloc(allocator, root_namespace_alias_catalog_key);
    errdefer if (root_namespace_alias) |alias| allocator.free(alias);
    if (root_namespace_alias) |alias| {
        if (!isStableGroupNamespace(alias)) return error.InvalidLiteRootNamespaceAlias;
    }
    // Construction returns/moves a value. Only this heap owner has a stable
    // address that a maintenance task may retain, including on idle reopen.
    store.startMaintenance();
    return .{
        .allocator = allocator,
        .engine = .native_single_file,
        .native_docstore = store,
        .native_index_storage = native_index_storage,
        .native_catalog_sink = catalog_sink,
        .native_runtime_store = runtime_store,
        .root_namespace_alias = root_namespace_alias,
        .owned_resource_manager = owned_resource_manager,
    };
}

fn canonicalDbNamespaceAlloc(allocator: Allocator, namespace: []const u8) ![]u8 {
    const table_suffix = "/table-db";
    if (std.mem.endsWith(u8, namespace, table_suffix)) {
        const before_table = namespace[0 .. namespace.len - table_suffix.len];
        const component_start = if (std.mem.lastIndexOfScalar(u8, before_table, '/')) |index| index + 1 else 0;
        const group_component = before_table[component_start..];
        if (std.mem.startsWith(u8, group_component, "group-") and group_component.len > "group-".len) {
            _ = std.fmt.parseUnsigned(u64, group_component["group-".len..], 10) catch return error.InvalidArgument;
            return try std.fmt.allocPrint(allocator, "{s}{s}", .{ group_component, table_suffix });
        }
    }
    return try allocator.dupe(u8, namespace);
}

fn isStableGroupNamespace(namespace: []const u8) bool {
    const table_suffix = "/table-db";
    if (!std.mem.endsWith(u8, namespace, table_suffix)) return false;
    const group_component = namespace[0 .. namespace.len - table_suffix.len];
    if (std.mem.indexOfScalar(u8, group_component, '/') != null or
        !std.mem.startsWith(u8, group_component, "group-") or
        group_component.len == "group-".len)
    {
        return false;
    }
    _ = std.fmt.parseUnsigned(u64, group_component["group-".len..], 10) catch return false;
    return true;
}

fn toCheckReport(report: bridge.ContainerStorage.CheckReport) CheckReport {
    return .{
        .valid = report.valid,
        .file_size = report.file_size,
        .valid_prefix_size = report.valid_prefix_size,
        .tail_bytes = report.tail_bytes,
        .record_count = report.record_count,
        .live_file_count = report.live_file_count,
        .live_bytes = report.live_bytes,
        .compact_size = report.compact_size,
        .reclaimable_bytes = report.reclaimable_bytes,
        .issue = report.issue,
    };
}

fn toVacuumReport(report: bridge.ContainerStorage.VacuumReport) VacuumReport {
    return .{
        .before_size = report.before_size,
        .after_size = report.after_size,
        .reclaimed_bytes = report.reclaimed_bytes,
        .live_file_count = report.live_file_count,
        .live_bytes = report.live_bytes,
    };
}

fn nativeVacuumReport(handle: *Handle, cancel: ?*const maintenance.CancelToken) !VacuumReport {
    const report = try handle.native_docstore.?.vacuumWithCancel(cancel);
    return .{
        .before_size = report.before_size,
        .after_size = report.after_size,
        .reclaimed_bytes = report.reclaimed_bytes,
        .live_file_count = report.live_file_count,
        .live_bytes = report.live_bytes,
    };
}

fn testPath(allocator: Allocator, tmp: std.testing.TmpDir, name: []const u8) ![]u8 {
    return try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/{s}", .{ tmp.sub_path, name });
}

fn hasMode(modes: []const []const u8, expected: []const u8) bool {
    for (modes) |mode| {
        if (std.mem.eql(u8, mode, expected)) return true;
    }
    return false;
}

test "lite reclamation backend reopen activates idle retirement" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "reopen-retirement.aflite");
    defer a.free(path);
    {
        var handle = try Handle.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false } });
        defer handle.deinit();
        const owner = handle.native_docstore.?;
        owner.maintenance_cancel.request();
        try owner.putCatalogRecord("meta", "old");
        try owner.putCatalogRecord("meta", "new");
    }
    var handle = try Handle.open(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false } });
    defer handle.deinit();
    const owner = handle.native_docstore.?;
    try std.testing.expect(owner.maintenance_future != null);
    const deadline = std.Io.Clock.awake.now(std.testing.io).addDuration(.fromSeconds(5));
    // No mutations, transactions, or explicit maintainOnce calls after open.
    while ((try owner.reclamationStatus()).pending_data_retirement_objects != 0) {
        if (std.Io.Clock.awake.now(std.testing.io).nanoseconds >= deadline.nanoseconds) return error.TestUnexpectedResult;
        try std.testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expect((try owner.checkWithCancel(null)).valid);
}

test "lite backend capabilities distinguish native and hosted profiles" {
    const native_caps = capabilitiesForProfile(.native);
    const local_runtime_available = native_caps.local_inference_runtime;
    try std.testing.expect(!native_caps.hosted_profile);
    try std.testing.expect(!native_caps.manual_maintenance);
    try std.testing.expect(native_caps.generated_enrichment_planning);
    try std.testing.expect(native_caps.dense_vector_search);
    try std.testing.expect(native_caps.sparse_vector_search);
    try std.testing.expectEqualStrings("caller_supplied_or_disabled", native_caps.inference_mode);
    try std.testing.expect(!native_caps.inference_required);
    try std.testing.expect(native_caps.no_inference_configured_ok);
    try std.testing.expect(native_caps.caller_supplied_artifacts);
    try std.testing.expect(native_caps.caller_supplied_embeddings);
    try std.testing.expectEqual(local_runtime_available, hasMode(native_caps.available_inference_modes, "local_embedded"));
    try std.testing.expect(native_caps.text_search);
    try std.testing.expect(native_caps.hybrid_search);
    try std.testing.expect(native_caps.graph_search);
    try std.testing.expect(!native_caps.distributed_shard_ownership);
    try std.testing.expect(!native_caps.raft_replication);
    try std.testing.expect(!native_caps.cluster_placement);
    try std.testing.expect(!native_caps.cross_node_joins);
    try std.testing.expect(!native_caps.remote_shard_fanout);
    try std.testing.expect(!native_caps.distributed_transaction_coordination);
    try std.testing.expect(!native_caps.cluster_heartbeat_status_aggregation);
    try std.testing.expect(!native_caps.server_side_autoscaling);
    try std.testing.expect(!native_caps.kubernetes_operator);
    try std.testing.expect(!native_caps.object_storage_primary);

    const hosted_caps = capabilitiesForProfile(.hosted);
    try std.testing.expect(hosted_caps.hosted_profile);
    try std.testing.expect(hosted_caps.manual_maintenance);
    try std.testing.expect(hosted_caps.caller_supplied_artifacts);
    try std.testing.expect(hosted_caps.no_inference_configured_ok);
    try std.testing.expectEqual(local_runtime_available, hosted_caps.local_inference_runtime);
    try std.testing.expect(!hosted_caps.background_enrichment_runtime);
    try std.testing.expect(!hosted_caps.ttl_cleanup_runtime);
    try std.testing.expect(!hosted_caps.transaction_recovery_runtime);

    const local_status = inferenceStatusForProfileWithOptions(.native, .{ .local_runtime_configured = true });
    const local_caps = capabilitiesForProfileWithInferenceStatus(.native, local_status);
    if (local_runtime_available) {
        try std.testing.expectEqualStrings("local_embedded", local_caps.inference_mode);
        try std.testing.expect(local_caps.local_inference_runtime);
        try std.testing.expect(hasMode(local_caps.available_inference_modes, "local_embedded"));
    } else {
        try std.testing.expectEqualStrings("caller_supplied_or_disabled", local_caps.inference_mode);
        try std.testing.expect(!local_caps.local_inference_runtime);
        try std.testing.expect(!hasMode(local_caps.available_inference_modes, "local_embedded"));
    }
}

test "lite backend capabilities contract is stable" {
    const expected_fields = [_][]const u8{
        "freestanding_build",
        "threading",
        "minimum_reader_version",
        "resolver_identity_management",
        "atomic_graph_index_replacement",
        "hosted_profile",
        "manual_maintenance",
        "background_enrichment_runtime",
        "ttl_cleanup_runtime",
        "transaction_recovery_runtime",
        "local_template_rendering",
        "remote_template_rendering",
        "remote_template_host_callbacks",
        "inference_mode",
        "supported_inference_modes",
        "available_inference_modes",
        "inference_required",
        "no_inference_configured_ok",
        "caller_supplied_artifacts",
        "caller_supplied_embeddings",
        "remote_inference_providers",
        "local_inference_runtime",
        "generated_enrichment_planning",
        "text_search",
        "dense_vector_search",
        "sparse_vector_search",
        "hybrid_search",
        "graph_search",
        "distributed_shard_ownership",
        "raft_replication",
        "cluster_placement",
        "cross_node_joins",
        "remote_shard_fanout",
        "distributed_transaction_coordination",
        "cluster_heartbeat_status_aggregation",
        "server_side_autoscaling",
        "kubernetes_operator",
        "object_storage_primary",
    };

    const field_names = @typeInfo(Capabilities).@"struct".field_names;
    try std.testing.expectEqual(expected_fields.len, field_names.len);
    for (field_names, 0..) |reflected_name, i| {
        try std.testing.expectEqualStrings(expected_fields[i], reflected_name);
    }

    const allocator = std.testing.allocator;
    const freestanding = builtin.os.tag == .freestanding;
    const native_json = try std.json.Stringify.valueAlloc(allocator, capabilitiesForProfile(.native), .{});
    defer allocator.free(native_json);
    const native_available_modes =
        if (freestanding)
            "[\"caller_supplied_artifacts\",\"disabled_deferred\"]"
        else if (capabilitiesForProfile(.native).local_inference_runtime)
            "[\"caller_supplied_artifacts\",\"remote_provider\",\"local_embedded\",\"disabled_deferred\"]"
        else
            "[\"caller_supplied_artifacts\",\"remote_provider\",\"disabled_deferred\"]";
    const supported_modes_json = "[\"caller_supplied_artifacts\",\"remote_provider\",\"local_embedded\",\"manual_maintenance\",\"disabled_deferred\"]";
    const native_local_runtime_available = capabilitiesForProfile(.native).local_inference_runtime;
    const expected_native = try std.fmt.allocPrint(allocator, "{{\"freestanding_build\":{},\"threading\":\"serialized\",\"minimum_reader_version\":1,\"resolver_identity_management\":true,\"atomic_graph_index_replacement\":true,\"hosted_profile\":false,\"manual_maintenance\":false,\"background_enrichment_runtime\":{},\"ttl_cleanup_runtime\":{},\"transaction_recovery_runtime\":{},\"local_template_rendering\":true,\"remote_template_rendering\":{},\"remote_template_host_callbacks\":{},\"inference_mode\":\"caller_supplied_or_disabled\",\"supported_inference_modes\":{s},\"available_inference_modes\":{s},\"inference_required\":false,\"no_inference_configured_ok\":true,\"caller_supplied_artifacts\":true,\"caller_supplied_embeddings\":true,\"remote_inference_providers\":{},\"local_inference_runtime\":{},\"generated_enrichment_planning\":true,\"text_search\":true,\"dense_vector_search\":true,\"sparse_vector_search\":true,\"hybrid_search\":true,\"graph_search\":true,\"distributed_shard_ownership\":false,\"raft_replication\":false,\"cluster_placement\":false,\"cross_node_joins\":false,\"remote_shard_fanout\":false,\"distributed_transaction_coordination\":false,\"cluster_heartbeat_status_aggregation\":false,\"server_side_autoscaling\":false,\"kubernetes_operator\":false,\"object_storage_primary\":false}}", .{
        freestanding,
        !freestanding,
        !freestanding,
        !freestanding,
        !freestanding,
        freestanding,
        supported_modes_json,
        native_available_modes,
        !freestanding,
        native_local_runtime_available,
    });
    defer allocator.free(expected_native);
    try std.testing.expectEqualStrings(expected_native, native_json);

    const hosted_json = try std.json.Stringify.valueAlloc(allocator, capabilitiesForProfile(.hosted), .{});
    defer allocator.free(hosted_json);
    const hosted_available_modes =
        if (freestanding)
            "[\"caller_supplied_artifacts\",\"manual_maintenance\",\"disabled_deferred\"]"
        else if (capabilitiesForProfile(.hosted).local_inference_runtime)
            "[\"caller_supplied_artifacts\",\"remote_provider\",\"local_embedded\",\"manual_maintenance\",\"disabled_deferred\"]"
        else
            "[\"caller_supplied_artifacts\",\"remote_provider\",\"manual_maintenance\",\"disabled_deferred\"]";
    const hosted_local_runtime_available = capabilitiesForProfile(.hosted).local_inference_runtime;
    const expected_hosted = try std.fmt.allocPrint(allocator, "{{\"freestanding_build\":{},\"threading\":\"serialized\",\"minimum_reader_version\":1,\"resolver_identity_management\":true,\"atomic_graph_index_replacement\":true,\"hosted_profile\":true,\"manual_maintenance\":true,\"background_enrichment_runtime\":false,\"ttl_cleanup_runtime\":false,\"transaction_recovery_runtime\":false,\"local_template_rendering\":true,\"remote_template_rendering\":{},\"remote_template_host_callbacks\":{},\"inference_mode\":\"caller_supplied_or_disabled\",\"supported_inference_modes\":{s},\"available_inference_modes\":{s},\"inference_required\":false,\"no_inference_configured_ok\":true,\"caller_supplied_artifacts\":true,\"caller_supplied_embeddings\":true,\"remote_inference_providers\":{},\"local_inference_runtime\":{},\"generated_enrichment_planning\":true,\"text_search\":true,\"dense_vector_search\":true,\"sparse_vector_search\":true,\"hybrid_search\":true,\"graph_search\":true,\"distributed_shard_ownership\":false,\"raft_replication\":false,\"cluster_placement\":false,\"cross_node_joins\":false,\"remote_shard_fanout\":false,\"distributed_transaction_coordination\":false,\"cluster_heartbeat_status_aggregation\":false,\"server_side_autoscaling\":false,\"kubernetes_operator\":false,\"object_storage_primary\":false}}", .{
        freestanding,
        !freestanding,
        freestanding,
        supported_modes_json,
        hosted_available_modes,
        !freestanding,
        hosted_local_runtime_available,
    });
    defer allocator.free(expected_hosted);
    try std.testing.expectEqualStrings(expected_hosted, hosted_json);
}

test "lite backend inference status reports disabled as clean state" {
    const expected_fields = [_][]const u8{
        "mode",
        "available_modes",
        "configured",
        "remote_provider_configured",
        "local_runtime_configured",
        "local_runtime_available",
        "caller_supplied_artifacts",
        "no_inference_configured_ok",
        "host_budget_mb",
        "backend_budget_mb",
        "combined_budget_mb",
        "kv_budget_mb",
        "scratch_budget_mb",
        "process_memory_budget_mb",
        "process_memory_limit_bytes",
        "process_memory_limit_source",
    };

    const field_names = @typeInfo(InferenceStatus).@"struct".field_names;
    try std.testing.expectEqual(expected_fields.len, field_names.len);
    for (field_names, 0..) |reflected_name, i| {
        try std.testing.expectEqualStrings(expected_fields[i], reflected_name);
    }

    const status = inferenceStatusForProfile(.native);
    try std.testing.expectEqualStrings("caller_supplied_or_disabled", status.mode);
    try std.testing.expect(std.mem.eql(u8, status.available_modes[0], "caller_supplied_artifacts"));
    try std.testing.expect(std.mem.eql(u8, status.available_modes[status.available_modes.len - 1], "disabled_deferred"));
    try std.testing.expect(!status.configured);
    try std.testing.expect(!status.remote_provider_configured);
    try std.testing.expect(!status.local_runtime_configured);
    try std.testing.expectEqual(capabilitiesForProfile(.native).local_inference_runtime, status.local_runtime_available);
    try std.testing.expect(status.caller_supplied_artifacts);
    try std.testing.expect(status.no_inference_configured_ok);

    const hosted = inferenceStatusForProfile(.hosted);
    try std.testing.expectEqualStrings("caller_supplied_or_disabled", hosted.mode);
    var hosted_has_manual = false;
    for (hosted.available_modes) |mode| {
        if (std.mem.eql(u8, mode, "manual_maintenance")) hosted_has_manual = true;
    }
    try std.testing.expect(hosted_has_manual);
    try std.testing.expect(!hosted.configured);
    try std.testing.expect(hosted.no_inference_configured_ok);
}

test "lite backend inference status reflects explicit remote provider configuration" {
    const remote = inferenceStatusForProfileWithOptions(.native, .{ .remote_provider_configured = true });
    try std.testing.expectEqualStrings("remote_provider", remote.mode);
    try std.testing.expect(remote.configured);
    try std.testing.expect(remote.remote_provider_configured);
    try std.testing.expect(!remote.local_runtime_configured);
    try std.testing.expectEqual(capabilitiesForProfile(.native).local_inference_runtime, remote.local_runtime_available);
    try std.testing.expect(remote.caller_supplied_artifacts);
    try std.testing.expect(remote.no_inference_configured_ok);

    const local_requested = inferenceStatusForProfileWithOptions(.native, .{ .local_runtime_configured = true });
    if (capabilitiesForProfile(.native).local_inference_runtime) {
        try std.testing.expectEqualStrings("local_embedded", local_requested.mode);
        try std.testing.expect(local_requested.configured);
    } else {
        try std.testing.expectEqualStrings("caller_supplied_or_disabled", local_requested.mode);
        try std.testing.expect(!local_requested.configured);
    }
    try std.testing.expect(!local_requested.remote_provider_configured);
    try std.testing.expect(local_requested.local_runtime_configured);
    try std.testing.expectEqual(capabilitiesForProfile(.native).local_inference_runtime, local_requested.local_runtime_available);
    try std.testing.expectEqual(capabilitiesForProfile(.native).local_inference_runtime, hasMode(local_requested.available_modes, "local_embedded"));
}

test "lite backend native engine creates and checks aflite file" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try testPath(allocator, tmp, "native-backend.aflite");
    defer allocator.free(path);

    var handle = try Handle.create(allocator, path, true);
    defer handle.deinit();

    // Keep this format/maintenance test deterministic while using NativeFile directly.
    handle.native_docstore.?.maintenance_cancel.request();
    try handle.native_docstore.?.file.putDocument("doc:1", "value");
    try std.testing.expect(handle.maintenanceSource().status().maintenance.online);
    var cancel = maintenance.CancelToken{};
    try std.testing.expect((try handle.maintenanceSource().run(.check, &cancel)).valid.?);

    const report = try handle.check();
    try std.testing.expect(report.valid);
    try std.testing.expectEqual(@as(u64, 1), report.record_count);

    var db_opts = db_mod.OpenOptions{};
    try handle.configureDbOpenOptions(&db_opts);
    try std.testing.expect(handle.owned_resource_manager != null);
    try std.testing.expect(handle.native_docstore.?.resource_manager == handle.owned_resource_manager.?);
    try std.testing.expect(db_opts.resource_manager == handle.owned_resource_manager.?);
    try std.testing.expect(db_opts.primary_runtime_store != null);
    try std.testing.expect(db_opts.primary_backend == .mem);
    try std.testing.expectEqual(@as(@TypeOf(db_opts.index_backends.text_main_backend), .native_catalog), db_opts.index_backends.text_main_backend);
    try std.testing.expect(db_opts.index_backends.text_main_native_catalog_sink != null);
    // Pre-existing gap fixed alongside dense's own native_catalog wiring:
    // this asserted `.lsm` even after sparse_backend was landed as
    // `.native_catalog` (the real value configureDbOpenOptions sets above),
    // so this regression test was not actually covering sparse's real
    // configured value. Dense now asserts `.native_catalog` too, now that
    // it is activated (see the comment above this function's
    // `dense_storage_backend` assignment).
    try std.testing.expectEqual(@as(@TypeOf(db_opts.index_backends.dense_storage_backend), .native_catalog), db_opts.index_backends.dense_storage_backend);
    try std.testing.expect(db_opts.index_backends.dense_main_native_catalog_sink != null);
    try std.testing.expectEqual(@as(@TypeOf(db_opts.index_backends.sparse_backend), .native_catalog), db_opts.index_backends.sparse_backend);
    try std.testing.expect(db_opts.index_backends.sparse_main_native_catalog_sink != null);
    try std.testing.expectEqual(@as(@TypeOf(db_opts.index_backends.graph_reverse_backend), .native_catalog), db_opts.index_backends.graph_reverse_backend);
    try std.testing.expect(db_opts.index_backends.graph_native_catalog_sink != null);
    try std.testing.expect(db_opts.index_backends.text_lsm_storage != null);
    try std.testing.expect(db_opts.index_backends.dense_lsm_storage != null);
    try std.testing.expect(db_opts.index_backends.sparse_lsm_storage != null);
    try std.testing.expect(db_opts.index_backends.graph_lsm_storage != null);
    try std.testing.expectEqualStrings(native_index_base_path, db_opts.index_base_path.?);
    try std.testing.expectEqual(@as(?usize, 1), db_opts.index_open_parallelism);
    try std.testing.expectEqual(
        db_mod.OpenOptions.PhysicalRootMode.external_backend,
        db_opts.physical_root_mode,
    );
    try std.testing.expect(db_opts.external_root_incarnation != 0);

    const configured_report = try handle.check();
    const vacuumed = try handle.vacuum();
    try std.testing.expectEqual(configured_report.file_size, vacuumed.before_size);
    // Publishing the replacement adds allocator metadata beyond the image estimate.
    try std.testing.expectEqual((try handle.native_docstore.?.file.file.stat(std.testing.io)).size, vacuumed.after_size);
    try std.testing.expect(vacuumed.after_size >= configured_report.compact_size);
    try std.testing.expectEqual(vacuumed.before_size -| vacuumed.after_size, vacuumed.reclaimed_bytes);
}

test "lite backend propagates no_sync to native engine" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try testPath(allocator, tmp, "native-backend-no-sync.aflite");
    defer allocator.free(path);

    {
        var created = try Handle.create(allocator, path, true);
        defer created.deinit();
    }

    {
        var handle = try Handle.open(allocator, path, .{
            .engine = .native_single_file,
            .no_sync = true,
        });
        defer handle.deinit();

        try std.testing.expect(handle.native_docstore.?.file.syncsSkipped());
        try handle.native_docstore.?.file.putDocument("doc:no-sync", "value");
    }

    {
        var handle = try Handle.open(allocator, path, .{
            .engine = .native_single_file,
            .read_only = true,
            .no_sync = true,
        });
        defer handle.deinit();

        try std.testing.expect(handle.native_docstore.?.file.syncsSkipped());
        const value = (try handle.native_docstore.?.file.getDocumentAlloc(allocator, "doc:no-sync")) orelse return error.MissingNativeLiteDocument;
        defer allocator.free(value);
        try std.testing.expectEqualStrings("value", value);
    }
}

test "lite backend reports native storage status from active checkpoint" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try testPath(allocator, tmp, "native-status.aflite");
    defer allocator.free(path);

    var handle = try Handle.create(allocator, path, true);
    defer handle.deinit();

    try handle.native_docstore.?.file.putDocument("doc:status", "value");

    const status = handle.storageStatus();
    const checkpoint = handle.native_docstore.?.file.activeCheckpoint();
    try std.testing.expectEqualStrings("aflite", status.format);
    try std.testing.expectEqualStrings("native_single_file", status.engine);
    try std.testing.expectEqualStrings("native_document_pages", status.primary_layout);
    try std.testing.expectEqualStrings("native_replay_lanes_in_document_catalog", status.replay_layout);
    try std.testing.expectEqualStrings(native_index_layout, status.index_layout);
    try std.testing.expectEqualStrings(native_index_base_path, status.index_namespace.?);
    try std.testing.expectEqual(handle.native_docstore.?.file.header.diskFormatVersion(), status.format_version.?);
    try std.testing.expectEqual(native.default_page_size, status.page_size.?);
    try std.testing.expectEqual(handle.native_docstore.?.file.header.active_checkpoint, status.active_checkpoint.?);
    try std.testing.expectEqual(checkpoint.commit_sequence, status.checkpoint_sequence.?);
    try std.testing.expectEqual(checkpoint.page_count, status.page_count.?);
}

test "lite backend native stable snapshot uses open handle checkpoint" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try testPath(allocator, tmp, "native-backend-snapshot.aflite");
    defer allocator.free(path);
    const snapshot_path = try testPath(allocator, tmp, "native-backend-snapshot-copy.aflite");
    defer allocator.free(snapshot_path);

    var handle = try Handle.create(allocator, path, true);
    defer handle.deinit();

    try handle.native_docstore.?.file.putDocument("doc:1", "value");
    const snapshot_size = handle.native_docstore.?.file.activeCheckpoint().page_count *
        @as(u64, handle.native_docstore.?.file.header.page_size);
    try handle.native_docstore.?.file.file.writePositionalAll(
        handle.native_docstore.?.file.runtime(),
        "tail",
        snapshot_size,
    );

    const source_report = try handle.check();
    try std.testing.expect(!source_report.valid);
    try std.testing.expectEqualStrings("tail_bytes", source_report.issue.?);

    const copied = try handle.copyStableSnapshot(snapshot_path, false);
    try std.testing.expectEqual(snapshot_size, copied.snapshot_size);
    try std.testing.expectEqual(@as(u64, 4), copied.tail_bytes);

    const snapshot_report = try checkFile(allocator, snapshot_path);
    try std.testing.expect(snapshot_report.valid);
    try std.testing.expectEqual(@as(u64, 0), snapshot_report.tail_bytes);

    var snapshot = try native.NativeFile.open(allocator, snapshot_path, true);
    defer snapshot.close();
    const value = (try snapshot.getDocumentAlloc(allocator, "doc:1")).?;
    defer allocator.free(value);
    try std.testing.expectEqualStrings("value", value);
}

test "lite backend native stable snapshot is consistent with active writer" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try testPath(allocator, tmp, "native-backend-snapshot-writer.aflite");
    defer allocator.free(path);
    const snapshot_path = try testPath(allocator, tmp, "native-backend-snapshot-writer-copy.aflite");
    defer allocator.free(snapshot_path);

    var handle = try Handle.create(allocator, path, true);
    defer handle.deinit();

    try handle.native_docstore.?.file.putDocument("doc:committed", "committed");

    var writer = try handle.native_docstore.?.beginWrite();
    defer writer.abort();
    try writer.put("doc:pending", "pending");
    try std.testing.expectError(error.FileBusy, handle.native_docstore.?.beginWrite());

    const copied = try handle.copyStableSnapshot(snapshot_path, false);
    try std.testing.expect(copied.checkpoint_sequence > 0);

    var snapshot = try native.NativeFile.open(allocator, snapshot_path, true);
    defer snapshot.close();

    const committed = (try snapshot.getDocumentAlloc(allocator, "doc:committed")).?;
    defer allocator.free(committed);
    try std.testing.expectEqualStrings("committed", committed);
    try std.testing.expectEqual(@as(?[]u8, null), try snapshot.getDocumentAlloc(allocator, "doc:pending"));
}

test "lite backend auto open requires existing native aflite file" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try testPath(allocator, tmp, "auto-native.aflite");
    defer allocator.free(path);

    try std.testing.expectError(error.FileNotFound, Handle.open(allocator, path, .{}));

    var handle = try Handle.create(allocator, path, true);
    defer handle.deinit();
    try std.testing.expectEqual(EngineKind.native_single_file, handle.engine);
    try handle.native_docstore.?.file.putDocument("doc:auto", "native");

    const report = try handle.check();
    try std.testing.expect(report.valid);
    try std.testing.expectEqual(@as(u64, 1), report.record_count);
}

test "lite backend rejects non-aflite paths" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try testPath(allocator, tmp, "not-lite.db");
    defer allocator.free(path);
    const snapshot_path = try testPath(allocator, tmp, "not-lite-copy.db");
    defer allocator.free(snapshot_path);
    const lite_path = try testPath(allocator, tmp, "valid-source.aflite");
    defer allocator.free(lite_path);

    try std.testing.expect(!isAflitePath(path));
    try std.testing.expectError(error.InvalidArgument, Handle.open(allocator, path, .{}));
    try std.testing.expectError(error.InvalidArgument, checkFile(allocator, path));

    var handle = try Handle.create(allocator, lite_path, true);
    defer handle.deinit();
    try std.testing.expectError(error.InvalidArgument, handle.copyStableSnapshot(snapshot_path, false));
}

test "lite backend auto rejects internal bridge aflite files" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try testPath(allocator, tmp, "auto-bridge.aflite");
    defer allocator.free(path);

    {
        var handle = try Handle.open(allocator, path, .{ .engine = .bridge_lsm_container });
        defer handle.deinit();
        try std.testing.expectEqual(EngineKind.bridge_lsm_container, handle.engine);
        const status = handle.storageStatus();
        try std.testing.expectEqualStrings("aflite-internal", status.format);
        try std.testing.expectEqualStrings("bridge_lsm_container", status.engine);
        try std.testing.expectEqualStrings("lsm_container", status.replay_layout);
        try std.testing.expect(status.index_namespace == null);
    }

    try std.testing.expectError(error.TruncatedNativeHeader, Handle.open(allocator, path, .{}));
}

test "lite backend auto rejects invalid native headers without fallback" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const invalid_magic_path = try testPath(allocator, tmp, "auto-invalid-magic.aflite");
    defer allocator.free(invalid_magic_path);
    const unsupported_version_path = try testPath(allocator, tmp, "auto-unsupported-version.aflite");
    defer allocator.free(unsupported_version_path);

    {
        var encoded: [native.header_size]u8 = @splat(0);
        @memcpy(encoded[0.."AFLITE0X".len], "AFLITE0X");
        var file = try std.Io.Dir.cwd().createFile(std.testing.io, invalid_magic_path, .{});
        defer file.close(std.testing.io);
        try file.writePositionalAll(std.testing.io, &encoded, 0);
    }

    try std.testing.expectError(error.InvalidNativeMagic, Handle.open(allocator, invalid_magic_path, .{}));
    const invalid_report = try checkFile(allocator, invalid_magic_path);
    try std.testing.expect(!invalid_report.valid);
    try std.testing.expectEqualStrings("invalid_magic", invalid_report.issue.?);

    {
        var encoded: [native.header_size]u8 = undefined;
        native.encodeHeader(&encoded, .{});
        std.mem.writeInt(u32, encoded[native.magic.len..][0..4], native.segmented_redo_format_version + 1, .little);
        var file = try std.Io.Dir.cwd().createFile(std.testing.io, unsupported_version_path, .{});
        defer file.close(std.testing.io);
        try file.writePositionalAll(std.testing.io, &encoded, 0);
    }

    try std.testing.expectError(error.UnsupportedNativeFormatVersion, Handle.open(allocator, unsupported_version_path, .{}));
    const unsupported_report = try checkFile(allocator, unsupported_version_path);
    try std.testing.expect(!unsupported_report.valid);
    try std.testing.expectEqualStrings("unsupported_format_version", unsupported_report.issue.?);
}

test "lite backend deferred opens leave derived replay to their external owner" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "deferred-replay.aflite");
    defer a.free(path);
    var target: u64 = 0;
    {
        var handle = try Handle.createWithOptions(a, path, .{ .exclusive = true, .externally_locked = true, .no_sync = true, .io = std.testing.io });
        defer handle.deinit();
        var options = db_mod.OpenOptions{
            .open_mode = .writer_no_replay,
            .start_index_workers = false,
            .start_optional_runtimes = false,
            .start_optional_runtime_workers = false,
        };
        try handle.configureDbOpenOptions(&options);
        var db = try db_mod.DB.open(a, path, options);
        defer db.close();
        try db.addIndex(.{ .name = "body_text", .kind = .full_text, .config_json = "{\"field\":\"body\"}" });
        try db.batch(.{ .writes = &.{.{ .key = "doc", .value = "{\"body\":\"retained replay\"}" }}, .sync_level = .write });
        target = db.core.nextDerivedSequence();
        try std.testing.expect(try db.core.loadAppliedSequence(a, "body_text") < target);
    }
    var handle = try Handle.open(a, path, .{ .externally_locked = true, .no_sync = true, .io = std.testing.io });
    defer handle.deinit();
    var options = db_mod.OpenOptions{
        .defer_index_backfill_on_open = true,
        .start_index_workers = false,
        .start_optional_runtimes = false,
        .start_optional_runtime_workers = false,
    };
    try handle.configureDbOpenOptions(&options);
    var db = try db_mod.DB.open(a, path, options);
    defer db.close();
    try std.testing.expectEqual(target, db.core.nextDerivedSequence());
    try std.testing.expect(try db.core.loadAppliedSequence(a, "body_text") < target);
    try std.testing.expect(!handle.native_docstore.?.file.free_pages_verified);
    const value = (try db.get(a, "doc")).?;
    defer a.free(value);
    try std.testing.expectEqualStrings("{\"body\":\"retained replay\"}", value);
    // Deferral preserves the debt; the owner's normal cooperative replay
    // still publishes it, with ordinary allocator validation before reuse.
    try db.runUntilIdle();
    try std.testing.expect(try db.core.loadAppliedSequence(a, "body_text") >= target);
    // `free_pages_verified` only flips on a real (non-diverting) redo-log
    // checkpoint fold -- the catch-up write just applied above is an
    // ordinary diverting commit under the redo log's default, which never
    // touches the ledger (see `pageAllocatorForDivertingCommit`'s own doc
    // comment). The only thing that folds it here is the store's
    // background ride-along idle-flush timer (`docstore.zig`'s
    // `rideAlongFlushLoop`/`maybeCheckpointRedoLogOnIdleTurn`), started
    // eagerly for any redo-log file regardless of
    // `start_index_workers`/`start_optional_runtime_workers` (both false
    // above) -- `runUntilIdle()` itself never forces a fold for a write
    // this small (nowhere near the log's own 25%-remaining backpressure
    // bound), so asserting `free_pages_verified` immediately after one
    // `runUntilIdle()` call races that independent ~50ms timer: it failed
    // under light system load, where this test's own thread reliably
    // reached the assertion before the timer's first tick. Poll for it
    // instead, the same bounded busy-wait idiom `waitForGateStartedForTest`
    // (docstore.zig) already uses for an independent-thread condition.
    const deadline = std.Io.Clock.awake.now(std.testing.io).addDuration(.fromSeconds(5));
    while (!handle.native_docstore.?.file.free_pages_verified) {
        if (std.Io.Clock.awake.now(std.testing.io).nanoseconds >= deadline.nanoseconds) return error.TestUnexpectedResult;
        @import("antfly_platform").time.yieldNow();
    }
}

test "lite backend native engine can back db primary documents" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try testPath(allocator, tmp, "native-db.aflite");
    defer allocator.free(path);
    var durable_incarnation: u128 = 0;

    {
        var handle = try Handle.create(allocator, path, true);
        defer handle.deinit();

        var db_opts = db_mod.OpenOptions{
            .open_mode = .writer_no_replay,
            .start_index_workers = false,
            .start_optional_runtimes = false,
            .ttl_cleanup = .{ .enabled = false },
        };
        try handle.configureDbOpenOptions(&db_opts);

        var db = try db_mod.DB.open(allocator, path, db_opts);
        defer db.close();
        durable_incarnation = try db.durableRootIncarnation();
        try std.testing.expect(durable_incarnation != 0);

        try db.batch(.{
            .writes = &.{.{
                .key = "doc:lite-native",
                .value = "{\"name\":\"native\"}",
            }},
            .sync_level = .write,
        });

        const value = try db.get(allocator, "doc:lite-native") orelse return error.MissingNativeLiteDocument;
        defer allocator.free(value);
        try std.testing.expectEqualStrings("{\"name\":\"native\"}", value);
    }

    {
        var handle = try Handle.open(allocator, path, .{
            .engine = .native_single_file,
            .read_only = true,
        });
        defer handle.deinit();

        var db_opts = db_mod.OpenOptions{
            .open_mode = .query_readonly,
            .start_index_workers = false,
            .start_optional_runtimes = false,
            .ttl_cleanup = .{ .enabled = false },
        };
        try handle.configureDbOpenOptions(&db_opts);

        var db = try db_mod.DB.open(allocator, path, db_opts);
        defer db.close();
        try std.testing.expectEqual(durable_incarnation, try db.durableRootIncarnation());

        const value = try db.get(allocator, "doc:lite-native") orelse return error.MissingNativeLiteDocument;
        defer allocator.free(value);
        try std.testing.expectEqualStrings("{\"name\":\"native\"}", value);
    }
}

test "lite vector storage isolates containers with the same logical namespace" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path_a = try testPath(allocator, tmp, "vectors-a.aflite");
    defer allocator.free(path_a);
    const path_b = try testPath(allocator, tmp, "vectors-b.aflite");
    defer allocator.free(path_b);
    var handle_a = try Handle.create(allocator, path_a, true);
    defer handle_a.deinit();
    var handle_b = try Handle.create(allocator, path_b, true);
    defer handle_b.deinit();

    for ([_]?[]const u8{ null, "table/a" }) |namespace| {
        var opts_a = db_mod.OpenOptions{ .open_mode = .writer_no_replay, .start_index_workers = false, .start_optional_runtimes = false };
        var opts_b = opts_a;
        if (namespace) |name| {
            try handle_a.configureDbOpenOptionsForNamespace(&opts_a, name);
            try handle_b.configureDbOpenOptionsForNamespace(&opts_b, name);
        } else {
            try handle_a.configureDbOpenOptions(&opts_a);
            try handle_b.configureDbOpenOptions(&opts_b);
        }
        var db_a = try db_mod.DB.open(allocator, path_a, opts_a);
        defer db_a.close();
        var db_b = try db_mod.DB.open(allocator, path_b, opts_b);
        defer db_b.close();
        const storage_a = db_a.core.index_manager.vector_block_storage.?;
        const storage_b = db_b.core.index_manager.vector_block_storage.?;
        const probe_path = try std.fs.path.join(allocator, &.{ opts_a.index_base_path.?, "vector-blocks", "isolation-probe" });
        defer allocator.free(probe_path);
        try storage_a.createDirPath(std.fs.path.dirname(probe_path).?);
        try storage_a.writeFileAbsolute(probe_path, "container a");
        defer storage_a.deleteFileAbsolute(probe_path) catch {};
        try std.testing.expectError(error.FileNotFound, storage_b.fileSize(probe_path));
        const value = try handle_a.native_index_storage.?.storage().readFileAlloc(allocator, probe_path, 64);
        defer allocator.free(value);
        try std.testing.expectEqualStrings("container a", value);
    }
}

test "lite backend namespaced db options isolate tables in one file" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(allocator, tmp, "native-namespaced-db.aflite");
    defer allocator.free(path);
    const logical_path_a = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/table/a", .{tmp.sub_path});
    defer allocator.free(logical_path_a);
    const logical_path_b = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/table/b", .{tmp.sub_path});
    defer allocator.free(logical_path_b);

    var handle = try Handle.create(allocator, path, true);
    defer handle.deinit();
    var opts_a = db_mod.OpenOptions{ .open_mode = .writer_no_replay, .start_index_workers = false, .start_optional_runtimes = false };
    var opts_b = opts_a;
    try handle.configureDbOpenOptionsForNamespace(&opts_a, "table/a");
    try handle.configureDbOpenOptionsForNamespace(&opts_b, "table/b");
    const runtime_a = try handle.runtimeStoreForNamespace("table/a");
    try std.testing.expect(runtime_a == try handle.runtimeStoreForNamespace("table/a"));
    try std.testing.expectEqual(.plaintext, runtime_a.artifact_protection);
    try std.testing.expectEqual(@as(usize, 2), handle.namespace_runtimes.count());
    // A document facade adopts any advertised gate, so advertising one here
    // would serialize ordinary table writes even through a direct open.
    try std.testing.expect(runtime_a.writeSerialization() == .unsupported);
    const sessions = try handle.runtimeStoreForNamespace("system/api-transaction-sessions");
    try std.testing.expect(sessions.writeSerialization() == .intrinsic);
    var db_a = try db_mod.DB.open(allocator, logical_path_a, opts_a);
    defer db_a.close();
    var db_b = try db_mod.DB.open(allocator, logical_path_b, opts_b);
    defer db_b.close();

    try db_a.batch(.{ .writes = &.{.{ .key = "doc:same", .value = "{\"table\":\"a\"}" }}, .sync_level = .write });
    try db_b.batch(.{ .writes = &.{.{ .key = "doc:same", .value = "{\"table\":\"b\"}" }}, .sync_level = .write });
    const value_a = (try db_a.get(allocator, "doc:same")).?;
    defer allocator.free(value_a);
    const value_b = (try db_b.get(allocator, "doc:same")).?;
    defer allocator.free(value_b);
    try std.testing.expectEqualStrings("{\"table\":\"a\"}", value_a);
    try std.testing.expectEqualStrings("{\"table\":\"b\"}", value_b);
    try std.testing.expect(!std.mem.eql(u8, opts_a.index_base_path.?, opts_b.index_base_path.?));
}

test "lite backend adopts embedded root into a move-stable standalone namespace" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(allocator, tmp, "embedded-standalone.aflite");
    defer allocator.free(path);
    const logical_path = try std.fmt.allocPrint(allocator, ".zig-cache/tmp/{s}/group-42/table-db", .{tmp.sub_path});
    defer allocator.free(logical_path);

    // Model data produced by `antfly lite batch` in the embedded root.
    {
        var handle = try Handle.create(allocator, path, true);
        defer handle.deinit();
        try handle.markEmbeddedArtifact();
        var opts = db_mod.OpenOptions{ .open_mode = .writer_no_replay, .start_index_workers = false, .start_optional_runtimes = false };
        try handle.configureDbOpenOptions(&opts);
        var db = try db_mod.DB.open(allocator, path, opts);
        defer db.close();
        try db.batch(.{ .writes = &.{.{ .key = "doc:portable", .value = "{\"source\":\"embedded\"}" }}, .sync_level = .write });
    }

    // The first standalone serve persists the logical table alias before it
    // exposes catalog metadata.
    {
        var handle = try Handle.open(allocator, path, .{});
        defer handle.deinit();
        try std.testing.expect(try handle.isEmbeddedArtifact());
        try std.testing.expect(try handle.embeddedRootHasUserDocuments());
        try handle.adoptEmbeddedRootAsNamespace("/var/lib/antfly/group-42/table-db");
        var opts = db_mod.OpenOptions{ .open_mode = .writer_no_replay, .start_index_workers = false, .start_optional_runtimes = false };
        try handle.configureDbOpenOptionsForNamespace(&opts, "/different/root/group-42/table-db");
        try std.testing.expectEqualStrings(native_index_base_path, opts.index_base_path.?);
        var db = try db_mod.DB.open(allocator, logical_path, opts);
        defer db.close();
        const value = (try db.get(allocator, "doc:portable")) orelse return error.MissingAdoptedEmbeddedDocument;
        defer allocator.free(value);
        try std.testing.expectEqualStrings("{\"source\":\"embedded\"}", value);
    }

    // Reopen after a file move/data-directory change resolves the same stable
    // group namespace from the artifact catalog rather than the host path.
    {
        var handle = try Handle.open(allocator, path, .{ .read_only = true });
        defer handle.deinit();
        try std.testing.expect(handle.hasStandaloneRootAdoption());
        try std.testing.expect(try handle.embeddedRootHasUserDocuments());
        var opts = db_mod.OpenOptions{ .open_mode = .query_readonly, .start_index_workers = false, .start_optional_runtimes = false };
        try handle.configureDbOpenOptionsForNamespace(&opts, "/mnt/restored/group-42/table-db");
        var db = try db_mod.DB.open(allocator, logical_path, opts);
        defer db.close();
        const value = (try db.get(allocator, "doc:portable")) orelse return error.MissingReopenedAdoptedDocument;
        defer allocator.free(value);
        try std.testing.expectEqualStrings("{\"source\":\"embedded\"}", value);
    }
}

test "lite backend rejects root adoption after the target namespace opens" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(allocator, tmp, "embedded-adoption-open.aflite");
    defer allocator.free(path);

    var handle = try Handle.create(allocator, path, true);
    defer handle.deinit();
    var opts = db_mod.OpenOptions{};
    try handle.configureDbOpenOptionsForNamespace(&opts, "docs");
    try std.testing.expectError(error.LiteNamespaceAlreadyOpened, handle.adoptEmbeddedRootAsNamespace("docs"));
    try std.testing.expect(!handle.hasStandaloneRootAdoption());
}

test "lite backend fails closed on unknown artifact profile and invalid root alias" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const profile_path = try testPath(allocator, tmp, "invalid-profile.aflite");
    defer allocator.free(profile_path);
    {
        var handle = try Handle.create(allocator, profile_path, true);
        try handle.native_docstore.?.file.putCatalogRecord(artifact_profile_catalog_key, "future-unknown-profile");
        handle.deinit();
    }
    try std.testing.expectError(error.InvalidLiteArtifactProfile, Handle.open(allocator, profile_path, .{}));

    const alias_path = try testPath(allocator, tmp, "invalid-alias.aflite");
    defer allocator.free(alias_path);
    {
        var handle = try Handle.create(allocator, alias_path, true);
        try handle.native_docstore.?.file.putCatalogRecord(root_namespace_alias_catalog_key, "/host/path/group-1/table-db");
        handle.deinit();
    }
    try std.testing.expectError(error.InvalidLiteRootNamespaceAlias, Handle.open(allocator, alias_path, .{}));
}

test "lite backend native open requires an existing file" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try testPath(allocator, tmp, "native-missing.aflite");
    defer allocator.free(path);

    try std.testing.expectError(error.FileNotFound, Handle.open(allocator, path, .{ .engine = .native_single_file }));
    try std.testing.expectError(error.FileNotFound, Handle.open(allocator, path, .{
        .engine = .native_single_file,
        .read_only = true,
    }));
}

test "lite backend recovers vector crash orphans only on writer reopen" {
    const alloc = std.testing.allocator;
    const Connection = @import("connection.zig").Connection;
    const VectorStore = @import("../vector_block_store.zig").Store;
    const VectorWriter = @import("antfly_vectorindex").vector_block.Writer;
    const root = "__antfly_lite/vector-blocks";
    const orphan = root ++ "/block-99-0.afvb";
    const unrelated = "__antfly_lite/tables/other/vector-blocks/block-99-0.afvb";
    for ([_]bool{ false, true }) |published| {
        var fixture = try @import("../../common/test_directory.zig").TestDirectory.init("recovery.aflite");
        defer fixture.cleanup();
        {
            var db = try Connection.create(alloc, fixture.path(), true);
            defer db.close();
        }
        var sequence: u64 = undefined;
        {
            var handle = try Handle.open(alloc, fixture.path(), .{});
            defer handle.deinit();
            var opts = db_mod.OpenOptions{};
            try handle.configureDbOpenOptions(&opts);
            const storage = opts.index_backends.vector_block_storage.?;
            if (published) {
                var blocks = try VectorStore.open(alloc, storage, root);
                defer blocks.deinit();
                var writer = try VectorWriter.init(alloc, 1, 0, 1, 0);
                defer writer.deinit();
                try writer.appendVector("artifact", 0, 1, &.{1.0});
                const bytes = try writer.build();
                defer alloc.free(bytes);
                try blocks.publishGeneration(1, 0, &.{.{ .shard_id = 0, .bytes = bytes }}, true);
            }
            try storage.writeFileAbsolute(orphan, "orphan");
            try storage.writeFileAbsolute(root ++ "/unmanaged", "keep");
            try storage.writeFileAbsolute(unrelated, "keep");
        }
        // Closing joins maintenance; measure the checkpoint after its final
        // retirement publication so the read-only reopen is the only activity.
        {
            var snapshot = try @import("native.zig").NativeFile.open(alloc, fixture.path(), true);
            defer snapshot.close();
            sequence = snapshot.activeCheckpoint().commit_sequence;
        }
        for ([_]db_mod.OpenOptions.OpenMode{ .query_readonly, .writer }) |mode| {
            var db = try Connection.open(alloc, fixture.path(), mode);
            defer db.close();
            var opts = db_mod.OpenOptions{};
            try db.backend.configureDbOpenOptions(&opts);
            const storage = opts.index_backends.vector_block_storage.?;
            if (mode == .query_readonly) {
                try std.testing.expectEqual(sequence, db.backend.native_docstore.?.file.activeCheckpoint().commit_sequence);
                try std.testing.expectEqual(@as(u64, 6), try storage.fileSize(orphan));
                if (!published) try std.testing.expectError(error.FileNotFound, storage.fileSize(root ++ "/wal-1.afvw"));
            } else {
                try std.testing.expectError(error.FileNotFound, storage.fileSize(orphan));
            }
            try std.testing.expectEqual(@as(u64, 4), try storage.fileSize(unrelated));
            try std.testing.expectEqual(@as(u64, 4), try storage.fileSize(root ++ "/unmanaged"));
            if (published) {
                var blocks = try VectorStore.openReadOnlyWithBlocks(alloc, storage, root);
                defer blocks.deinit();
                var scratch: [1]f32 = undefined;
                try std.testing.expectEqualSlices(f32, &.{1.0}, try (try blocks.get("artifact", 0, 1)).vector.decodeInto(&scratch));
            }
        }
    }
}

test "lite backend keeps vector blocks inside each single file and namespace" {
    const alloc = std.testing.allocator;
    var fixture = try @import("../../common/test_directory.zig").TestDirectory.init("vectors.aflite");
    defer fixture.cleanup();
    for ([_]bool{ false, true }) |reopen| {
        var handle = if (reopen) try Handle.open(alloc, fixture.path(), .{}) else try Handle.create(alloc, fixture.path(), true);
        defer handle.deinit();
        for ([_]?[]const u8{ null, "tables/a", "tables/b" }, 0..) |namespace, index| {
            var opts = db_mod.OpenOptions{};
            if (namespace) |name| try handle.configureDbOpenOptionsForNamespace(&opts, name) else try handle.configureDbOpenOptions(&opts);
            const storage = opts.index_backends.vector_block_storage orelse return error.MissingVectorBlockStorage;
            const path = try std.fmt.allocPrint(alloc, "{s}/vector-blocks/test.afvb", .{opts.index_base_path.?});
            defer alloc.free(path);
            const payload = try std.fmt.allocPrint(alloc, "namespace-{d}", .{index});
            defer alloc.free(payload);
            if (!reopen) try storage.writeFileAbsolute(path, payload);
            const read = try storage.readFileAlloc(alloc, path, 64);
            defer alloc.free(read);
            try std.testing.expectEqualStrings(payload, read);
        }
    }
}

test "lite native artifact cache accounting survives owned backend resource shutdown" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "retained-cache-owner.aflite");
    defer a.free(path);
    var handle = try Handle.createWithOptions(a, path, .{ .exclusive = true, .no_sync = true, .io = std.testing.io });
    var open = true;
    defer if (open) handle.deinit();
    const bytes = try a.alloc(u8, 128 * 1024);
    defer a.free(bytes);
    @memset(bytes, 73);
    const storage = handle.native_index_storage.?.storage();
    try storage.writeFileAbsolute(native_index_base_path ++ "/segments/retained", bytes);
    var source = try handle.native_docstore.?.openArtifactSource(native_index_base_path ++ "/segments/retained");
    defer source.close();
    var out: [16]u8 = undefined;
    try source.readInto(0, &out);
    const resources = handle.owned_resource_manager.?;
    try std.testing.expect(resources.sliceStats(.lite_native_page_cache).used_bytes > 0);
    handle.deinit();
    open = false;
    try source.readInto(100 * 1024, &out);
    try std.testing.expectEqualSlices(u8, bytes[100 * 1024 ..][0..16], &out);
    try std.testing.expect(resources.sliceStats(.lite_native_page_cache).used_bytes > 0);
}

test "lite native retained range reader releases caches before owned manager shutdown" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(a, tmp, "range-reader-close.aflite");
    defer a.free(path);
    var handle = try Handle.createWithOptions(a, path, .{ .exclusive = true, .no_sync = true, .io = std.testing.io });
    var open = true;
    defer if (open) handle.deinit();
    const segments = @import("../../segment.zig");
    var writer = segments.SegmentWriter.init(a);
    defer writer.deinit();
    try writer.addStoredDocBorrowed("row", "{}");
    const bytes = try writer.build();
    defer a.free(bytes);
    try handle.native_index_storage.?.storage().writeFileAbsolute(native_index_base_path ++ "/segments/probe", bytes);
    const source = try handle.native_docstore.?.openArtifactSource(native_index_base_path ++ "/segments/probe");
    var reader = try segments.RangeSegmentReader.init(a, source, .{});
    defer reader.deinit();
    var out: [1]u8 = undefined;
    try reader.source.readInto(0, &out);
    handle.deinit();
    open = false;
    try reader.source.readInto(0, &out);
}

test "lite backend writer migrates legacy format before index initialization" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(alloc, tmp, "legacy-text.aflite");
    defer alloc.free(path);
    {
        var legacy = try native.NativeFile.createWithIo(alloc, io, path, .{});
        defer legacy.close();
        try legacy.putDocument("doc", "retained");
        try std.testing.expect(!legacy.header.versioned_text_required);
    }
    {
        var backend = try Handle.open(alloc, path, .{ .io = io });
        defer backend.deinit();
        try std.testing.expect(backend.native_docstore.?.file.header.versioned_text_required);
    }
    var reader = try Handle.open(alloc, path, .{ .io = io, .read_only = true });
    defer reader.deinit();
    const store = reader.native_docstore.?;
    try std.testing.expect(store.file.header.versioned_text_required);
    const value = (try store.file.getDocumentAlloc(alloc, "doc")).?;
    defer alloc.free(value);
    try std.testing.expectEqualStrings("retained", value);
}

test "encrypted full text scratch uses protected runs for root and named Lite builds after a cold reopen" {
    if (comptime @import("builtin").os.tag == .freestanding) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/text.aflite", .{tmp.sub_path});
    defer a.free(path);
    const key_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/ring", .{tmp.sub_path});
    defer a.free(key_path);
    try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data =
        \\{"active":"text","keys":[{"id":"text","key":"abababababababababababababababababababababababababababababababab"}]}
    });
    var ring = @import("../../common/secret_keyring.zig").Keyring{ .alloc = a, .io = io, .path = key_path };
    const payload = try a.alloc(u8, 128 * 1024);
    defer a.free(payload);
    var rng = std.Random.DefaultPrng.init(71043);
    rng.random().bytes(payload);
    for ([_]bool{ false, true }) |reopened| {
        // Keep the absolute reserve without scaling this small fixture to the host disk.
        var resources = resource_manager_mod.ResourceManager.init(.{ .disk_safety_floor_divisor = 0 });
        defer resources.deinit(a);
        var handle = if (reopened)
            try Handle.open(a, path, .{ .resource_manager = &resources, .file_key_provider = ring.provider(), .io = io })
        else
            try Handle.createWithOptions(a, path, .{ .resource_manager = &resources, .file_key_provider = ring.provider(), .io = io, .reclamation = .{ .enabled = false } });
        defer handle.deinit();
        try std.testing.expectEqual(.protected, handle.native_runtime_store.?.artifact_protection);
        const catalog = try handle.runtimeStoreForNamespace("system/metadata");
        try std.testing.expectEqual(.protected, catalog.artifact_protection);
        for ([_]?[]const u8{ null, "tables/patients" }) |namespace| {
            var opts = db_mod.OpenOptions{ .start_index_workers = false, .start_optional_runtimes = false, .ttl_cleanup = .{ .enabled = false } };
            if (namespace) |name| try handle.configureDbOpenOptionsForNamespace(&opts, name) else try handle.configureDbOpenOptions(&opts);
            var db = try db_mod.DB.open(a, path, opts);
            defer db.close();
            if (!reopened) {
                try db.batch(.{ .writes = &.{.{ .key = "public", .value = "{\"body\":\"orchard orange\"}" }} });
                try db.addIndex(.{ .name = "text", .kind = .full_text, .config_json = "{}" });
            }
            const entry = db.core.index_manager.textIndexEntry("text").?;
            try std.testing.expect(entry.persistent.privateScratchDirectory("untrusted fallback") == null);
            try std.testing.expect(entry.persistent.scratch_requires_encryption);
            try std.testing.expectEqualStrings(std.fs.path.dirname(path).?, entry.persistent.scratch_dir.?);
            if (!reopened) {
                const fields = [_]@import("../../introducer.zig").TypedFieldValue{.{ .field_name = "large", .value_type = .bytes_val, .value = .{ .bytes_val = payload } }};
                _ = try db.core.index_manager.indexTextKernelDocuments("text", &.{.{ .id = "typed", .stored_data = "{}", .typed_fields = &fields, .text_fields = &.{}, .doc_ordinal = 3, .doc_version = try @import("../persistent.zig").DocVersion.of(1 << 20, 0) }});
            }
            var result = try db.search(a, .{ .index_name = "text", .query = .{ .match = .{ .field = "body", .text = "orchard" } }, .limit = 10 });
            defer result.deinit();
            try std.testing.expectEqual(@as(u32, 1), result.total_hits);
        }
    }
}

test "encrypted sparse scratch compacts and cold reopens directory and named Lite indexes" {
    if (comptime @import("builtin").os.tag == .freestanding) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "keys", .data =
        \\{"active":"s","keys":[{"id":"s","key":"abababababababababababababababababababababababababababababababab"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, "keys", a);
    defer a.free(key_path);
    var ring = @import("../../common/secret_keyring.zig").Keyring{ .alloc = a, .io = io, .path = key_path };
    var directory = try @import("../../common/test_directory.zig").TestDirectory.init("protected-sparse-scratch");
    defer directory.cleanup();
    var historical = try @import("../../common/test_directory.zig").TestDirectory.init("historical-sparse-scratch");
    defer historical.cleanup();
    const path = try std.fs.path.join(a, &.{ std.fs.path.dirname(key_path).?, "sparse.aflite" });
    defer a.free(path);
    for ([_]bool{ false, true }) |reopened| {
        for ([_]bool{ false, true }) |indexes_enrolled| {
            var opts = db_mod.OpenOptions{ .start_index_workers = false, .start_optional_runtimes = false };
            opts.primary_backend = .{ .lsm = @import("../db/config.zig").primary_lsm_options_default };
            opts.primary_backend.lsm.directory_key = .{ .io = io, .provider = ring.provider(), .owner = "sparse-owner", .index_format = if (indexes_enrolled) .graph else .primary };
            var db = try db_mod.DB.open(a, if (indexes_enrolled) directory.path() else historical.path(), opts);
            defer db.close();
            try std.testing.expectEqual(indexes_enrolled, db.core.index_manager.protection.owner() != null);
            if (!indexes_enrolled) {
                try std.testing.expect(db.core.index_manager.protection.protectScratch());
                try std.testing.expectError(error.LsmDirectoryIndexProtectionRequired, db.addIndex(.{ .name = "text", .kind = .full_text, .config_json = "{}" }));
                try std.testing.expect(db.core.index_manager.textIndexEntry("text") == null);
                continue;
            }
            if (!reopened) try db.addIndex(.{ .name = "text", .kind = .full_text, .config_json = "{}" });
            const text = &db.core.index_manager.textIndexEntry("text").?.persistent;
            try std.testing.expect(text.text_scopes != null);
            try std.testing.expect(text.scratch_requires_encryption);
            try std.testing.expect(text.privateScratchDirectory("untrusted fallback") == null);
            const scratch = text.mergeScratch() orelse return error.MissingProtectedScratch;
            try std.testing.expectEqualStrings(text.segment_files.?.root_dir, scratch.directory);
            try exerciseSparseScratch(&db, io, reopened, null);
        }
        var handle = if (reopened) try Handle.open(a, path, .{ .file_key_provider = ring.provider(), .io = io }) else try Handle.createWithOptions(a, path, .{ .file_key_provider = ring.provider(), .io = io, .reclamation = .{ .enabled = false } });
        defer handle.deinit();
        for ([_]?[]const u8{ null, "tables/patients" }) |namespace| {
            var opts = db_mod.OpenOptions{ .start_index_workers = false, .start_optional_runtimes = false };
            if (namespace) |name| try handle.configureDbOpenOptionsForNamespace(&opts, name) else try handle.configureDbOpenOptions(&opts);
            var db = try db_mod.DB.open(a, path, opts);
            defer db.close();
            try exerciseSparseScratch(&db, io, reopened, std.fs.path.dirname(path).?);
        }
    }
}

fn exerciseSparseScratch(db: *db_mod.DB, io: std.Io, reopened: bool, lite_directory: ?[]const u8) !void {
    const a = std.testing.allocator;
    const sparse = @import("../../sparse/sparse.zig");
    const manager = db.core.index_manager;
    if (lite_directory != null) try std.testing.expect(manager.protection == .scratch_only);
    const score = manager.sparseScratchOptions(io, "/unused-sparse-fallback").?;
    try std.testing.expectEqualStrings(lite_directory orelse manager.base_path, score.directory);
    if (!reopened) {
        var ids: [32][32]u8 = undefined;
        var writes: [32]@import("../db/types.zig").BatchWrite = undefined;
        for (&ids, &writes, 0..) |*buf, *write, i| {
            write.* = .{ .key = try std.fmt.bufPrint(buf, "sensitive-sparse-{d:0>3}", .{i}), .value = "{}" };
        }
        try db.batch(.{ .writes = &writes });
        try db.addIndex(.{ .name = "terms", .kind = .sparse_vector, .config_json = "{\"field\":\"weights\"}" });
    }
    const index = &manager.sparseIndex("terms").?.index;
    if (!reopened) {
        // Each independent bulk batch creates an immutable source for the real
        // scheduler. Thirty-two sources reach its ordinary compaction threshold.
        for (0..32) |i| {
            var key: [32]u8 = undefined;
            const id = try std.fmt.bufPrint(&key, "sensitive-sparse-{d:0>3}", .{i});
            try index.batchWithOptions(&.{.{ .doc_id = id, .vec = .{ .indices = &.{1}, .values = &.{@floatFromInt(i + 1)} } }}, &.{}, .{ .prefer_bulk_build = true, .assume_new_doc_ids = true });
        }
        var task = (try manager.beginSparseCompactionTask()) orelse return error.TestExpectedEqual;
        defer task.deinit(a);
        try std.testing.expectEqualStrings(score.directory, task.task.scratch.?.directory);
        var result = try @TypeOf(manager.*).executeSparseCompactionTask(a, &task);
        defer result.deinit(a);
        try std.testing.expect(result.pages != null);
        try std.testing.expect(result.directory_run != null);
        try std.testing.expect(result.proofs != null);
        try std.testing.expect(result.map_sort != null);
        try std.testing.expect(try manager.finishSparseCompactionTask(&task, &result));
    }
    const query = sparse.SparseVector{ .indices = &.{1}, .values = &.{1} };
    const hits = try index.searchConstrained(a, &query, 3, .{ .max_score_docs = 1, .score_spill = score });
    defer sparse.SparseIndex.freeResults(a, hits);
    try std.testing.expectEqual(@as(usize, 3), hits.len);
    try std.testing.expectEqualStrings("sensitive-sparse-031", hits[0].doc_id);
    try std.testing.expectEqual(@as(f32, 32), hits[0].score);
    var public = try db.search(a, .{ .index_name = "terms", .query = .{ .sparse_knn = .{ .indices = query.indices, .values = query.values, .k = 3 } }, .limit = 3 });
    defer public.deinit();
    try std.testing.expectEqual(@as(usize, 3), public.hits.len);
    try std.testing.expectEqualStrings(hits[0].doc_id, public.hits[0].id);
}

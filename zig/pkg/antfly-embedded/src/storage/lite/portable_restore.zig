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

//! Local portable generation construction and atomic publication. Remote
//! backup locations and server promotion manifests stay in restore_staging.
const std = @import("std");
const builtin = @import("builtin");
const platform_time = @import("antfly_platform").time;
const CancellationToken = @import("antfly_cancellation").CancellationToken;

pub const max_afb_file_bytes: usize = 16 * 1024 * 1024 * 1024;

const Allocator = std.mem.Allocator;
pub const connection = @import("connection.zig");
pub const db_mod = @import("antfly_source_root").antfly_sources.physical_db;
pub const fs_paths = @import("antfly_runtime_fs").fs_paths;
pub const LiteDb = connection.Connection;
pub const portable_generation_lease_magic = "antfly-lite-portable-generation-v1\n";
var test_fail_published_file_directory_sync: std.atomic.Value(bool) = .init(false);

/// A portable restore owns its data file and coordination files until
/// publication. Reusing a staging path could associate stale redo state
/// with a newly allocated inode.
pub const PrivateRestoreFile = struct {
    directory: []const u8,
    path: []const u8,

    pub fn create(allocator: Allocator, io: std.Io, destination: []const u8) !PrivateRestoreFile {
        var nonce: [16]u8 = undefined;
        try io.randomSecure(&nonce);
        const directory = try std.fmt.allocPrint(allocator, "{s}/.antfly-lite-restore-{x}", .{
            std.fs.path.dirname(destination) orelse ".", nonce,
        });
        errdefer allocator.free(directory);
        const path = try std.fs.path.join(allocator, &.{ directory, "restore.aflite" });
        errdefer allocator.free(path);
        try std.Io.Dir.cwd().createDir(io, directory, .fromMode(0o700));
        return .{ .directory = directory, .path = path };
    }

    pub fn deinit(self: PrivateRestoreFile, allocator: Allocator, io: std.Io) void {
        std.Io.Dir.cwd().deleteTree(io, self.directory) catch |err| {
            std.log.warn("cannot remove Lite restore staging directory {s}: {s}", .{ self.directory, @errorName(err) });
        };
        allocator.free(self.path);
        allocator.free(self.directory);
    }
};

const PreparedGenerationAdoption = struct {
    live: *@import("backend.zig").Handle,
    prepared: *@import("backend.zig").Handle,
    workspace: *@import("docstore.zig").Store.GenerationWorkspace,
    target_path: []const u8,
    profile: *RestoreWorkProfile,

    fn adopt(context: PreparedGenerationAdoption) !db_mod.DB.PortableGenerationPublication {
        const outcome = try context.live.native_docstore.?.replaceWithPreparedGenerationAt(context.prepared.native_docstore.?, context.target_path);
        // Observe the file handoff separately from live index activation.
        // Defer diagnostic output until the publication fence has been released.
        if (context.profile.phases) context.profile.captureAdoption();
        // The prepared owner now holds the retired descriptor. Close it
        // before releasing its bytes, including on uncertain durability.
        // The importer's unconditional deferred deinit is idempotent.
        context.prepared.deinit();
        context.workspace.finishStaging();
        return switch (outcome) {
            .complete => .complete,
            .durability_unknown => .durability_unknown,
        };
    }
};

/// Confirms that a previously renamed Lite file is crash-durable. A failure
/// occurs after the rename commit point and must therefore be translated by
/// callers to `DurabilityOutcomeUnknown`, never to a normal retryable error.
pub fn confirmPublishedFileDurability(io: std.Io, path: []const u8) !void {
    if (builtin.is_test and test_fail_published_file_directory_sync.swap(false, .acq_rel)) {
        return error.InjectedPublishedFileDirectorySyncFailure;
    }
    try fs_paths.syncDirPortable(io, std.fs.path.dirname(path) orelse ".");
}

pub fn failNextPublishedFileDirectorySyncForTest() void {
    std.debug.assert(builtin.is_test);
    test_fail_published_file_directory_sync.store(true, .release);
}

pub fn isImportTargetEmpty(allocator: Allocator, db: *db_mod.DB) !bool {
    return try db.isPortableImportTargetEmpty(allocator);
}

pub fn finalizeRestoredLiteDb(allocator: Allocator, db: *db_mod.DB) !void {
    return finalizeRestoredLiteDbControlled(allocator, db, .none);
}

pub fn finalizeRestoredLiteDbControlled(allocator: Allocator, db: *db_mod.DB, cancellation: CancellationToken) !void {
    try cancellation.check();
    var profile = RestoreWorkProfile.init();
    // A live owner can quarantine an index and keep serving other work.
    // A private restore must never publish that partial catalog, even if a
    // retry could open the partially written index without a backfill.
    if (db.core.index_manager.hasLoadFailures()) return error.RestoreIndexLoadIncomplete;
    _ = try db.rebuildDenseIndexesForTargetCoverage(allocator);
    profile.mark(db, "rebuildDenseIndexesForTargetCoverage");
    try cancellation.check();
    _ = try db.rebuildSparseIndexesForTargetCoverage(allocator);
    profile.mark(db, "rebuildSparseIndexesForTargetCoverage");
    try cancellation.check();
    try db.rebuildGraphIndexesForTargetCoverage(allocator);
    profile.mark(db, "rebuildGraphIndexesForTargetCoverage");
    try cancellation.check();
    _ = try db.replayGeneratedEnrichmentsFromStoredDocs(allocator);
    profile.mark(db, "replayGeneratedEnrichmentsFromStoredDocs");
    {
        defer profile.mark(db, "runUntilIdle");
        try db.runUntilIdleWithCancellation(cancellation);
    }
    try cancellation.check();
    if (db.core.index_manager.hasLoadFailures() or db.core.index_manager.hasRepairUnavailableIndexes() or
        try db.hasPendingIndexRepairIntents(allocator)) return error.RestoreIndexLoadIncomplete;
    try cancellation.check();
    try db.sync(true);
    profile.mark(db, "sync");
    try cancellation.check();
    try db.syncIndexes(true);
    profile.mark(db, "syncIndexes");
    try cancellation.check();
}

/// Populates a disposable Lite generation. All archive writes are bounded by
/// portable block size; callers must delete the file if this returns an error.
pub fn populateUnpublishedLiteDb(allocator: Allocator, db: *db_mod.DB, backup: []const u8) !void {
    var profile = RestoreWorkProfile.init();
    try db.importPortableIntoUnpublishedEmpty(allocator, backup, connection.embeddedRootIdentity());
    profile.mark(db, "import");
    try finalizeRestoredLiteDb(allocator, db);
}

/// File-backed population path for bounded-memory CLI restores.
pub fn populateUnpublishedLiteDbFromPortableFile(
    allocator: Allocator,
    db: *db_mod.DB,
    io: std.Io,
    file: std.Io.File,
    file_size: u64,
) !void {
    return populateUnpublishedLiteDbFromPortableFileControlled(allocator, db, io, file, file_size, .none);
}

pub fn populateUnpublishedLiteDbFromPortableFileControlled(
    allocator: Allocator,
    db: *db_mod.DB,
    io: std.Io,
    file: std.Io.File,
    file_size: u64,
    cancellation: CancellationToken,
) !void {
    try cancellation.check();
    try db.importPortableFileIntoUnpublishedEmpty(
        allocator,
        io,
        file,
        file_size,
        connection.embeddedRootIdentity(),
        cancellation,
    );
    try finalizeRestoredLiteDbControlled(allocator, db, cancellation);
}

/// Builds and finalizes a complete sibling generation, then atomically adopts
/// it into an already-open, strictly pristine Lite DB. All expensive/failure-
/// prone index and enrichment construction precedes the publication boundary.
pub fn importPortableIntoLiteDb(
    allocator: Allocator,
    db: *db_mod.DB,
    lite_backend: *@import("backend.zig").Handle,
    backup: []const u8,
) !void {
    const Populate = struct {
        fn run(bytes: []const u8, a: Allocator, prepared: *LiteDb) !void {
            try populateUnpublishedLiteDb(a, &prepared.db, bytes);
        }
    };
    try importPreparedIntoLiteDb(allocator, db, lite_backend, connection.embeddedRootIdentity(), backup, Populate.run);
}

/// Publishes a fully populated database generation, including named namespaces.
pub fn importPreparedIntoLiteDb(
    allocator: Allocator,
    db: *db_mod.DB,
    lite_backend: *@import("backend.zig").Handle,
    root_identity: db_mod.DocIdentityNamespace,
    context: anytype,
    comptime populate: anytype,
) !void {
    return importStagedIntoLiteDb(allocator, db, lite_backend, root_identity, context, null, populate);
}

/// Large merge buffers allocated through libc can stay resident after
/// release and accumulate across the idle drain. Map large allocations
/// directly for disposable stream entries and private index runtimes.
/// Preserve caller wrappers and the allocators used by the file owner,
/// resource manager and published runtime.
pub fn unpublishedRuntimeAllocator(allocator: Allocator) Allocator {
    if (comptime builtin.link_libc and !builtin.single_threaded and builtin.os.tag != .freestanding) {
        if (allocator.vtable == std.heap.c_allocator.vtable) {
            return if (@import("antfly_platform").env.getenvBool("ANTFLY_LITE_RESTORE_LOW_MEMORY"))
                @import("restore_allocator.zig").allocator
            else
                std.heap.smp_allocator;
        }
    }
    return allocator;
}

/// A private generation has a single producer. Let runUntilIdle drain
/// text merges synchronously, so a background task cannot hold a source
/// across the drain and race publication against closing the generation.
/// Live owners and unrelated worker policies are unchanged.
pub fn configureUnpublishedIndexes(opts: *db_mod.OpenOptions, staged: bool) void {
    opts.text_merge.enabled = false;
    if (staged) {
        // Activation replaces the catalog and rebuilds from authenticated
        // rows. A resident replay worker can capture the old catalog or
        // wait on an artifact target before the rebuild publishes it.
        // The private owner drains replay synchronously before adoption.
        opts.start_index_workers = false;
        opts.defer_index_backfill_on_open = true;
        opts.defer_derived_replay_on_open = true;
    }
}

/// A supplied stage consumes and authenticates the input. Populate then reads
/// the stored records and may run again if index activation needs wider pages.
pub fn importStagedIntoLiteDb(
    allocator: Allocator,
    db: *db_mod.DB,
    lite_backend: *@import("backend.zig").Handle,
    root_identity: db_mod.DocIdentityNamespace,
    context: anytype,
    comptime stage: anytype,
    comptime populate: anytype,
) !void {
    var profile = RestoreWorkProfile.init();
    if (!(try db.isPortableImportTargetEmpty(allocator))) return error.LiteImportTargetNotEmpty;
    if (lite_backend.engine != .native_single_file) return error.UnsupportedOperation;

    var io_impl = std.Io.Threaded.init(allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    const target_path = try @import("native.zig").realPathAlloc(allocator, io, lite_backend.native_docstore.?.file.path);
    defer allocator.free(target_path);
    const prefix = try portableGenerationPrefix(allocator, target_path);
    defer allocator.free(prefix);
    var nonce: [16]u8 = undefined;
    try io.randomSecure(&nonce);
    const tmp_path = try std.fmt.allocPrint(
        allocator,
        "{s}/{s}{x}.aflite",
        .{ std.fs.path.dirname(target_path) orelse ".", prefix, nonce },
    );
    defer allocator.free(tmp_path);

    scavengePortableRestoreGenerations(allocator, io, target_path) catch |err| {
        std.log.warn("Lite portable restore scavenging failed target={s} class={s}", .{ target_path, @errorName(err) });
    };
    const tmp_lock_path = try std.fmt.allocPrint(allocator, "{s}.lock", .{tmp_path});
    defer allocator.free(tmp_lock_path);
    defer deleteFileIfExists(io, tmp_lock_path) catch {};
    const tmp_region_path = try std.fmt.allocPrint(allocator, "{s}.aflite-lock", .{tmp_path});
    defer allocator.free(tmp_region_path);
    defer deleteFileIfExists(io, tmp_region_path) catch {};
    errdefer deleteFileIfExists(io, tmp_path) catch {};

    var workspace = try lite_backend.native_docstore.?.reserveGenerationWorkspace();
    defer {
        // Close the prepared owner (later defers) and remove failed staging
        // bytes before making their reservation available to live appends.
        deleteFileIfExists(io, tmp_path) catch {};
        workspace.deinit();
    }
    var staged_backend = staged: {
        var protection = try lite_backend.native_docstore.?.captureGenerationKey(allocator);
        defer if (protection) |*key| key.deinit(allocator);
        break :staged try @import("backend.zig").Handle.createWithOptions(allocator, tmp_path, .{
            .exclusive = true,
            // The private generation overlaps the live owner through adoption.
            // Charge its primary, namespace indexes and compactions to the
            // same limits. The live owner outlives this borrowed handle.
            .resource_manager = db.core.index_manager.resource_manager orelse lite_backend.native_docstore.?.resource_manager,
            .generation_key = if (protection) |*key| key else null,
            .page_size = lite_backend.native_docstore.?.file.header.page_size,
            .reclamation = workspace.options,
            .no_sync = lite_backend.native_docstore.?.file.no_sync,
            .writer_lock_marker = portable_generation_lease_magic,
        });
    };
    var staged_backend_owned = true;
    errdefer if (staged_backend_owned) staged_backend.deinit();
    var staged_opts = db_mod.OpenOptions{ .identity_namespace = root_identity, .prefer_existing_identity_namespace = false };
    try staged_backend.configureDbOpenOptions(&staged_opts);
    profile.markTime("prepare_generation");
    if (comptime @TypeOf(stage) != @TypeOf(null)) {
        try stage(context, allocator, &staged_backend, tmp_path, staged_opts);
        profile.markFile("stage_primary", &staged_backend);
    }
    var prepared = try activateUnpublishedLite(allocator, &staged_backend, tmp_path, staged_opts, &profile, context, @TypeOf(stage) != @TypeOf(null), populate);
    staged_backend_owned = false;
    var prepared_live = true;
    errdefer if (prepared_live) prepared.close();
    var prepared_runtime = try db.preparePortableRuntimeMetadata(
        prepared.db.core.store,
        prepared.db.core.identity_namespace,
    );
    defer prepared_runtime.deinit();

    // Quiesce the prepared runtime before moving its native file descriptor.
    // Finalization above already synced both primary and derived state.
    prepared.db.close();
    var prepared_backend = prepared.backend;
    prepared_live = false;
    prepared = undefined;
    defer prepared_backend.deinit();
    profile.markFile("close_generation", &prepared_backend);

    try db.adoptPreparedPortableGenerationIfEmpty(
        allocator,
        &prepared_runtime,
        PreparedGenerationAdoption{
            .live = lite_backend,
            .prepared = &prepared_backend,
            .workspace = &workspace,
            .target_path = target_path,
            .profile = &profile,
        },
        PreparedGenerationAdoption.adopt,
    );
    if (profile.adoption) |event| {
        std.debug.print("antfly_lite_restore phase=adopt_file ns={d} rss_bytes={d} peak_rss_bytes={d} file_bytes=null\n", .{ event.ns, event.rss, event.peak });
    }
    profile.markTime("publish_generation");
}

/// Activate an exclusive generation. Success transfers the backend to
/// the returned owner. On failure the caller still owns the backend.
/// Only a fully staged image can replay activation after a page overflow.
pub fn activateUnpublishedLite(
    allocator: Allocator,
    backend: *@import("backend.zig").Handle,
    tmp_path: []const u8,
    options: db_mod.OpenOptions,
    profile: *RestoreWorkProfile,
    context: anytype,
    comptime can_reactivate: bool,
    comptime populate: anytype,
) !LiteDb {
    var staged_opts = options;
    configureUnpublishedIndexes(&staged_opts, can_reactivate);
    const runtime_allocator = unpublishedRuntimeAllocator(allocator);
    return activated: while (true) {
        const store = backend.native_docstore.?;
        store.file.page_payload_overflow.store(false, .release);
        var candidate = LiteDb{
            .db = db_mod.DB.open(runtime_allocator, tmp_path, staged_opts) catch |err| {
                if (can_reactivate) {
                    if (try widenAfterActivationOverflow(store, err)) continue;
                }
                return err;
            },
            .backend = backend.*,
            .open_mode = .writer,
        };
        profile.markOpen(runtime_allocator);
        const failure: ?anyerror = if (populate(context, runtime_allocator, &candidate)) |_| null else |err| err;
        const overflow = store.file.page_payload_overflow.load(.acquire);
        if (failure != null or (can_reactivate and overflow)) {
            candidate.db.close();
            backend.* = candidate.backend;
            // The streaming stage authenticated the archive before opening
            // index runtimes. Activation can now retry from the stored image.
            if (can_reactivate) {
                if (try widenAfterActivationOverflow(store, failure)) continue;
            }
            return failure orelse error.PageTooLarge;
        }
        profile.markTime("populate_generation");
        break :activated candidate;
    };
}

fn widenAfterActivationOverflow(store: *@import("docstore.zig").Store, failure: ?anyerror) !bool {
    const page_error = if (failure) |err| err == error.PageTooLarge else false;
    if (!page_error and !store.file.page_payload_overflow.load(.acquire)) return false;
    const wider = @import("native.zig").nextPageSize(store.file.header.page_size) orelse return error.PageTooLarge;
    try store.widenPortableGeneration(wider);
    return true;
}

/// Copied verbatim from the now-deleted `writer_queue.zig`'s own
/// `queuePathAlloc`, kept only so `scavengePortableRestoreGenerations`
/// can still recognize and remove a pre-§8.7-migration ticket-queue
/// directory left behind by an abandoned generation. Never used to
/// create a queue directory -- nothing does anymore.
fn legacyWriterQueuePathAlloc(allocator: Allocator, sidecar_path: []const u8) ![]u8 {
    const max_name_len = 255;
    const base = std.fs.path.basename(sidecar_path);
    if (base.len + ".q".len <= max_name_len) return std.fmt.allocPrint(allocator, "{s}.q", .{sidecar_path});
    const dir_len = sidecar_path.len - base.len;
    const keep = max_name_len - "-".len - 16 - ".q".len;
    return std.fmt.allocPrint(allocator, "{s}{s}-{x:0>16}.q", .{ sidecar_path[0..dir_len], base[0..keep], std.hash.Wyhash.hash(0, base) });
}

pub fn deleteFileIfExists(io: std.Io, path: []const u8) !void {
    if (std.fs.path.isAbsolute(path)) {
        std.Io.Dir.deleteFileAbsolute(io, path) catch |err| switch (err) {
            error.FileNotFound => {},
            else => return err,
        };
    } else {
        std.Io.Dir.cwd().deleteFile(io, path) catch |err| switch (err) {
            error.FileNotFound => {},
            else => return err,
        };
    }
}

fn portableGenerationPrefix(allocator: Allocator, target_path: []const u8) ![]u8 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(std.fs.path.basename(target_path), &digest, .{});
    return std.fmt.allocPrint(allocator, ".lite-{x}.portable-restore-", .{digest[0..16]});
}

pub fn scavengePortableRestoreGenerations(
    allocator: Allocator,
    io: std.Io,
    target_path: []const u8,
) !void {
    const parent = std.fs.path.dirname(target_path) orelse ".";
    const target_name = std.fs.path.basename(target_path);
    const prefix = try portableGenerationPrefix(allocator, target_path);
    defer allocator.free(prefix);
    const legacy_prefix = try std.fmt.allocPrint(allocator, "{s}.portable-restore-", .{target_name});
    defer allocator.free(legacy_prefix);

    var dir = try std.Io.Dir.cwd().openDir(io, parent, .{ .iterate = true });
    defer dir.close(io);
    var iterator = dir.iterateAssumeFirstIteration();
    while (try iterator.next(io)) |entry| {
        // Scan leases rather than data files. The writer records the lease
        // marker before creating the native generation, so this also reaps a
        // process that died in that otherwise easy-to-miss interval.
        if (entry.kind != .file or
            (!std.mem.startsWith(u8, entry.name, prefix) and !std.mem.startsWith(u8, entry.name, legacy_prefix)) or
            !std.mem.endsWith(u8, entry.name, ".aflite.lock")) continue;

        const lease_path = try std.fmt.allocPrint(allocator, "{s}/{s}", .{ parent, entry.name });
        defer allocator.free(lease_path);
        const candidate_name = entry.name[0 .. entry.name.len - ".lock".len];
        const candidate = try std.fmt.allocPrint(allocator, "{s}/{s}", .{ parent, candidate_name });
        defer allocator.free(candidate);
        var lease = std.Io.Dir.cwd().openFile(io, lease_path, .{
            .mode = .read_write,
            .lock = .exclusive,
            .lock_nonblocking = true,
        }) catch |err| switch (err) {
            error.AccessDenied, error.FileBusy, error.WouldBlock, error.FileLocksUnsupported, error.FileNotFound => continue,
            else => return err,
        };
        var lease_open = true;
        defer if (lease_open) lease.close(io);

        const stat = lease.stat(io) catch continue;
        if (stat.size != portable_generation_lease_magic.len) continue;
        var magic: [portable_generation_lease_magic.len]u8 = undefined;
        _ = lease.readPositionalAll(io, &magic, 0) catch continue;
        if (!std.mem.eql(u8, &magic, portable_generation_lease_magic)) continue;

        try deleteFileIfExists(io, candidate);
        const resize_path = try @import("native.zig").portableResizePathAlloc(allocator, candidate);
        defer allocator.free(resize_path);
        deleteFileIfExists(io, resize_path) catch |err| switch (err) {
            error.NameTooLong => {},
            else => return err,
        };
        const region_path = try std.fmt.allocPrint(allocator, "{s}.aflite-lock", .{candidate});
        defer allocator.free(region_path);
        deleteFileIfExists(io, region_path) catch |err| switch (err) {
            error.NameTooLong => {},
            else => return err,
        };
        lease.close(io);
        lease_open = false;
        try deleteFileIfExists(io, lease_path);
        // The writer FIFO directory next to the sidecar, if one was made
        // by a pre-§8.7-migration build (the ticket queue this path
        // computes was deleted along with `writer_queue.zig` itself;
        // nothing creates one anymore, but an abandoned generation from
        // before that migration shipped may still have one to clean up).
        const queue_path = try legacyWriterQueuePathAlloc(allocator, lease_path);
        defer allocator.free(queue_path);
        std.Io.Dir.cwd().deleteTree(io, queue_path) catch {};
        std.log.info("removed abandoned Lite portable generation path={s}", .{candidate});
    }
}

pub const RestoreWorkProfile = struct {
    started: u64,
    phases: bool,
    adoption: ?struct { ns: u64, rss: u64, peak: u64 } = null,

    fn captureAdoption(self: *RestoreWorkProfile) void {
        const now = platform_time.monotonicNs();
        const memory = @import("antfly_platform").process_memory.pressureSnapshot();
        self.adoption = .{ .ns = now -| self.started, .rss = memory.resident_bytes, .peak = memory.peak_resident_bytes };
        self.started = platform_time.monotonicNs();
    }

    pub fn init() RestoreWorkProfile {
        const env = @import("antfly_platform").env;
        const phases = env.getenvBool("ANTFLY_LITE_RESTORE_PROFILE");
        const enabled = phases or (builtin.is_test and env.getenvBool("ANTFLY_TEST_WORK_PROFILE"));
        return .{ .started = if (enabled) platform_time.monotonicNs() else 0, .phases = phases };
    }

    // Emit only static labels and process counters. Generation phases include
    // nested index work. Peak RSS is cumulative for the entire process.
    fn sample(self: *RestoreWorkProfile, comptime label: []const u8, file_bytes: ?u64, extra: []const u8) void {
        const elapsed = platform_time.monotonicNs() -| self.started;
        const memory = @import("antfly_platform").process_memory.pressureSnapshot();
        std.debug.print("antfly_lite_restore phase={s} ns={d} rss_bytes={d} peak_rss_bytes={d} file_bytes={?d}{s}\n", .{
            label, elapsed, memory.resident_bytes, memory.peak_resident_bytes, file_bytes, extra,
        });
        self.started = platform_time.monotonicNs();
    }

    fn markFile(self: *RestoreWorkProfile, comptime label: []const u8, backend: *@import("backend.zig").Handle) void {
        if (!self.phases) return;
        // Sample only the exclusive staged file, before its descriptor moves.
        const file = &backend.native_docstore.?.file;
        const io = file.runtime();
        const old = io.swapCancelProtection(.blocked);
        defer _ = io.swapCancelProtection(old);
        const size = if (file.file.stat(io)) |stat| stat.size else |_| null;
        self.sample(label, size, "");
    }

    fn markOpen(self: *RestoreWorkProfile, runtime_allocator: Allocator) void {
        if (!self.phases) return self.markTime("open_generation");
        const low_memory = if (comptime builtin.link_libc and !builtin.single_threaded and builtin.os.tag != .freestanding)
            runtime_allocator.vtable == @import("restore_allocator.zig").allocator.vtable
        else
            false;
        self.sample("open_generation", null, if (low_memory) " low_memory=1" else " low_memory=0");
    }

    pub fn markTime(self: *RestoreWorkProfile, comptime label: []const u8) void {
        if (self.started == 0) return;
        if (self.phases) return self.sample(label, null, "");
        const now = platform_time.monotonicNs();
        std.debug.print("\nWORK restore {s} ns={d}\n", .{ label, now - self.started });
        self.started = now;
    }

    // One manager snapshot per phase. These are shared reservation counters,
    // not allocations attributable only to the restore or additions to RSS.
    fn reservations(db: *db_mod.DB, buffer: []u8) []const u8 {
        const manager = db.core.index_manager.resource_manager orelse return "";
        const stats = manager.snapshot();
        var out = std.Io.Writer.fixed(buffer);
        out.print(" reserved={d} reserved_peak={d}", .{ stats.memory.used_bytes, stats.memory.peak_bytes }) catch unreachable;
        const Slice = @import("../resource_manager.zig").Slice;
        inline for ([_]Slice{
            .lite_native_page_cache,     .lite_native_link_cache,               .lite_docstore_snapshot_cache,
            .hbc_node_metadata_cache,    .dense_apply_working_set,              .dense_repair_working_set,
            .dense_source_payload_state, .dense_vector_block_build_working_set, .sparse_apply_working_set,
            .full_text_pending_segments, .full_text_build_working_set,          .text_merge_buffers,
        }) |slice| {
            const slice_stats = stats.slices[@backingInt(slice)];
            out.print(" {s}={d} {s}_peak={d}", .{ @tagName(slice), slice_stats.used_bytes, @tagName(slice), slice_stats.peak_bytes }) catch unreachable;
        }
        return out.buffered();
    }

    pub fn mark(self: *RestoreWorkProfile, db: *db_mod.DB, comptime label: []const u8) void {
        if (self.started == 0) return;
        if (self.phases) {
            const elapsed = platform_time.monotonicNs() -| self.started;
            const memory = @import("antfly_platform").process_memory.pressureSnapshot();
            var buffer: [2048]u8 = undefined;
            const counters = reservations(db, &buffer);
            const prefix = "antfly_lite_restore phase={s} ns={d} rss_bytes={d} peak_rss_bytes={d} file_bytes=null{s}";
            const args = .{ label, elapsed, memory.resident_bytes, memory.peak_resident_bytes, counters };
            if (comptime std.mem.eql(u8, label, "runUntilIdle")) {
                const merges = db.snapshotTextMergeStats();
                std.debug.print(prefix ++ " completed_merges={d} failed_merges={d} skipped_stale_merges={d} deferred_for_pressure={d} pending_segments={d} merge_input_bytes={d} merge_output_bytes={d} merge_peak_task_alloc_bytes={d}\n", args ++ .{
                    merges.completed_merges, merges.failed_merges,           merges.skipped_stale_merges,     merges.deferred_for_pressure,
                    merges.pending_segments, merges.merge_input_bytes_total, merges.merge_output_bytes_total, merges.merge_peak_task_alloc_bytes,
                });
            } else {
                std.debug.print(prefix ++ "\n", args);
            }
            self.started = platform_time.monotonicNs();
            return;
        }
        const now = platform_time.monotonicNs();
        const stats = db.core.index_manager.snapshotLsmWriteStats();
        std.debug.print("\nWORK restore {s} ns={d} manifest_writes={d} manifest_bytes={d} wal_resets={d}\n", .{ label, now - self.started, stats.manifest_writes, stats.manifest_bytes, stats.wal_resets });
        self.started = now;
    }
};

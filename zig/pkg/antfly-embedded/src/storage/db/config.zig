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
const mem_backend_mod = @import("../mem_backend.zig");
const persistent_mod = @import("../persistent.zig");
const hbc_mod = @import("../hbc_adapter.zig");
const sparse_mod = if (builtin.os.tag == .freestanding)
    @import("sparse_stub.zig")
else
    @import("../../sparse/sparse.zig");
const graph_mod = @import("../../graph/graph.zig");
const lsm_backend_mod = @import("../lsm_backend/mod.zig");
const resource_manager_mod = @import("../resource_manager.zig");
const backend_erased_mod = @import("../backend_erased.zig");

const mib: u64 = 1024 * 1024;
const gib: u64 = 1024 * mib;

const doc_lsm_level_target_bytes_base: usize = 128 * 1024 * 1024;
const dense_lsm_level_target_bytes_base: usize = 256 * 1024 * 1024;
const doc_lsm_level_target_bytes_multiplier: usize = 10;

const primary_wal_soft_limit_segments: u64 = 8;
const primary_wal_hard_limit_segments: u64 = 32;
const primary_wal_soft_limit_bytes: u64 = 512 * mib;
const primary_wal_hard_limit_bytes: u64 = 2 * gib;
// The mutable generation is bounded independently below. This configured
// checkpoint floor is normalized by the LSM to cover a segment-straddling WAL
// tail whenever windowed publication is enabled, while remaining explicit for
// profiles that do not use an immutable merge window.
const primary_wal_checkpoint_dirty_bytes_floor: u64 = 32 * mib;
const index_wal_soft_limit_segments: u64 = 4;
const index_wal_hard_limit_segments: u64 = 16;
const index_wal_soft_limit_bytes: u64 = 256 * mib;
const index_wal_hard_limit_bytes: u64 = gib;
const index_idle_flush_after_ns: u64 = 5 * std.time.ns_per_s;
const index_idle_flush_min_bytes: u64 = mib;
const dense_idle_flush_after_ns: u64 = 30 * std.time.ns_per_s;
const primary_idle_flush_after_ns: u64 = 30 * std.time.ns_per_s;
const dense_idle_flush_min_bytes: u64 = 8 * mib;
const durable_lsm_idle_flush_max_age_ns: u64 = 5 * 60 * std.time.ns_per_s;

pub const PrimaryBackendKind = enum {
    mem,
    lsm_memory,
    lsm,
};

pub const PrimaryBackend = union(enum) {
    mem: mem_backend_mod.Options,
    lsm_memory: lsm_backend_mod.Options,
    lsm: lsm_backend_mod.Options,
};

/// Compaction domains must be contiguous key ranges, even in a metadata-only
/// flush: no domain may jump across an absent payload family.
pub fn primaryRunPartition(key: []const u8) []const u8 {
    const columns = "\x00\x00__columnar__:blocks:";
    const family = columns.len + 16;
    if (std.mem.startsWith(u8, key, columns)) {
        if (key.len < family + 3) return key;
        // All generation-local metadata precedes :v:. Keep counts, block
        // descriptors, directories and cleanup intents together: splitting
        // each metadata kind would create needless tiny SSTs on every flush.
        const tag = key[family + 1];
        const suffix: usize = if (tag < 'v') 1 else if (tag == 'v') 3 else 2;
        return key[0 .. family + suffix];
    }
    if (key.len != 0 and key[0] == 0) return if (std.mem.order(u8, key, columns) == .lt) "\x00before-columns" else "\x00after-columns";
    return key[0..@min(key.len, 1)];
}

test "primary LSM isolates relational payload generations from metadata" {
    const payload = "\x00\x00__columnar__:blocks:0000000000000001:v:digest";
    const count = "\x00\x00__columnar__:blocks:0000000000000001:q:digest";
    try std.testing.expectEqualStrings("\x00\x00__columnar__:blocks:0000000000000001:", primaryRunPartition(count));
    try std.testing.expectEqualStrings("\x00\x00__columnar__:blocks:0000000000000001:v:", primaryRunPartition(payload));
    try std.testing.expect(!std.mem.eql(u8, primaryRunPartition(payload), primaryRunPartition("\x00\x00__columnar__:blocks:0000000000000002:v:digest")));
    try std.testing.expectEqualStrings("\x01", primaryRunPartition("\x01row"));
    try std.testing.expectEqualStrings("", primaryRunPartition(""));
    for (0..payload.len) |len| _ = primaryRunPartition(payload[0..len]);
    try std.testing.expect(!std.mem.eql(u8, primaryRunPartition(count), primaryRunPartition("\x00\x00__columnar__:manifest")));
    try std.testing.expect(!std.mem.eql(u8, primaryRunPartition("\x00\x00__catalog__:count"), primaryRunPartition("\x00\x00__metadata__:schema")));
}

pub const primary_lsm_options_default = lsm_backend_mod.Options{
    .flush_threshold_bytes = 32 * 1024 * 1024,
    // Immutable ordered roots make snapshot setup independent of table size.
    .read_snapshot_rotate_mutable_bytes = 0,
    // Public bulk transactions are already coalesced and sorted. Publish them
    // directly at an eighth of the ordinary mutable flush size so concurrent
    // status/catch-up scans do not rotate normal replay windows into thousands
    // of split immutable runs. Four MiB remains a meaningful publication unit
    // for general bulk loads while fitting below the adaptive replay window.
    .direct_bulk_ingest_min_bytes = 4 * 1024 * 1024,
    // Four-way size-tiered merging turns sorted publication windows into an
    // external merge tree. This bounds L0 read amplification during sustained
    // imports without repeatedly merging each window through the full base.
    .bulk_ingest_tiered_l0_fan_in = 4,
    // Once fragmented L0 is at least half of all lower-level data, seal its
    // newer delta above the largest anchor. The seal must also grow by at
    // least 2x, bounding rewrite amplification while leaving the base intact.
    .bulk_ingest_l0_delta_seal_ratio_denominator = 2,
    // Preserve throughput batching while bounding retained WAL for every
    // workload shape. Meaningful bursts checkpoint promptly; low-rate tables
    // accumulate instead of producing one run per write and checkpoint at the
    // maximum dirty age if they remain small.
    // Short producer pauses are not a storage-generation boundary. A quiet
    // table remains WAL durable and query-visible; publish its partial window
    // after a sustained pause, with the maximum-age and resource limits below
    // retaining their existing safety bounds.
    .mutable_idle_flush_after_ns = primary_idle_flush_after_ns,
    .mutable_idle_flush_min_bytes = 1024 * 1024,
    .mutable_idle_flush_max_age_ns = durable_lsm_idle_flush_max_age_ns,
    .bulk_ingest_flush_threshold_bytes_multiplier = 2,
    // A bulk current scan transfers the mutable epoch into the immutable set
    // instead of cloning it. The pinned epoch remains query-stable while the
    // existing background flusher publishes it, so foreground writes retain
    // the normal 32 MiB direct-ingest amortization.
    .bulk_ingest_current_scan_clone_max_bytes = 0,
    .local_block_cache_enabled = false,
    .l0_soft_limit_runs = 32,
    .l0_hard_limit_runs = 128,
    .l0_soft_limit_bytes = 512 * 1024 * 1024,
    .l0_hard_limit_bytes = 2 * 1024 * 1024 * 1024,
    // Public bulk windows can remain continuously active under concurrent
    // upload. Preserve their batching, but do not let that implementation
    // detail suspend the primary store's hard L0 safety bound indefinitely.
    .write_pressure_during_bulk_ingest = true,
    .level_target_bytes_base = doc_lsm_level_target_bytes_base,
    .level_target_bytes_multiplier = doc_lsm_level_target_bytes_multiplier,
    .max_compaction_input_bytes = 2 * gib,
    .run_partition_prefix_bytes = 1,
    .run_partition_key = primaryRunPartition,
    .wal_soft_limit_segments = primary_wal_soft_limit_segments,
    .wal_hard_limit_segments = primary_wal_hard_limit_segments,
    .wal_soft_limit_bytes = primary_wal_soft_limit_bytes,
    .wal_hard_limit_bytes = primary_wal_hard_limit_bytes,
    .wal_checkpoint_dirty_bytes_multiplier = 2,
    // The LSM raises this to two physical WAL segments for the windowed profile
    // below. Mutable/snapshot memory remains bounded by the independent 32 MiB
    // thresholds above.
    .wal_checkpoint_dirty_bytes_floor = primary_wal_checkpoint_dirty_bytes_floor,
    .foreground_soft_wal_checkpoint = true,
    .max_deferred_immutable_memtables = 64,
    // Resident memory is the safety invariant. Shared process governance may
    // publish a partial logical window when this cap is reached; keeping the
    // cap at the process-friendly bound is preferable to retaining enough
    // allocator state to force a nominal 256 MiB publication.
    .max_deferred_immutable_bytes = 256 * mib,
    // WAL-backed direct batches and scan-rotated tails remain individually
    // query-visible, but publish through one bounded external-merge window.
    // This matches the public API's 25K-operation bulk window without tying
    // file/manifest cadence to its concurrent request boundaries.
    .immutable_flush_window_bytes = 256 * mib,
    .immutable_flush_window_max_memtables = 64,
    .table_prefix_extractor = .first_separator,
};

pub const text_main_lsm_options_default = lsm_backend_mod.Options{
    .flush_threshold_bytes = 16 * 1024 * 1024,
    .read_snapshot_rotate_mutable_bytes = 16 * 1024 * 1024,
    .mutable_idle_flush_after_ns = index_idle_flush_after_ns,
    .mutable_idle_flush_min_bytes = index_idle_flush_min_bytes,
    .mutable_idle_flush_max_age_ns = durable_lsm_idle_flush_max_age_ns,
    .bulk_ingest_flush_threshold_bytes_multiplier = 4,
    .local_block_cache_enabled = false,
    .l0_soft_limit_runs = 32,
    .l0_hard_limit_runs = 128,
    .l0_soft_limit_bytes = 256 * 1024 * 1024,
    .l0_hard_limit_bytes = 1024 * 1024 * 1024,
    .level_target_bytes_base = doc_lsm_level_target_bytes_base,
    .level_target_bytes_multiplier = doc_lsm_level_target_bytes_multiplier,
    .wal_soft_limit_segments = index_wal_soft_limit_segments,
    .wal_hard_limit_segments = index_wal_hard_limit_segments,
    .wal_soft_limit_bytes = index_wal_soft_limit_bytes,
    .wal_hard_limit_bytes = index_wal_hard_limit_bytes,
    .wal_checkpoint_dirty_bytes_multiplier = 4,
    .wal_checkpoint_dirty_bytes_floor = 4 * mib,
    .foreground_soft_wal_checkpoint = true,
    .max_deferred_immutable_bytes = 128 * mib,
    .table_prefix_extractor = .first_separator,
};

pub const text_wal_lsm_options_default = lsm_backend_mod.Options{
    .flush_threshold_bytes = 16 * 1024 * 1024,
    .read_snapshot_rotate_mutable_bytes = 16 * 1024 * 1024,
    .mutable_idle_flush_after_ns = index_idle_flush_after_ns,
    .mutable_idle_flush_min_bytes = index_idle_flush_min_bytes,
    .mutable_idle_flush_max_age_ns = durable_lsm_idle_flush_max_age_ns,
    .bulk_ingest_flush_threshold_bytes_multiplier = 4,
    .local_block_cache_enabled = false,
    .l0_soft_limit_runs = 32,
    .l0_hard_limit_runs = 128,
    .l0_soft_limit_bytes = 256 * 1024 * 1024,
    .l0_hard_limit_bytes = 1024 * 1024 * 1024,
    .level_target_bytes_base = doc_lsm_level_target_bytes_base,
    .level_target_bytes_multiplier = doc_lsm_level_target_bytes_multiplier,
    .wal_soft_limit_segments = index_wal_soft_limit_segments,
    .wal_hard_limit_segments = index_wal_hard_limit_segments,
    .wal_soft_limit_bytes = index_wal_soft_limit_bytes,
    .wal_hard_limit_bytes = index_wal_hard_limit_bytes,
    .wal_checkpoint_dirty_bytes_multiplier = 4,
    .wal_checkpoint_dirty_bytes_floor = 4 * mib,
    .foreground_soft_wal_checkpoint = true,
    .max_deferred_immutable_bytes = 128 * mib,
    .table_prefix_extractor = .first_separator,
};

pub const dense_hbc_lsm_options_default = lsm_backend_mod.Options{
    .flush_threshold_bytes = 128 * 1024 * 1024,
    .read_snapshot_rotate_mutable_bytes = 128 * 1024 * 1024,
    // HBC replay repeatedly scans its structural namespaces while bulk writes
    // are active. Transfer those mutable epochs into the pinned immutable set
    // instead of cloning large node/value maps for every scan; the normal
    // background flush path preserves ordering and bounded memory.
    .bulk_ingest_current_scan_clone_max_bytes = 0,
    // HBC updates are substantially larger and burstier than document/index
    // metadata. Retain useful batching without allowing a quiet index to pin
    // its WAL indefinitely.
    .mutable_idle_flush_after_ns = dense_idle_flush_after_ns,
    .mutable_idle_flush_min_bytes = dense_idle_flush_min_bytes,
    .mutable_idle_flush_max_age_ns = durable_lsm_idle_flush_max_age_ns,
    .bulk_ingest_flush_threshold_bytes_multiplier = 4,
    .local_block_cache_enabled = false,
    .compact_threshold_runs = 8,
    .l0_overlap_compact_threshold_runs = 2,
    .l0_soft_limit_runs = 32,
    .l0_hard_limit_runs = 128,
    .l0_soft_limit_bytes = 1024 * 1024 * 1024,
    .l0_hard_limit_bytes = 4 * 1024 * 1024 * 1024,
    // Live dense replay deliberately uses bulk transaction mode for node and
    // posting coalescing. Unlike a finite offline builder, that stream may be
    // continuously replenished, so bulk mode must not suspend the hard L0
    // bounds for the lifetime of the upload.
    .write_pressure_during_bulk_ingest = true,
    .level_target_bytes_base = dense_lsm_level_target_bytes_base,
    .level_target_bytes_multiplier = doc_lsm_level_target_bytes_multiplier,
    .wal_soft_limit_segments = index_wal_soft_limit_segments,
    .wal_hard_limit_segments = index_wal_hard_limit_segments,
    .wal_soft_limit_bytes = index_wal_soft_limit_bytes,
    .wal_hard_limit_bytes = index_wal_hard_limit_bytes,
    .wal_checkpoint_dirty_bytes_multiplier = 4,
    .wal_checkpoint_dirty_bytes_floor = 16 * mib,
    .foreground_soft_wal_checkpoint = true,
    .max_deferred_immutable_bytes = 512 * mib,
    .table_prefix_extractor = .none,
    // HBC mutation streams rewrite nodes/ranges/quantized payloads. Direct
    // sorted ingest is reserved for a true final-unique bulk builder.
    .direct_bulk_ingest = false,
    // Open DB handles pin manifest run files through LSM version refs; obsolete
    // files are eligible as soon as those refs and active readers drain.
    .obsolete_retention_ns = 250 * std.time.ns_per_ms,
};

/// Resumable, private portable decoders retain WAL recovery but acknowledge
/// progress only after the importer synchronizes rows and their checkpoint.
/// Use the production primary-store pressure policy, not the low-level LSM's
/// eight-entry default (which would produce tiny runs on every row page).
pub const portable_decoder_lsm_options_default: lsm_backend_mod.Options = blk: {
    var options = primary_lsm_options_default;
    options.backend.durability = .none;
    options.flush_threshold_bytes = 16 * mib;
    break :blk options;
};

pub const graph_reverse_lsm_options_default = lsm_backend_mod.Options{
    .flush_threshold_bytes = 16 * 1024 * 1024,
    .read_snapshot_rotate_mutable_bytes = 16 * 1024 * 1024,
    .mutable_idle_flush_after_ns = index_idle_flush_after_ns,
    .mutable_idle_flush_min_bytes = index_idle_flush_min_bytes,
    .mutable_idle_flush_max_age_ns = durable_lsm_idle_flush_max_age_ns,
    .bulk_ingest_flush_threshold_bytes_multiplier = 4,
    .local_block_cache_enabled = false,
    .l0_soft_limit_runs = 32,
    .l0_hard_limit_runs = 128,
    .l0_soft_limit_bytes = 256 * 1024 * 1024,
    .l0_hard_limit_bytes = 1024 * 1024 * 1024,
    .level_target_bytes_base = doc_lsm_level_target_bytes_base,
    .level_target_bytes_multiplier = doc_lsm_level_target_bytes_multiplier,
    .wal_soft_limit_segments = index_wal_soft_limit_segments,
    .wal_hard_limit_segments = index_wal_hard_limit_segments,
    .wal_soft_limit_bytes = index_wal_soft_limit_bytes,
    .wal_hard_limit_bytes = index_wal_hard_limit_bytes,
    .wal_checkpoint_dirty_bytes_multiplier = 4,
    .wal_checkpoint_dirty_bytes_floor = 4 * mib,
    .foreground_soft_wal_checkpoint = true,
    .max_deferred_immutable_bytes = 128 * mib,
    .table_prefix_extractor = .first_separator,
};

pub const sparse_lsm_options_default = graph_reverse_lsm_options_default;

/// Catalog-owned rollout gate for the irreversible native HBC authority
/// transition. A missing source means the DB is a standalone owner and may
/// cut over locally; provisioned/distributed DBs always install a source that
/// remains closed until every possible shard owner advertises support.
pub const DenseNativeMigrationPolicySource = @import("runtime_callbacks.zig").DenseNativeMigrationPolicySource;

pub const IndexProtection = @import("protection.zig").IndexProtection;

pub const IndexBackendOptions = struct {
    /// Scratch can mix inputs across indexes. Resolve the strongest
    /// requirement once, even if only one native sink is present.
    pub fn resolveProtection(self: *const IndexBackendOptions, mounted: IndexProtection) IndexProtection {
        if (mounted != .plaintext) return mounted;
        if (lsm_backend_mod.Options.childrenRequireProtectedScratch(self)) return .scratch_only;
        const Sink = persistent_mod.NativeCatalogSink;
        // New native catalog sinks participate automatically.
        inline for (@typeInfo(IndexBackendOptions).@"struct".field_names) |field| {
            if (@FieldType(IndexBackendOptions, field) == ?Sink and Sink.protectScratch(@field(self, field))) return .scratch_only;
        }
        return .plaintext;
    }

    protection: IndexProtection = .plaintext,
    text_main_backend: persistent_mod.MainBackend = .lsm,
    /// Required when `text_main_backend == .native_catalog` (Lite only). See
    /// `storage/native_catalog_backend.zig:Sink`.
    text_main_native_catalog_sink: ?persistent_mod.NativeCatalogSink = null,
    dense_storage_backend: hbc_mod.StorageBackend = .lsm,
    /// Required when `dense_storage_backend == .native_catalog` (Lite
    /// only). See `storage/native_catalog_backend.zig:Sink`.
    dense_main_native_catalog_sink: ?hbc_mod.NativeCatalogSink = null,
    sparse_backend: sparse_mod.SparseBackend = .lsm,
    /// Required when `sparse_backend == .native_catalog` (Lite only). See
    /// `storage/native_catalog_backend.zig:Sink`.
    sparse_main_native_catalog_sink: ?sparse_mod.NativeCatalogSink = null,
    /// A real host directory for bounded staging spill on indexes that have
    /// no file-backed `SegmentFileStore` -- always true for `.native_catalog`
    /// (Lite only), which publishes segments inline through the catalog sink
    /// rather than through file-backed artifacts. Lite's `Handle` sets this
    /// to the directory containing its own on-disk file. See
    /// `persistent.PersistentIndexOptions.scratch_dir`.
    native_catalog_scratch_dir: ?[]const u8 = null,
    graph_reverse_backend: graph_mod.ReverseBackend = .lsm,
    /// Required when `graph_reverse_backend == .native_catalog` (Lite only).
    /// See `graph/graph.zig:NativeCatalogSink` and `storage/
    /// native_catalog_backend.zig:Sink`.
    graph_native_catalog_sink: ?graph_mod.NativeCatalogSink = null,
    text_lsm_storage: ?lsm_backend_mod.Storage = null,
    dense_lsm_storage: ?lsm_backend_mod.Storage = null,
    /// Raw durable file service for table-level native vector generations.
    /// This is deliberately separate from dense_lsm_storage: native HBC may
    /// retire its compatibility LSM while vector blocks still need files.
    vector_block_storage: ?lsm_backend_mod.Storage = null,
    /// Durable generation manifests and active-root pointers for external roots.
    /// Null retains host filesystem metadata for ordinary directory-backed DBs.
    generation_storage: ?lsm_backend_mod.Storage = null,
    sparse_lsm_storage: ?lsm_backend_mod.Storage = null,
    graph_lsm_storage: ?lsm_backend_mod.Storage = null,
    lsm_cache: ?*lsm_backend_mod.Cache = null,
    hbc_cache: ?*hbc_mod.Cache = null,
    lsm_root_generation: u64 = 0,
    resource_manager: ?*resource_manager_mod.ResourceManager = null,
    /// null uses ResourceManager-derived capacity and dynamic admission;
    /// false is a hard operator opt-out and true permits governed retention.
    retained_vector_cache_enabled: ?bool = null,
    dense_native_migration_policy_source: ?DenseNativeMigrationPolicySource = null,
    /// Private capability delegated only to a shadow builder after its parent
    /// catalog has observed the migration floor. It may never be set on an
    /// ordinary active managed DB open.
    dense_native_candidate_build_authorized: bool = false,
    /// Raft data shards: LEANN graphs change only through leader-planned
    /// records committed to the log (see storage/leann_replicated.zig).
    /// Standalone and embedded DBs keep LEANN replica-local.
    leann_replication: bool = false,
    // Binding a caller-owned shared cache requires a manager whose lifetime
    // covers that cache. Per-DB fallback managers govern local work but must
    // not be installed into external caches.
    bind_cache_resource_manager: bool = true,
    text_main_lsm_options: lsm_backend_mod.Options = text_main_lsm_options_default,
    text_wal_lsm_options: lsm_backend_mod.Options = text_wal_lsm_options_default,
    dense_lsm_options: lsm_backend_mod.Options = dense_hbc_lsm_options_default,
    sparse_lsm_options: lsm_backend_mod.Options = sparse_lsm_options_default,
    graph_reverse_lsm_options: lsm_backend_mod.Options = graph_reverse_lsm_options_default,
};

/// Derive every native row/index backend from the catalog-owned lifetime.
/// This disables WAL records rather than fsync, and preserves durable run
/// publication so a successful clean shutdown can retain UNLOGGED contents.
pub fn applyRelationPersistence(primary: *PrimaryBackend, indexes: *IndexBackendOptions, descriptor: @import("../../common/relation_persistence.zig").Descriptor) !void {
    try descriptor.validate();
    switch (primary.*) {
        .mem, .lsm_memory => if (descriptor.kind == .unlogged) return error.InvalidSqlRelationPersistence,
        .lsm => |*options| {
            options.wal_enabled = false;
            options.sql_unlogged = true;
            options.backend.durability = .full;
        },
    }
    inline for (.{ "text_main_lsm_options", "text_wal_lsm_options", "dense_lsm_options", "sparse_lsm_options", "graph_reverse_lsm_options" }) |name| {
        const options = &@field(indexes, name);
        options.wal_enabled = false;
        options.sql_unlogged = true;
        options.backend.durability = .full;
    }
    indexes.leann_replication = false;
}

pub const CoreOpenOptions = struct {
    opening_indexes: bool = false,
    map_size: usize = 256 * 1024 * 1024,
    no_sync: bool = false,
    read_only: bool = false,
    primary_backend: PrimaryBackend = .{ .lsm = primary_lsm_options_default },
    primary_runtime_store: ?*backend_erased_mod.Store = null,
    storage: ?lsm_backend_mod.Storage = null,
    lsm_cache: ?*lsm_backend_mod.Cache = null,
    hbc_cache: ?*hbc_mod.Cache = null,
    lsm_root_generation: u64 = 0,
    resource_manager: ?*resource_manager_mod.ResourceManager = null,
    bind_cache_resource_manager: bool = true,
    index_backends: IndexBackendOptions = .{},
};

pub const ResolvedOpenConfig = struct {
    primary_backend_kind: PrimaryBackendKind,
    primary_lsm_storage: ?lsm_backend_mod.Storage,
    index_backends: IndexBackendOptions,

    pub fn init(
        primary_backend: PrimaryBackend,
        storage_override: ?lsm_backend_mod.Storage,
        lsm_cache: ?*lsm_backend_mod.Cache,
        hbc_cache: ?*hbc_mod.Cache,
        lsm_root_generation: u64,
        resource_manager: ?*resource_manager_mod.ResourceManager,
        bind_cache_resource_manager: bool,
        overrides: IndexBackendOptions,
    ) ResolvedOpenConfig {
        const primary_backend_kind = primaryBackendKind(primary_backend);
        const primary_lsm_storage = resolvedPrimaryLsmStorage(primary_backend, storage_override);
        return .{
            .primary_backend_kind = primary_backend_kind,
            .primary_lsm_storage = primary_lsm_storage,
            .index_backends = indexBackendOptionsForPrimary(primary_backend_kind, primary_lsm_storage, lsm_cache, hbc_cache, lsm_root_generation, resource_manager, bind_cache_resource_manager, overrides),
        };
    }
};

pub fn primaryBackendKind(primary_backend: PrimaryBackend) PrimaryBackendKind {
    return switch (primary_backend) {
        .mem => .mem,
        .lsm_memory => .lsm_memory,
        .lsm => .lsm,
    };
}

pub fn primaryBackendLsmStorage(primary_backend: PrimaryBackend) ?lsm_backend_mod.Storage {
    return switch (primary_backend) {
        .lsm => |opts| opts.storage,
        .mem, .lsm_memory => null,
    };
}

pub fn resolvedPrimaryLsmStorage(
    primary_backend: PrimaryBackend,
    storage_override: ?lsm_backend_mod.Storage,
) ?lsm_backend_mod.Storage {
    return storage_override orelse primaryBackendLsmStorage(primary_backend);
}

pub fn mergedLsmOptions(
    storage_override: ?lsm_backend_mod.Storage,
    cache_override: ?*lsm_backend_mod.Cache,
    resource_manager: ?*resource_manager_mod.ResourceManager,
    bind_cache_resource_manager: bool,
    no_sync: bool,
    backend_opts: lsm_backend_mod.Options,
) lsm_backend_mod.Options {
    var merged = backend_opts;
    merged.backend.read_only = backend_opts.backend.read_only;
    merged.backend.create_if_missing = backend_opts.backend.create_if_missing;
    merged.storage = storage_override orelse backend_opts.storage;
    merged.cache = cache_override orelse backend_opts.cache;
    if (resource_manager) |manager| {
        merged.resource_manager = manager;
        if (bind_cache_resource_manager) {
            if (merged.cache) |cache| cache.attachResourceManager(manager);
        }
    }
    if (backend_opts.backend.durability == .full and no_sync) {
        merged.backend.durability = .none;
    }
    return merged;
}

pub fn mergedIndexLsmOptions(
    storage_override: ?lsm_backend_mod.Storage,
    cache_override: ?*lsm_backend_mod.Cache,
    root_generation_override: u64,
    resource_manager: ?*resource_manager_mod.ResourceManager,
    bind_cache_resource_manager: bool,
    store_opts: lsm_backend_mod.Options,
) lsm_backend_mod.Options {
    var merged = store_opts;
    merged.storage = storage_override orelse store_opts.storage;
    merged.cache = cache_override orelse store_opts.cache;
    if (root_generation_override != 0 and merged.root_generation == 0) {
        merged.root_generation = root_generation_override;
    }
    if (resource_manager) |manager| {
        merged.resource_manager = manager;
        if (bind_cache_resource_manager) {
            if (merged.cache) |cache| cache.attachResourceManager(manager);
        }
    }
    return merged;
}

pub fn splitLsmOptions(
    primary_backend: PrimaryBackend,
    storage_override: ?lsm_backend_mod.Storage,
    cache_override: ?*lsm_backend_mod.Cache,
) ?lsm_backend_mod.Options {
    return switch (primary_backend) {
        .lsm => |opts| blk: {
            var split_opts = mergedLsmOptions(storage_override, cache_override, null, false, true, opts);
            split_opts.backend.durability = .none;
            split_opts.background_executor = null;
            break :blk split_opts;
        },
        .mem, .lsm_memory => null,
    };
}

pub fn textMainBackendForPrimary(kind: PrimaryBackendKind) persistent_mod.MainBackend {
    return switch (kind) {
        .mem => .lsm_memory,
        .lsm_memory => .lsm_memory,
        .lsm => .lsm,
    };
}

pub fn denseStorageBackendForPrimary(kind: PrimaryBackendKind) hbc_mod.StorageBackend {
    return switch (kind) {
        .mem, .lsm_memory, .lsm => .lsm,
    };
}

pub fn graphReverseBackendForPrimary(kind: PrimaryBackendKind) graph_mod.ReverseBackend {
    return switch (kind) {
        .mem => .lsm_memory,
        .lsm_memory => .lsm_memory,
        .lsm => .lsm,
    };
}

pub fn sparseBackendForPrimary(kind: PrimaryBackendKind) sparse_mod.SparseBackend {
    return switch (kind) {
        .mem => .lsm_memory,
        .lsm_memory => .lsm_memory,
        .lsm => .lsm,
    };
}

pub fn indexBackendOptionsForPrimary(
    kind: PrimaryBackendKind,
    primary_lsm_storage: ?lsm_backend_mod.Storage,
    lsm_cache: ?*lsm_backend_mod.Cache,
    hbc_cache: ?*hbc_mod.Cache,
    lsm_root_generation: u64,
    resource_manager: ?*resource_manager_mod.ResourceManager,
    bind_cache_resource_manager: bool,
    overrides: IndexBackendOptions,
) IndexBackendOptions {
    const text_storage_override = overrides.text_lsm_storage != null;
    const dense_storage_override = overrides.dense_lsm_storage != null;
    const sparse_storage_override = overrides.sparse_lsm_storage != null;
    const graph_storage_override = overrides.graph_lsm_storage != null;
    return .{
        .text_main_backend = if (text_storage_override) overrides.text_main_backend else textMainBackendForPrimary(kind),
        .text_main_native_catalog_sink = overrides.text_main_native_catalog_sink,
        .dense_storage_backend = if (dense_storage_override) overrides.dense_storage_backend else denseStorageBackendForPrimary(kind),
        .dense_main_native_catalog_sink = overrides.dense_main_native_catalog_sink,
        .sparse_backend = if (sparse_storage_override) overrides.sparse_backend else sparseBackendForPrimary(kind),
        .sparse_main_native_catalog_sink = overrides.sparse_main_native_catalog_sink,
        .graph_reverse_backend = if (graph_storage_override) overrides.graph_reverse_backend else graphReverseBackendForPrimary(kind),
        .graph_native_catalog_sink = overrides.graph_native_catalog_sink,
        .native_catalog_scratch_dir = overrides.native_catalog_scratch_dir,
        .text_lsm_storage = overrides.text_lsm_storage orelse if (kind == .lsm) primary_lsm_storage else null,
        .dense_lsm_storage = overrides.dense_lsm_storage orelse if (kind == .lsm) primary_lsm_storage else null,
        .vector_block_storage = overrides.vector_block_storage orelse if (kind == .lsm) primary_lsm_storage else null,
        .generation_storage = overrides.generation_storage,
        .sparse_lsm_storage = overrides.sparse_lsm_storage orelse if (kind == .lsm) primary_lsm_storage else null,
        .graph_lsm_storage = overrides.graph_lsm_storage orelse if (kind == .lsm) primary_lsm_storage else null,
        .lsm_cache = overrides.lsm_cache orelse lsm_cache,
        .hbc_cache = overrides.hbc_cache orelse hbc_cache,
        .lsm_root_generation = if (overrides.lsm_root_generation != 0) overrides.lsm_root_generation else lsm_root_generation,
        .resource_manager = overrides.resource_manager orelse resource_manager,
        .retained_vector_cache_enabled = overrides.retained_vector_cache_enabled,
        .dense_native_migration_policy_source = overrides.dense_native_migration_policy_source,
        .dense_native_candidate_build_authorized = overrides.dense_native_candidate_build_authorized,
        .leann_replication = overrides.leann_replication,
        .bind_cache_resource_manager = overrides.bind_cache_resource_manager and bind_cache_resource_manager,
        .text_main_lsm_options = mergedIndexLsmOptions(
            overrides.text_lsm_storage orelse if (kind == .lsm) primary_lsm_storage else null,
            overrides.lsm_cache orelse lsm_cache,
            if (overrides.lsm_root_generation != 0) overrides.lsm_root_generation else lsm_root_generation,
            overrides.resource_manager orelse resource_manager,
            overrides.bind_cache_resource_manager and bind_cache_resource_manager,
            overrides.text_main_lsm_options,
        ),
        .text_wal_lsm_options = mergedIndexLsmOptions(
            overrides.text_lsm_storage orelse if (kind == .lsm) primary_lsm_storage else null,
            overrides.lsm_cache orelse lsm_cache,
            if (overrides.lsm_root_generation != 0) overrides.lsm_root_generation else lsm_root_generation,
            overrides.resource_manager orelse resource_manager,
            overrides.bind_cache_resource_manager and bind_cache_resource_manager,
            overrides.text_wal_lsm_options,
        ),
        .dense_lsm_options = mergedIndexLsmOptions(
            overrides.dense_lsm_storage orelse if (kind == .lsm) primary_lsm_storage else null,
            overrides.lsm_cache orelse lsm_cache,
            if (overrides.lsm_root_generation != 0) overrides.lsm_root_generation else lsm_root_generation,
            overrides.resource_manager orelse resource_manager,
            overrides.bind_cache_resource_manager and bind_cache_resource_manager,
            overrides.dense_lsm_options,
        ),
        .sparse_lsm_options = mergedIndexLsmOptions(
            overrides.sparse_lsm_storage orelse if (kind == .lsm) primary_lsm_storage else null,
            overrides.lsm_cache orelse lsm_cache,
            if (overrides.lsm_root_generation != 0) overrides.lsm_root_generation else lsm_root_generation,
            overrides.resource_manager orelse resource_manager,
            overrides.bind_cache_resource_manager and bind_cache_resource_manager,
            overrides.sparse_lsm_options,
        ),
        .graph_reverse_lsm_options = mergedIndexLsmOptions(
            overrides.graph_lsm_storage orelse if (kind == .lsm) primary_lsm_storage else null,
            overrides.lsm_cache orelse lsm_cache,
            if (overrides.lsm_root_generation != 0) overrides.lsm_root_generation else lsm_root_generation,
            overrides.resource_manager orelse resource_manager,
            overrides.bind_cache_resource_manager and bind_cache_resource_manager,
            overrides.graph_reverse_lsm_options,
        ),
    };
}

test "index lsm profiles preserve current flush profiles" {
    const opts = IndexBackendOptions{};
    try std.testing.expectEqual(@as(u64, 16 * 1024 * 1024), opts.text_main_lsm_options.flush_threshold_bytes);
    try std.testing.expectEqual(@as(u64, 16 * 1024 * 1024), opts.text_wal_lsm_options.flush_threshold_bytes);
    try std.testing.expectEqual(opts.text_main_lsm_options.flush_threshold_bytes, opts.text_main_lsm_options.read_snapshot_rotate_mutable_bytes);
    try std.testing.expectEqual(opts.text_wal_lsm_options.flush_threshold_bytes, opts.text_wal_lsm_options.read_snapshot_rotate_mutable_bytes);
    try std.testing.expectEqual(index_idle_flush_after_ns, opts.text_main_lsm_options.mutable_idle_flush_after_ns);
    try std.testing.expectEqual(index_idle_flush_min_bytes, opts.text_main_lsm_options.mutable_idle_flush_min_bytes);
    try std.testing.expectEqual(durable_lsm_idle_flush_max_age_ns, opts.text_main_lsm_options.mutable_idle_flush_max_age_ns);
    try std.testing.expectEqual(index_idle_flush_after_ns, opts.text_wal_lsm_options.mutable_idle_flush_after_ns);
    try std.testing.expectEqual(index_idle_flush_min_bytes, opts.text_wal_lsm_options.mutable_idle_flush_min_bytes);
    try std.testing.expectEqual(durable_lsm_idle_flush_max_age_ns, opts.text_wal_lsm_options.mutable_idle_flush_max_age_ns);
    try std.testing.expectEqual(@as(usize, 128 * 1024 * 1024), opts.text_main_lsm_options.level_target_bytes_base);
    try std.testing.expectEqual(@as(usize, 10), opts.text_main_lsm_options.level_target_bytes_multiplier);
    try std.testing.expectEqual(@as(usize, 128 * 1024 * 1024), opts.text_wal_lsm_options.level_target_bytes_base);
    try std.testing.expectEqual(@as(usize, 10), opts.text_wal_lsm_options.level_target_bytes_multiplier);
    try std.testing.expectEqual(index_wal_soft_limit_segments, opts.text_main_lsm_options.wal_soft_limit_segments);
    try std.testing.expectEqual(index_wal_hard_limit_segments, opts.text_main_lsm_options.wal_hard_limit_segments);
    try std.testing.expectEqual(index_wal_soft_limit_bytes, opts.text_main_lsm_options.wal_soft_limit_bytes);
    try std.testing.expectEqual(index_wal_hard_limit_bytes, opts.text_main_lsm_options.wal_hard_limit_bytes);
    try std.testing.expectEqual(@as(u32, 4), opts.text_main_lsm_options.wal_checkpoint_dirty_bytes_multiplier);
    try std.testing.expectEqual(@as(u64, 4 * mib), opts.text_main_lsm_options.wal_checkpoint_dirty_bytes_floor);
    try std.testing.expect(opts.text_main_lsm_options.foreground_soft_wal_checkpoint);
    try std.testing.expectEqual(@as(u64, 128 * mib), opts.text_main_lsm_options.max_deferred_immutable_bytes);
    try std.testing.expectEqual(@as(@TypeOf(opts.text_main_lsm_options.table_prefix_extractor), .first_separator), opts.text_main_lsm_options.table_prefix_extractor);
    try std.testing.expectEqual(index_wal_soft_limit_segments, opts.text_wal_lsm_options.wal_soft_limit_segments);
    try std.testing.expectEqual(index_wal_hard_limit_segments, opts.text_wal_lsm_options.wal_hard_limit_segments);
    try std.testing.expectEqual(@as(u32, 4), opts.text_wal_lsm_options.wal_checkpoint_dirty_bytes_multiplier);
    try std.testing.expectEqual(@as(u64, 4 * mib), opts.text_wal_lsm_options.wal_checkpoint_dirty_bytes_floor);
    try std.testing.expect(opts.text_wal_lsm_options.foreground_soft_wal_checkpoint);
    try std.testing.expectEqual(@as(u64, 128 * mib), opts.text_wal_lsm_options.max_deferred_immutable_bytes);
    try std.testing.expectEqual(@as(@TypeOf(opts.text_wal_lsm_options.table_prefix_extractor), .first_separator), opts.text_wal_lsm_options.table_prefix_extractor);
    try std.testing.expectEqual(@as(usize, 8), opts.dense_lsm_options.flush_threshold);
    try std.testing.expectEqual(@as(u64, 128 * 1024 * 1024), opts.dense_lsm_options.flush_threshold_bytes);
    try std.testing.expectEqual(opts.dense_lsm_options.flush_threshold_bytes, opts.dense_lsm_options.read_snapshot_rotate_mutable_bytes);
    try std.testing.expectEqual(@as(u64, 0), opts.dense_lsm_options.bulk_ingest_current_scan_clone_max_bytes);
    try std.testing.expectEqual(dense_idle_flush_after_ns, opts.dense_lsm_options.mutable_idle_flush_after_ns);
    try std.testing.expectEqual(dense_idle_flush_min_bytes, opts.dense_lsm_options.mutable_idle_flush_min_bytes);
    try std.testing.expectEqual(durable_lsm_idle_flush_max_age_ns, opts.dense_lsm_options.mutable_idle_flush_max_age_ns);
    try std.testing.expectEqual(@as(usize, 4), opts.dense_lsm_options.bulk_ingest_flush_threshold_bytes_multiplier);
    try std.testing.expectEqual(@as(usize, 8), opts.dense_lsm_options.compact_threshold_runs);
    try std.testing.expectEqual(@as(usize, 2), opts.dense_lsm_options.l0_overlap_compact_threshold_runs);
    try std.testing.expectEqual(@as(usize, 32), opts.dense_lsm_options.l0_soft_limit_runs);
    try std.testing.expectEqual(@as(usize, 128), opts.dense_lsm_options.l0_hard_limit_runs);
    try std.testing.expectEqual(@as(u64, 1024 * 1024 * 1024), opts.dense_lsm_options.l0_soft_limit_bytes);
    try std.testing.expectEqual(@as(u64, 4 * 1024 * 1024 * 1024), opts.dense_lsm_options.l0_hard_limit_bytes);
    try std.testing.expect(opts.dense_lsm_options.write_pressure_during_bulk_ingest);
    try std.testing.expectEqual(@as(usize, 256 * 1024 * 1024), opts.dense_lsm_options.level_target_bytes_base);
    try std.testing.expectEqual(@as(usize, 10), opts.dense_lsm_options.level_target_bytes_multiplier);
    try std.testing.expectEqual(index_wal_soft_limit_segments, opts.dense_lsm_options.wal_soft_limit_segments);
    try std.testing.expectEqual(index_wal_hard_limit_segments, opts.dense_lsm_options.wal_hard_limit_segments);
    try std.testing.expectEqual(index_wal_soft_limit_bytes, opts.dense_lsm_options.wal_soft_limit_bytes);
    try std.testing.expectEqual(index_wal_hard_limit_bytes, opts.dense_lsm_options.wal_hard_limit_bytes);
    try std.testing.expectEqual(@as(u32, 4), opts.dense_lsm_options.wal_checkpoint_dirty_bytes_multiplier);
    try std.testing.expectEqual(@as(u64, 16 * mib), opts.dense_lsm_options.wal_checkpoint_dirty_bytes_floor);
    try std.testing.expect(opts.dense_lsm_options.foreground_soft_wal_checkpoint);
    try std.testing.expectEqual(@as(u64, 512 * mib), opts.dense_lsm_options.max_deferred_immutable_bytes);
    try std.testing.expectEqual(@as(@TypeOf(opts.dense_lsm_options.table_prefix_extractor), .none), opts.dense_lsm_options.table_prefix_extractor);
    try std.testing.expectEqual(false, opts.dense_lsm_options.direct_bulk_ingest);
    try std.testing.expectEqual(@as(u64, 250 * std.time.ns_per_ms), opts.dense_lsm_options.obsolete_retention_ns);
    try std.testing.expectEqual(sparse_mod.SparseBackend.lsm, opts.sparse_backend);
    try std.testing.expectEqual(@as(u64, 16 * 1024 * 1024), opts.sparse_lsm_options.flush_threshold_bytes);
    try std.testing.expectEqual(opts.sparse_lsm_options.flush_threshold_bytes, opts.sparse_lsm_options.read_snapshot_rotate_mutable_bytes);
    try std.testing.expectEqual(index_idle_flush_after_ns, opts.sparse_lsm_options.mutable_idle_flush_after_ns);
    try std.testing.expectEqual(index_idle_flush_min_bytes, opts.sparse_lsm_options.mutable_idle_flush_min_bytes);
    try std.testing.expectEqual(durable_lsm_idle_flush_max_age_ns, opts.sparse_lsm_options.mutable_idle_flush_max_age_ns);
    try std.testing.expectEqual(@as(usize, 128 * 1024 * 1024), opts.sparse_lsm_options.level_target_bytes_base);
    try std.testing.expectEqual(@as(usize, 10), opts.sparse_lsm_options.level_target_bytes_multiplier);
    try std.testing.expectEqual(index_wal_soft_limit_segments, opts.sparse_lsm_options.wal_soft_limit_segments);
    try std.testing.expectEqual(index_wal_hard_limit_segments, opts.sparse_lsm_options.wal_hard_limit_segments);
    try std.testing.expectEqual(@as(u32, 4), opts.sparse_lsm_options.wal_checkpoint_dirty_bytes_multiplier);
    try std.testing.expectEqual(@as(u64, 4 * mib), opts.sparse_lsm_options.wal_checkpoint_dirty_bytes_floor);
    try std.testing.expect(opts.sparse_lsm_options.foreground_soft_wal_checkpoint);
    try std.testing.expectEqual(@as(u64, 128 * mib), opts.sparse_lsm_options.max_deferred_immutable_bytes);
    try std.testing.expectEqual(@as(@TypeOf(opts.sparse_lsm_options.table_prefix_extractor), .first_separator), opts.sparse_lsm_options.table_prefix_extractor);
    try std.testing.expectEqual(@as(u64, 16 * 1024 * 1024), opts.graph_reverse_lsm_options.flush_threshold_bytes);
    try std.testing.expectEqual(opts.graph_reverse_lsm_options.flush_threshold_bytes, opts.graph_reverse_lsm_options.read_snapshot_rotate_mutable_bytes);
    try std.testing.expectEqual(index_idle_flush_after_ns, opts.graph_reverse_lsm_options.mutable_idle_flush_after_ns);
    try std.testing.expectEqual(index_idle_flush_min_bytes, opts.graph_reverse_lsm_options.mutable_idle_flush_min_bytes);
    try std.testing.expectEqual(durable_lsm_idle_flush_max_age_ns, opts.graph_reverse_lsm_options.mutable_idle_flush_max_age_ns);
    try std.testing.expectEqual(@as(usize, 128 * 1024 * 1024), opts.graph_reverse_lsm_options.level_target_bytes_base);
    try std.testing.expectEqual(@as(usize, 10), opts.graph_reverse_lsm_options.level_target_bytes_multiplier);
    try std.testing.expectEqual(index_wal_soft_limit_segments, opts.graph_reverse_lsm_options.wal_soft_limit_segments);
    try std.testing.expectEqual(index_wal_hard_limit_segments, opts.graph_reverse_lsm_options.wal_hard_limit_segments);
    try std.testing.expectEqual(@as(u32, 4), opts.graph_reverse_lsm_options.wal_checkpoint_dirty_bytes_multiplier);
    try std.testing.expectEqual(@as(u64, 4 * mib), opts.graph_reverse_lsm_options.wal_checkpoint_dirty_bytes_floor);
    try std.testing.expect(opts.graph_reverse_lsm_options.foreground_soft_wal_checkpoint);
    try std.testing.expectEqual(@as(u64, 128 * mib), opts.graph_reverse_lsm_options.max_deferred_immutable_bytes);
    try std.testing.expectEqual(@as(@TypeOf(opts.graph_reverse_lsm_options.table_prefix_extractor), .first_separator), opts.graph_reverse_lsm_options.table_prefix_extractor);
    const primary_opts = primary_lsm_options_default;
    try std.testing.expectEqual(@as(u64, 32 * 1024 * 1024), primary_opts.flush_threshold_bytes);
    try std.testing.expectEqual(@as(u64, 0), primary_opts.read_snapshot_rotate_mutable_bytes);
    try std.testing.expectEqual(@as(u64, 4 * 1024 * 1024), primary_opts.direct_bulk_ingest_min_bytes);
    try std.testing.expectEqual(@as(usize, 4), primary_opts.bulk_ingest_tiered_l0_fan_in);
    try std.testing.expectEqual(@as(usize, 2), primary_opts.bulk_ingest_l0_delta_seal_ratio_denominator);
    try std.testing.expectEqual(@as(u64, 0), primary_opts.bulk_ingest_current_scan_clone_max_bytes);
    try std.testing.expectEqual(primary_idle_flush_after_ns, primary_opts.mutable_idle_flush_after_ns);
    try std.testing.expectEqual(@as(u64, mib), primary_opts.mutable_idle_flush_min_bytes);
    try std.testing.expectEqual(@as(u64, 5 * 60 * std.time.ns_per_s), primary_opts.mutable_idle_flush_max_age_ns);
    try std.testing.expectEqual(@as(usize, 2), primary_opts.bulk_ingest_flush_threshold_bytes_multiplier);
    try std.testing.expectEqual(@as(usize, 32), primary_opts.l0_soft_limit_runs);
    try std.testing.expectEqual(@as(usize, 128 * 1024 * 1024), primary_opts.level_target_bytes_base);
    try std.testing.expectEqual(@as(usize, 10), primary_opts.level_target_bytes_multiplier);
    try std.testing.expectEqual(@as(u64, 2 * gib), primary_opts.max_compaction_input_bytes);
    try std.testing.expectEqual(primary_wal_soft_limit_segments, primary_opts.wal_soft_limit_segments);
    try std.testing.expectEqual(primary_wal_hard_limit_segments, primary_opts.wal_hard_limit_segments);
    try std.testing.expectEqual(primary_wal_soft_limit_bytes, primary_opts.wal_soft_limit_bytes);
    try std.testing.expectEqual(primary_wal_hard_limit_bytes, primary_opts.wal_hard_limit_bytes);
    try std.testing.expectEqual(@as(u32, 2), primary_opts.wal_checkpoint_dirty_bytes_multiplier);
    try std.testing.expectEqual(primary_wal_checkpoint_dirty_bytes_floor, primary_opts.wal_checkpoint_dirty_bytes_floor);
    try std.testing.expectEqual(@as(usize, 64), primary_opts.max_deferred_immutable_memtables);
    try std.testing.expectEqual(@as(u64, 256 * mib), primary_opts.max_deferred_immutable_bytes);
    try std.testing.expectEqual(@as(u64, 256 * mib), primary_opts.immutable_flush_window_bytes);
    try std.testing.expectEqual(@as(usize, 64), primary_opts.immutable_flush_window_max_memtables);
    try std.testing.expect(primary_opts.write_pressure_during_bulk_ingest);
    try std.testing.expect(primary_opts.foreground_soft_wal_checkpoint);
    try std.testing.expectEqual(@as(@TypeOf(primary_opts.table_prefix_extractor), .first_separator), primary_opts.table_prefix_extractor);
    try std.testing.expectEqual(@as(usize, 1), primary_opts.run_partition_prefix_bytes);
}

test "index backend resolver honors explicit lsm storage over memory primary" {
    const storage: lsm_backend_mod.Storage = undefined;
    const opts = indexBackendOptionsForPrimary(
        .mem,
        null,
        null,
        null,
        0,
        null,
        true,
        .{
            .text_main_backend = .lsm,
            .dense_storage_backend = .lsm,
            .sparse_backend = .lsm,
            .graph_reverse_backend = .lsm,
            .text_lsm_storage = storage,
            .dense_lsm_storage = storage,
            .sparse_lsm_storage = storage,
            .graph_lsm_storage = storage,
        },
    );
    try std.testing.expectEqual(persistent_mod.MainBackend.lsm, opts.text_main_backend);
    try std.testing.expectEqual(hbc_mod.StorageBackend.lsm, opts.dense_storage_backend);
    try std.testing.expectEqual(sparse_mod.SparseBackend.lsm, opts.sparse_backend);
    try std.testing.expectEqual(graph_mod.ReverseBackend.lsm, opts.graph_reverse_backend);
}

test "index backend resolver forwards the native catalog sink override" {
    // Regression: indexBackendOptionsForPrimary's returned IndexBackendOptions
    // literal must forward every override field, not just the backend kind
    // enums. text_main_native_catalog_sink previously had no line in that
    // literal, so Lite's `.native_catalog` override (set by
    // lite/backend.zig's configureDbOpenOptions before DB.open merges
    // primary-kind defaults with it) was silently reset to null here,
    // breaking every real Lite open with error.MissingNativeCatalogSink.
    const storage: lsm_backend_mod.Storage = undefined;
    const TestSink = struct {
        fn submit(_: *anyopaque, _: []const u8, _: []const @import("../native_catalog_backend.zig").Mutation, _: bool) anyerror!void {}
        fn loadAllAlloc(_: *anyopaque, allocator: std.mem.Allocator, _: []const u8) anyerror![]@import("../native_catalog_backend.zig").Entry {
            return allocator.alloc(@import("../native_catalog_backend.zig").Entry, 0);
        }
    };
    var marker: u8 = 0;
    const sink = persistent_mod.NativeCatalogSink{
        .ptr = &marker,
        .submit = TestSink.submit,
        .loadAllAlloc = TestSink.loadAllAlloc,
    };
    const opts = indexBackendOptionsForPrimary(
        .mem,
        null,
        null,
        null,
        0,
        null,
        true,
        .{
            .text_main_backend = .native_catalog,
            .text_main_native_catalog_sink = sink,
            .text_lsm_storage = storage,
        },
    );
    try std.testing.expectEqual(persistent_mod.MainBackend.native_catalog, opts.text_main_backend);
    try std.testing.expect(opts.text_main_native_catalog_sink != null);
    try std.testing.expectEqual(@as(*anyopaque, &marker), opts.text_main_native_catalog_sink.?.ptr);

    // Exercise every native sink independently. A new sink must survive
    // primary resolution and require protected scratch by default.
    inline for (@typeInfo(IndexBackendOptions).@"struct".field_names) |field| {
        if (@FieldType(IndexBackendOptions, field) == ?persistent_mod.NativeCatalogSink) {
            var input: IndexBackendOptions = .{};
            @field(input, field) = sink;
            const mounted = indexBackendOptionsForPrimary(.mem, null, null, null, 0, null, true, input);
            try std.testing.expect(mounted.resolveProtection(.plaintext) == .scratch_only);
            @field(input, field).?.scratch_policy = .plaintext;
            try std.testing.expect(input.resolveProtection(.plaintext) == .plaintext);
            try std.testing.expect(input.resolveProtection(.scratch_only) == .scratch_only);
        }
    }
}

test "index backend resolver inherits protected scratch from every child LSM" {
    const io = std.testing.io;
    var wal = lsm_backend_mod.WalProtection.initForStore(io, &@as([32]u8, @splat(9)), @splat(3));
    defer wal.deinit();
    var ring = @import("../../common/secret_keyring.zig").Keyring{ .alloc = std.testing.allocator, .io = io, .path = "unopened" };
    inline for (@typeInfo(IndexBackendOptions).@"struct".field_names) |field| {
        if (@FieldType(IndexBackendOptions, field) == lsm_backend_mod.Options) {
            var input: IndexBackendOptions = .{};
            try std.testing.expect(input.resolveProtection(.plaintext) == .plaintext);
            @field(input, field).wal_protection = &wal;
            try std.testing.expect(input.resolveProtection(.plaintext) == .scratch_only);
            @field(input, field).wal_protection = null;
            @field(input, field).directory_key = .{ .io = io, .provider = ring.provider(), .owner = "child" };
            try std.testing.expect(input.resolveProtection(.plaintext) == .scratch_only);
            try std.testing.expect(input.resolveProtection(.{ .directory = &wal }).directory == &wal);
        }
    }
}

test "index lsm profiles inherit shared cache root generation and overrides" {
    const resolved = indexBackendOptionsForPrimary(.lsm, null, null, null, 9, null, true, .{
        .dense_lsm_options = .{
            .flush_threshold = 128,
            .wal_soft_limit_segments = 12,
            .wal_hard_limit_segments = 24,
            .wal_soft_limit_bytes = 768 * mib,
            .wal_hard_limit_bytes = 3 * gib,
        },
    });
    try std.testing.expectEqual(@as(u64, 16 * 1024 * 1024), resolved.text_main_lsm_options.flush_threshold_bytes);
    try std.testing.expectEqual(@as(usize, 128), resolved.dense_lsm_options.flush_threshold);
    try std.testing.expectEqual(@as(u64, 12), resolved.dense_lsm_options.wal_soft_limit_segments);
    try std.testing.expectEqual(@as(u64, 24), resolved.dense_lsm_options.wal_hard_limit_segments);
    try std.testing.expectEqual(@as(u64, 768 * mib), resolved.dense_lsm_options.wal_soft_limit_bytes);
    try std.testing.expectEqual(@as(u64, 3 * gib), resolved.dense_lsm_options.wal_hard_limit_bytes);
    try std.testing.expectEqual(@as(u64, 9), resolved.text_main_lsm_options.root_generation);
    try std.testing.expectEqual(@as(u64, 9), resolved.dense_lsm_options.root_generation);
    try std.testing.expectEqual(@as(u64, 9), resolved.sparse_lsm_options.root_generation);
    try std.testing.expectEqual(@as(u64, 250 * std.time.ns_per_ms), resolved.dense_lsm_options.obsolete_retention_ns);
}

test "SQL relation persistence disables primary and every index WAL without weakening clean run durability" {
    var primary: PrimaryBackend = .{ .lsm = primary_lsm_options_default };
    var indexes: IndexBackendOptions = .{ .leann_replication = true };
    const descriptor: @import("../../common/relation_persistence.zig").Descriptor = .{ .kind = .unlogged, .owner_node_id = 7, .owner_store_id = 11, .generation_instance = @splat(1), .data_generation = 1 };
    try applyRelationPersistence(&primary, &indexes, descriptor);
    try std.testing.expect(!primary.lsm.wal_enabled);
    try std.testing.expectEqual(@as(@TypeOf(primary.lsm.backend.durability), .full), primary.lsm.backend.durability);
    try std.testing.expect(!indexes.text_main_lsm_options.wal_enabled);
    try std.testing.expect(!indexes.text_wal_lsm_options.wal_enabled);
    try std.testing.expect(!indexes.dense_lsm_options.wal_enabled);
    try std.testing.expect(!indexes.sparse_lsm_options.wal_enabled);
    try std.testing.expect(!indexes.graph_reverse_lsm_options.wal_enabled);
    try std.testing.expect(!indexes.leann_replication);
    primary = .{ .mem = .{} };
    try std.testing.expectError(error.InvalidSqlRelationPersistence, applyRelationPersistence(&primary, &indexes, descriptor));
}

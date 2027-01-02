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
const allocator_residency = @import("antfly_platform").allocator.reclamation;
const platform_time = @import("antfly_platform").time;
const shared_platform_time = @import("antfly_platform").time;
const cache_budget = @import("antfly_cache_budget");
pub const DenseWorkAdmission = @import("dense_work_admission.zig");
const admission = @import("admission_waiter.zig");
const dense_perf = @import("dense_perf_experiments.zig");
pub const ProjectionPageCache = @import("projection_page_cache.zig");

const MiB: u64 = 1024 * 1024;

/// Resource identities churn for the entire process lifetime. std.HashMap
/// restores insertion capacity on removal, but retains tombstones: absent-key
/// probes can eventually traverse the whole table while holding the admission
/// mutex. Bound deleted slots independently of live occupancy. Rehashing is
/// allocation-free and amortized over at least capacity/8 successful removals.
/// As with insertion, removal may invalidate pointers into this ledger.
fn IdentityLedger(comptime K: type, comptime V: type) type {
    return struct {
        const Self = @This();
        const Map = std.AutoHashMapUnmanaged(K, V);
        map: Map = .empty,
        removals: usize = 0,
        rehashes: u64 = 0,
        const empty: Self = .{};

        fn count(self: *const Self) u32 {
            return self.map.count();
        }

        fn contains(self: *const Self, key: K) bool {
            return self.map.contains(key);
        }

        fn get(self: *const Self, key: K) ?V {
            return self.map.get(key);
        }

        fn getPtr(self: *const Self, key: K) ?*V {
            return self.map.getPtr(key);
        }

        fn put(self: *Self, allocator: std.mem.Allocator, key: K, value: V) !void {
            try self.map.put(allocator, key, value);
        }

        fn getOrPut(self: *Self, allocator: std.mem.Allocator, key: K) !Map.GetOrPutResult {
            return self.map.getOrPut(allocator, key);
        }

        fn remove(self: *Self, key: K) bool {
            if (!self.map.remove(key)) return false;
            self.removals += 1;
            if (self.removals >= @max(1, self.map.capacity() / 8)) {
                self.map.rehash(std.hash_map.AutoContext(K){});
                self.removals = 0;
                self.rehashes +|= 1;
            }
            return true;
        }

        pub fn deinit(self: *Self, allocator: std.mem.Allocator) void {
            self.map.deinit(allocator);
            self.* = .empty;
        }
    };
}
const dense_replay_window_min_bytes: u64 = 16 * MiB;
const dense_replay_window_growth_numerator: u64 = 5;
const dense_replay_window_growth_denominator: u64 = 4;
const dense_replay_window_shrink_numerator: u64 = 3;
const dense_replay_window_shrink_denominator: u64 = 4;
const dense_replay_finish_target_ns: u64 = 3 * std.time.ns_per_s;
const dense_replay_finish_hard_ns: u64 = 8 * std.time.ns_per_s;
const dense_replay_write_pressure_hard_ns: u64 = std.time.ns_per_s;
const dense_replay_soft_compaction_quiet_ns: u64 = 500 * std.time.ns_per_ms;
const foreground_query_maintenance_quiet_ns: u64 = 25 * std.time.ns_per_ms;
const foreground_write_maintenance_quiet_ns: u64 = 2 * std.time.ns_per_ms;
// A two-millisecond cap is shorter than one cold vector query and lets a
// multi-GiB compactor repeatedly reclaim the storage device before the query
// can fault its native posting/vector pages. Fifty milliseconds still gives a
// sustained query stream bounded compaction progress at every merge quantum,
// while allowing ordinary foreground reads to finish in one yield window.
const foreground_query_compaction_yield_max_ns: u64 = 50 * std.time.ns_per_ms;
const soft_throttle_delay_ns: u64 = 10 * std.time.ns_per_ms;
const supports_pressure_wait = builtin.os.tag != .freestanding and
    builtin.os.tag != .wasi and
    !builtin.single_threaded and
    builtin.link_libc and
    @hasDecl(std.c, "pthread_cond_wait");

const PressureChange = if (supports_pressure_wait) WaitingPressureChange else PollingPressureChange;
const WaitingPressureChange = struct {
    mutex: std.c.pthread_mutex_t = std.c.PTHREAD_MUTEX_INITIALIZER,
    cond: std.c.pthread_cond_t = std.c.PTHREAD_COND_INITIALIZER,
    epoch: @import("antfly_platform").atomic.Value(u64) = .init(0),

    fn snapshot(self: *@This()) u64 {
        return self.epoch.load(.acquire);
    }

    fn waitForChange(self: *@This(), observed: u64) void {
        if (std.c.pthread_mutex_lock(&self.mutex) != .SUCCESS) unreachable;
        defer if (std.c.pthread_mutex_unlock(&self.mutex) != .SUCCESS) unreachable;
        while (self.epoch.load(.acquire) == observed) {
            if (std.c.pthread_cond_wait(&self.cond, &self.mutex) != .SUCCESS) unreachable;
        }
    }

    fn advance(self: *@This()) void {
        if (std.c.pthread_mutex_lock(&self.mutex) != .SUCCESS) unreachable;
        _ = self.epoch.fetchAdd(1, .release);
        if (std.c.pthread_cond_broadcast(&self.cond) != .SUCCESS) unreachable;
        if (std.c.pthread_mutex_unlock(&self.mutex) != .SUCCESS) unreachable;
    }
};
const PollingPressureChange = struct {
    epoch: @import("antfly_platform").atomic.Value(u64) = .init(0),

    fn snapshot(self: *@This()) u64 {
        return self.epoch.load(.acquire);
    }

    fn waitForChange(_: *@This(), _: u64) void {}

    fn advance(self: *@This()) void {
        _ = self.epoch.fetchAdd(1, .release);
    }
};
const default_disk_safety_floor_bytes: u64 = 1024 * MiB;
const default_disk_safety_floor_divisor: u64 = 20;
// Percentage-only reserves strand tens or hundreds of GiB on large volumes
// and can prevent the small repair that restores query service. Planned
// candidate bytes are reserved independently, so this cap is additional
// emergency durability headroom rather than the maintenance work budget.
const default_disk_safety_floor_max_bytes: u64 = 16 * 1024 * MiB;

pub const Slice = enum(u8) {
    lsm_block_table_cache,
    lsm_compaction_work,
    lsm_table_builder_working_set,
    lsm_in_memory_state,
    lsm_wal_write_working_set,
    lsm_wal_retention,
    lsm_recovery_working_set,
    hbc_node_metadata_cache,
    dense_search_working_set,
    dense_apply_working_set,
    dense_routing_working_set,
    derived_replay_window,
    full_text_pending_segments,
    full_text_build_working_set,
    full_text_segment_residency,
    document_extraction_working_set,
    derived_backlog,
    text_merge_buffers,
    algebraic_tensor_accumulators,
    sparse_apply_working_set,
    lite_native_page_cache,
    lite_native_link_cache,
    lite_docstore_snapshot_cache,
    inference_prompt_cache,
    inference_tokenizer_cache,
    inference_model_residency,
    inference_kv_working_set,
    inference_scratch_working_set,
    dense_repair_working_set,
    shard_transition_working_set,
    relational_preparation_working_set,
    /// Transient heap used to project primary embedding artifacts into an
    /// immutable mmap exact-vector generation. This is separate from dense
    /// apply so readiness publication cannot consume foreground mutation
    /// admission, and every builder allocation remains inside the aggregate
    /// host-memory envelope.
    dense_vector_block_build_working_set,
    dense_source_payload_state,
    /// Pending persistent object-range cache writes. The durable bytes use
    /// the capacity-domain ledger; this slice owns only queued key/payload
    /// memory until the cache worker completes or drops the write.
    lake_range_cache_queue,
    /// Decoder scratch and uncached decoded payload leases. Appended to keep
    /// existing resource IDs stable and separate reads from mutable admission.
    lsm_read_working_set,
    /// Concurrent SQL execution and retained delivery state share host admission.
    sql_execution_working_set,
    /// Shared scalar graph predicate membership across indexes and snapshots.
    graph_predicate_cache,
    /// Private inventory arrays and immutable deletion cells, charged
    /// independently from file-backed segment residency.
    full_text_statement_visibility,
    /// Temporary primary bodies and numeric parsing during statement reduction.
    search_aggregation_working_set,

    pub fn name(self: Slice) []const u8 {
        return switch (self) {
            .lsm_block_table_cache => "lsm.block_table_cache",
            .lsm_compaction_work => "lsm.compaction_work",
            .lsm_table_builder_working_set => "lsm.table_builder_working_set",
            .lsm_in_memory_state => "lsm.in_memory_state",
            .lsm_wal_write_working_set => "lsm.wal_write_working_set",
            .lsm_wal_retention => "lsm.wal_retention",
            .lsm_recovery_working_set => "lsm.recovery_working_set",
            .hbc_node_metadata_cache => "hbc.node_metadata_cache",
            .dense_search_working_set => "dense.search_working_set",
            .dense_apply_working_set => "dense.apply_working_set",
            .dense_routing_working_set => "dense.routing_working_set",
            .derived_replay_window => "derived.replay_window",
            .full_text_pending_segments => "full_text.pending_segments",
            .full_text_build_working_set => "full_text.build_working_set",
            .full_text_segment_residency => "full_text.segment_residency",
            .document_extraction_working_set => "document_extraction.working_set",
            .derived_backlog => "derived.backlog",
            .text_merge_buffers => "text_merge.buffers",
            .algebraic_tensor_accumulators => "algebraic.tensor_accumulators",
            .sparse_apply_working_set => "sparse.apply_working_set",
            .lite_native_page_cache => "lite.native_page_cache",
            .lite_native_link_cache => "lite.native_link_cache",
            .lite_docstore_snapshot_cache => "lite.docstore_snapshot_cache",
            .inference_prompt_cache => "inference.prompt_cache",
            .inference_tokenizer_cache => "inference.tokenizer_cache",
            .inference_model_residency => "inference.model_residency",
            .inference_kv_working_set => "inference.kv_working_set",
            .inference_scratch_working_set => "inference.scratch_working_set",
            .dense_repair_working_set => "dense_repair.working_set",
            .shard_transition_working_set => "shard_transition.working_set",
            .relational_preparation_working_set => "relational.preparation_working_set",
            .dense_vector_block_build_working_set => "dense.vector_block_build_working_set",
            .dense_source_payload_state => "dense.source_payload_state",
            .lake_range_cache_queue => "lake.range_cache_queue",
            .lsm_read_working_set => "lsm.read_working_set",
            .sql_execution_working_set => "sql.execution_working_set",
            .graph_predicate_cache => "graph.predicate_cache",
            .full_text_statement_visibility => "full_text.statement_visibility",
            .search_aggregation_working_set => "search.aggregation_working_set",
        };
    }
};

pub const slice_count: usize = @typeInfo(Slice).@"enum".field_names.len;

pub const Budget = struct {
    soft_limit_bytes: u64 = 0,
    hard_limit_bytes: u64 = 0,
};

pub const SliceAmount = struct {
    slice: Slice,
    bytes: u64,
};

/// An exactly-once batch ownership token. Callers retain this value for the
/// lifetime of the admitted memory instead of reconstructing release amounts.
/// This prevents a duplicate teardown from consuming an equivalent reservation
/// owned by unrelated work in the same logical slices.
pub const BatchReservation = struct {
    manager: *ResourceManager,
    identity: u64,
    amounts: [slice_count]u64,
    host_charge_bytes: u64,
    released: bool = false,

    pub fn retain(
        self: *BatchReservation,
        retained: []const SliceAmount,
        retained_host_charge_bytes: u64,
    ) !void {
        if (self.released) return error.ReservationReleased;
        const normalized = ResourceManager.normalizeSliceAmounts(retained) catch |err| {
            self.manager.recordAccountingError();
            return err;
        };
        try self.manager.retainBatchReservation(
            self,
            normalized,
            retained_host_charge_bytes,
        );
    }

    pub fn release(self: *BatchReservation) void {
        if (self.released) return;
        _ = self.manager.releaseBatchReservation(self);
        // A failed accounting validation intentionally retains capacity, but
        // the ownership token is still consumed so retries cannot repeatedly
        // mutate or inflate the error counter.
        self.released = true;
    }
};

/// Internal HBC cache safety ceilings. These are not index configuration:
/// byte admission remains authoritative and shared across every index using
/// this manager. The ceilings only bound the local CLOCK bookkeeping arrays.
pub const HbcCacheLimits = struct {
    max_cached_nodes: usize,
    max_cached_vectors: usize,
    max_cached_metadata: usize,
};

/// ResourceManager-owned policy for the reclaimable cache behind all HBC
/// indexes in one process. These are value classes, not separate byte
/// ledgers: the aggregate `hbc_node_metadata_cache` slice remains the single
/// physical charge, while protected targets determine which class gives bytes
/// back first. Unused protected bytes are therefore borrowable by any class.
pub const HbcCacheClass = enum(u8) {
    node,
    quantized,
    vector,
    metadata,
};

pub const HbcCachePolicy = struct {
    /// The normal-pressure target. The cache may briefly grow above this value
    /// up to the hard slice limit, then converges through its shrink action.
    target_bytes: u64 = 0,
    /// Minimum working-set targets used only for victim ordering. They are not
    /// reservations and do not prevent aggregate reclamation.
    node_protected_bytes: u64 = 0,
    quantized_protected_bytes: u64 = 0,
    vector_protected_bytes: u64 = 0,
    metadata_protected_bytes: u64 = 0,
    adaptive: bool = false,
    /// Concurrent exact-vector misses may otherwise serialize every search on
    /// cache admission while the cache is already under pressure. One admits
    /// every miss; zero disables optional concurrent admission.
    concurrent_vector_admission_stride: u32 = 1,

    pub fn protectedBytes(self: HbcCachePolicy, class: HbcCacheClass) u64 {
        return switch (class) {
            .node => self.node_protected_bytes,
            .quantized => self.quantized_protected_bytes,
            .vector => self.vector_protected_bytes,
            .metadata => self.metadata_protected_bytes,
        };
    }
};

pub const HbcCacheBenefitSample = struct {
    hits: u64 = 0,
    misses: u64 = 0,
    miss_service_ns: u64 = 0,
    resident_bytes: u64 = 0,
};

const HbcCacheBenefitState = struct {
    score: u64 = 0,
    miss_service_ns_per_miss: u64 = 0,
    observations: u64 = 0,
};

const hbc_max_clock_entries: u64 = 100_000;
const hbc_estimated_node_entry_bytes: u64 = 1024;
const hbc_estimated_metadata_entry_bytes: u64 = 256;
const hbc_estimated_vector_overhead_bytes: u64 = 64;

pub const Pressure = enum(u8) {
    normal,
    soft,
    hard,
};

pub const PressureAction = enum(u8) {
    report,
    shrink_cache,
    defer_background_work,
    throttle_writes,
    reject_work,

    pub fn name(self: PressureAction) []const u8 {
        return switch (self) {
            .report => "report",
            .shrink_cache => "shrink_cache",
            .defer_background_work => "defer_background_work",
            .throttle_writes => "throttle_writes",
            .reject_work => "reject_work",
        };
    }
};

pub const PressureDecision = struct {
    pressure: Pressure = .normal,
    action: PressureAction = .report,
    used_bytes: u64 = 0,
    soft_limit_bytes: u64 = 0,
    hard_limit_bytes: u64 = 0,
    change_epoch: u64 = 0,
};

pub const Policy = struct {
    soft_action: PressureAction = .report,
    hard_action: PressureAction = .report,
};

// File extents are a retention charge, separate from resident heap bytes.
pub const DenseFileBudget = cache_budget.CacheBudget;
pub const default_dense_retained_file_bytes = 1024 * 1024 * 1024;

pub const Options = struct {
    dense_retained_file_bytes: usize = default_dense_retained_file_bytes,
    /// Shared advisory limit for retired files and Lite growth since the oldest local reader pin.
    /// Zero disables this gate. Disk bytes never count against resident memory.
    statement_retained_file_limit_bytes: u64 = 1024 * 1024 * 1024,
    /// Aggregate host-memory budget for every memory slice owned by this
    /// manager. A zero limit preserves the legacy unlimited behavior for
    /// tests and callers that do not own a process envelope.
    memory_budget: Budget = .{},
    budgets: [slice_count]Budget = defaultBudgets(),
    policies: [slice_count]Policy = defaultPolicies(),
    /// Bound durable replay debt by record count as well as encoded bytes.
    /// These are runtime policy values, not index or API configuration.
    derived_backlog_high_sequences: usize = 200,
    derived_backlog_resume_sequences: usize = 100,
    /// Bound the asynchronous urgency target emitted when sequence-only replay
    /// debt crosses its high watermark. Foreground requests never drain this
    /// window themselves; payload plus tracker metadata remain independently
    /// bounded by the derived-backlog byte budget.
    derived_backlog_throttle_window_sequences: usize = 16,
    /// Node-owned filesystem growth policy. This is deliberately not table or
    /// index configuration. The larger of the fixed floor and the bounded
    /// capacity fraction is kept available for WAL, checkpoints, and
    /// foreground durability. A zero max preserves an uncapped fraction.
    disk_safety_floor_bytes: u64 = default_disk_safety_floor_bytes,
    disk_safety_floor_divisor: u64 = default_disk_safety_floor_divisor,
    disk_safety_floor_max_bytes: u64 = default_disk_safety_floor_max_bytes,
    /// Internal query-embedding cache policy. Serving layers consume this
    /// policy but cannot override it independently of the node manager.
    query_embedding_cache_bytes: usize = 64 * 1024 * 1024,
    query_embedding_cache_ttl_ns: u64 = 5 * std.time.ns_per_min,
    query_embedding_max_inflight: usize = 16,
    /// Node-wide bandwidth budget for concurrently scanning dense candidate
    /// planes. Null derives the budget from the dense-search soft byte limit;
    /// zero disables bandwidth admission. This is intentionally separate from
    /// retained-memory accounting: permits model bytes simultaneously streamed
    /// through shared caches and memory channels.
    dense_search_bandwidth_capacity_bytes: ?u64 = null,
    /// Additional std.Io read workers, beyond already-admitted query callers.
    /// Null derives from logical CPUs; zero keeps caller-only execution.
    dense_read_extra_task_limit: ?u32 = null,
    /// Allocates identity tables and the reclaimer registry only as concurrent
    /// owners exceed their previous high-water mark. Production owners should
    /// pass their lifetime allocator; the page allocator keeps lightweight
    /// tests source-compatible.
    identity_allocator: std.mem.Allocator = platformAllocator(),

    pub fn defaultBudgets() [slice_count]Budget {
        // Name every slice: additions cannot silently shift another owner's policy.
        return std.enums.EnumArray(Slice, Budget).init(.{
            .lsm_block_table_cache = .{ .soft_limit_bytes = 192 * 1024 * 1024, .hard_limit_bytes = 256 * 1024 * 1024 },
            .lsm_compaction_work = .{ .soft_limit_bytes = 512 * 1024 * 1024, .hard_limit_bytes = 768 * 1024 * 1024 },
            .lsm_table_builder_working_set = .{ .soft_limit_bytes = 128 * 1024 * 1024, .hard_limit_bytes = 256 * 1024 * 1024 },
            .lsm_in_memory_state = .{ .soft_limit_bytes = 512 * 1024 * 1024, .hard_limit_bytes = 768 * 1024 * 1024 },
            .lsm_wal_write_working_set = .{ .soft_limit_bytes = 256 * 1024 * 1024, .hard_limit_bytes = 512 * 1024 * 1024 },
            .lsm_wal_retention = .{ .soft_limit_bytes = 512 * 1024 * 1024, .hard_limit_bytes = 1024 * 1024 * 1024 },
            .lsm_recovery_working_set = .{ .soft_limit_bytes = 128 * 1024 * 1024, .hard_limit_bytes = 256 * 1024 * 1024 },
            .hbc_node_metadata_cache = .{ .soft_limit_bytes = 384 * 1024 * 1024, .hard_limit_bytes = 512 * 1024 * 1024 },
            .dense_search_working_set = .{ .soft_limit_bytes = 96 * 1024 * 1024, .hard_limit_bytes = 160 * 1024 * 1024 },
            .dense_apply_working_set = .{ .soft_limit_bytes = 128 * 1024 * 1024, .hard_limit_bytes = 256 * 1024 * 1024 },
            .dense_routing_working_set = .{ .soft_limit_bytes = 128 * 1024 * 1024, .hard_limit_bytes = 256 * 1024 * 1024 },
            .derived_replay_window = .{ .soft_limit_bytes = 96 * 1024 * 1024, .hard_limit_bytes = 160 * 1024 * 1024 },
            .full_text_pending_segments = .{ .soft_limit_bytes = 192 * 1024 * 1024, .hard_limit_bytes = 256 * 1024 * 1024 },
            .full_text_build_working_set = .{ .soft_limit_bytes = 256 * 1024 * 1024, .hard_limit_bytes = 512 * 1024 * 1024 },
            .full_text_segment_residency = .{ .soft_limit_bytes = 512 * 1024 * 1024, .hard_limit_bytes = 768 * 1024 * 1024 },
            .document_extraction_working_set = .{ .soft_limit_bytes = 192 * 1024 * 1024, .hard_limit_bytes = 256 * 1024 * 1024 },
            .derived_backlog = .{ .soft_limit_bytes = 128 * 1024 * 1024, .hard_limit_bytes = 192 * 1024 * 1024 },
            .text_merge_buffers = .{ .soft_limit_bytes = 128 * 1024 * 1024, .hard_limit_bytes = 192 * 1024 * 1024 },
            .algebraic_tensor_accumulators = .{ .soft_limit_bytes = 96 * 1024 * 1024, .hard_limit_bytes = 160 * 1024 * 1024 },
            .sparse_apply_working_set = .{ .soft_limit_bytes = 128 * 1024 * 1024, .hard_limit_bytes = 256 * 1024 * 1024 },
            .lite_native_page_cache = .{ .soft_limit_bytes = 48 * 1024 * 1024, .hard_limit_bytes = 64 * 1024 * 1024 },
            .lite_native_link_cache = .{ .soft_limit_bytes = 12 * 1024 * 1024, .hard_limit_bytes = 16 * 1024 * 1024 },
            .lite_docstore_snapshot_cache = .{ .soft_limit_bytes = 192 * 1024 * 1024, .hard_limit_bytes = 256 * 1024 * 1024 },
            .inference_prompt_cache = .{ .soft_limit_bytes = 512 * 1024 * 1024, .hard_limit_bytes = 768 * 1024 * 1024 },
            .inference_tokenizer_cache = .{ .soft_limit_bytes = 64 * 1024 * 1024, .hard_limit_bytes = 128 * 1024 * 1024 },
            .inference_model_residency = .{},
            .inference_kv_working_set = .{},
            .inference_scratch_working_set = .{},
            .dense_repair_working_set = .{ .soft_limit_bytes = 128 * 1024 * 1024, .hard_limit_bytes = 256 * 1024 * 1024 },
            .shard_transition_working_set = .{ .soft_limit_bytes = 128 * 1024 * 1024, .hard_limit_bytes = 256 * 1024 * 1024 },
            .dense_vector_block_build_working_set = .{ .soft_limit_bytes = 96 * 1024 * 1024, .hard_limit_bytes = 128 * 1024 * 1024 },
            .dense_source_payload_state = .{ .soft_limit_bytes = 192 * 1024 * 1024, .hard_limit_bytes = 384 * 1024 * 1024 },
            .relational_preparation_working_set = .{ .soft_limit_bytes = 128 * 1024 * 1024, .hard_limit_bytes = 256 * 1024 * 1024 },
            .lake_range_cache_queue = .{ .soft_limit_bytes = 384 * 1024 * 1024, .hard_limit_bytes = 512 * 1024 * 1024 },
            .lsm_read_working_set = .{ .soft_limit_bytes = 64 * 1024 * 1024, .hard_limit_bytes = 128 * 1024 * 1024 },
            .sql_execution_working_set = .{ .soft_limit_bytes = 256 * 1024 * 1024, .hard_limit_bytes = 512 * 1024 * 1024 },
            .graph_predicate_cache = .{ .soft_limit_bytes = 48 * 1024 * 1024, .hard_limit_bytes = 64 * 1024 * 1024 },
            .search_aggregation_working_set = .{ .soft_limit_bytes = 48 * MiB, .hard_limit_bytes = 64 * MiB },
            .full_text_statement_visibility = .{ .soft_limit_bytes = 48 * 1024 * 1024, .hard_limit_bytes = 64 * 1024 * 1024 },
        }).values;
    }

    pub fn defaultPolicies() [slice_count]Policy {
        // Name every slice: additions cannot silently shift another owner's policy.
        return std.enums.EnumArray(Slice, Policy).init(.{
            .lsm_block_table_cache = .{ .soft_action = .shrink_cache, .hard_action = .shrink_cache },
            .lsm_compaction_work = .{ .soft_action = .defer_background_work, .hard_action = .reject_work },
            .lsm_table_builder_working_set = .{ .soft_action = .defer_background_work, .hard_action = .reject_work },
            .lsm_in_memory_state = .{ .soft_action = .throttle_writes, .hard_action = .throttle_writes },
            .lsm_wal_write_working_set = .{ .soft_action = .report, .hard_action = .throttle_writes },
            .lsm_wal_retention = .{ .soft_action = .report, .hard_action = .throttle_writes },
            .lsm_recovery_working_set = .{ .soft_action = .report, .hard_action = .report },
            .hbc_node_metadata_cache = .{ .soft_action = .shrink_cache, .hard_action = .shrink_cache },
            .dense_search_working_set = .{ .soft_action = .report, .hard_action = .throttle_writes },
            .dense_apply_working_set = .{ .soft_action = .report, .hard_action = .throttle_writes },
            .dense_routing_working_set = .{ .soft_action = .report, .hard_action = .throttle_writes },
            .derived_replay_window = .{ .soft_action = .report, .hard_action = .reject_work },
            .full_text_pending_segments = .{ .soft_action = .defer_background_work, .hard_action = .defer_background_work },
            .full_text_build_working_set = .{ .soft_action = .throttle_writes, .hard_action = .reject_work },
            .full_text_segment_residency = .{ .soft_action = .shrink_cache, .hard_action = .shrink_cache },
            .document_extraction_working_set = .{ .soft_action = .defer_background_work, .hard_action = .reject_work },
            .derived_backlog = .{ .soft_action = .throttle_writes, .hard_action = .throttle_writes },
            .text_merge_buffers = .{ .soft_action = .defer_background_work, .hard_action = .reject_work },
            .algebraic_tensor_accumulators = .{ .soft_action = .throttle_writes, .hard_action = .reject_work },
            .sparse_apply_working_set = .{ .soft_action = .report, .hard_action = .throttle_writes },
            .lite_native_page_cache = .{ .soft_action = .shrink_cache, .hard_action = .shrink_cache },
            .lite_native_link_cache = .{ .soft_action = .shrink_cache, .hard_action = .shrink_cache },
            .lite_docstore_snapshot_cache = .{ .soft_action = .shrink_cache, .hard_action = .shrink_cache },
            .inference_prompt_cache = .{ .soft_action = .shrink_cache, .hard_action = .shrink_cache },
            .inference_tokenizer_cache = .{ .soft_action = .shrink_cache, .hard_action = .shrink_cache },
            .inference_model_residency = .{ .soft_action = .report, .hard_action = .reject_work },
            .inference_kv_working_set = .{ .soft_action = .report, .hard_action = .reject_work },
            .inference_scratch_working_set = .{ .soft_action = .report, .hard_action = .reject_work },
            .dense_repair_working_set = .{ .soft_action = .defer_background_work, .hard_action = .reject_work },
            .shard_transition_working_set = .{ .soft_action = .defer_background_work, .hard_action = .reject_work },
            .dense_vector_block_build_working_set = .{ .soft_action = .report, .hard_action = .reject_work },
            .dense_source_payload_state = .{ .soft_action = .report, .hard_action = .throttle_writes },
            .relational_preparation_working_set = .{ .soft_action = .report, .hard_action = .reject_work },
            .lake_range_cache_queue = .{ .soft_action = .report, .hard_action = .reject_work },
            .lsm_read_working_set = .{ .soft_action = .report, .hard_action = .reject_work },
            .sql_execution_working_set = .{ .soft_action = .report, .hard_action = .reject_work },
            .graph_predicate_cache = .{ .soft_action = .shrink_cache, .hard_action = .shrink_cache },
            .search_aggregation_working_set = .{ .soft_action = .defer_background_work, .hard_action = .reject_work },
            .full_text_statement_visibility = .{ .soft_action = .defer_background_work, .hard_action = .reject_work },
        }).values;
    }
};

fn platformAllocator() std.mem.Allocator {
    if (comptime builtin.cpu.arch == .wasm32 or builtin.cpu.arch == .wasm64) {
        return std.heap.wasm_allocator;
    }
    return std.heap.page_allocator;
}

pub const SliceStats = struct {
    requested_bytes: u64 = 0,
    name: []const u8,
    used_bytes: u64 = 0,
    peak_bytes: u64 = 0,
    soft_limit_bytes: u64 = 0,
    hard_limit_bytes: u64 = 0,
    soft_limit_events: u64 = 0,
    hard_limit_rejections: u64 = 0,
    oversized_single_grants: u64 = 0,
    pressure: Pressure = .normal,
    soft_action: PressureAction = .report,
    hard_action: PressureAction = .report,
};

/// Physical ownership of the serving exact-vector WAL. The raw recovery
/// arrays, shared transaction allocations and AVL versions have different
/// lifetimes. These gauges overlap any charges made by a parent allocator.
/// They never reserve memory or participate in admission while publishing.
pub const ServingWalMemory = struct {
    const Bytes = @import("antfly_platform").atomic.Value(u64);
    chunks: Bytes = .init(0),
    nodes: Bytes = .init(0),
    replay: Bytes = .init(0),
    pool: Bytes = .init(0),
    pooled_nodes: Bytes = .init(0),
    pool_enabled: bool = false,

    pub const Snapshot = struct {
        chunks: u64 = 0,
        nodes: u64 = 0,
        replay: u64 = 0,
        pool: u64 = 0,
        pooled_nodes: u64 = 0,

        pub fn retained(self: Snapshot) u64 {
            return self.chunks +| self.replay +| self.pool +| self.nodes;
        }
    };

    pub fn snapshot(self: *const ServingWalMemory) Snapshot {
        return .{
            .chunks = self.chunks.load(.monotonic),
            .nodes = self.nodes.load(.monotonic),
            .replay = self.replay.load(.monotonic),
            .pool = self.pool.load(.monotonic),
            .pooled_nodes = self.pooled_nodes.load(.monotonic),
        };
    }
};

test {
    _ = @import("owner_slabs.zig");
    _ = @import("linked_allocation_probe.zig");
}

pub const Lifetime = @import("lifetime_memory.zig");
pub const OwnerSlabs = @import("owner_slabs.zig");
pub const LinkedAllocationProbe = @import("linked_allocation_probe.zig").Probe;

pub const Stats = struct {
    posting_blobs: u64 = 0,
    posting_roots: u64 = 0,
    posting_overlays: u64 = 0,
    posting_superseded: u64 = 0,
    probe_origins: [16]u64 = @splat(0),
    origin_missed: u64 = 0,
    probe_sizes: [3]u64 = @splat(0),
    lifetime: Lifetime.Snapshot = .{},
    ordinal_forward: u64 = 0,
    ordinal_reverse: u64 = 0,
    ordinal_limit: u64 = 0,
    ordinal_bypasses: u64 = 0,
    hot_posting: u64 = 0,
    idle_workspace: u64 = 0,
    probe_enabled: u64 = 0,
    probe_live: u64 = 0,
    probe_sampled: u64 = 0,
    probe_idle_resident: u64 = 0,

    serving_wal: ServingWalMemory.Snapshot = .{},
    memory: MemoryStats,
    slices: [slice_count]SliceStats,
    read_trim_bytes: u64 = 0,
    reclaim_requests: u64 = 0,
    reclaimed_bytes: u64 = 0,
    dense_search_admission: DenseSearchAdmissionStats = .{},
    dense_read_tasks: DenseReadTaskStats = .{},
};

pub const DenseReadTaskStats = struct {
    limit: u32 = 0,
    active: u32 = 0,
    peak_active: u32 = 0,
    denied: u64 = 0,
    physically_ordered_batches: u64 = 0,
    physically_ordered_requests: u64 = 0,
};

pub const DenseSearchAdmissionStats = struct {
    capacity_bytes: u64 = 0,
    active_bytes: u64 = 0,
    peak_active_bytes: u64 = 0,
    active_queries: u64 = 0,
    peak_active_queries: u64 = 0,
    queued_queries: u64 = 0,
    peak_queued_queries: u64 = 0,
    admissions: u64 = 0,
    waits: u64 = 0,
    cancellations: u64 = 0,
    wait_ns: u64 = 0,
};

pub const DenseSearchCancellation = admission.Cancellation;

pub const DenseSearchAdmissionLease = struct {
    queue_ns: u64 = 0,
    manager: ?*ResourceManager = null,
    bytes: u64 = 0,

    pub fn release(self: *@This()) void {
        const manager = self.manager orelse return;
        manager.releaseDenseSearchBandwidth(self.bytes);
        self.* = .{};
    }
};

const DenseSearchWaiterPayload = struct {
    queue_ns: u64 = 0,
    bytes: u64,
    enqueued_ns: u64,
};
const DenseSearchWaiters = admission.Fifo(DenseSearchWaiterPayload);
const DenseSearchWaiter = DenseSearchWaiters.Waiter;

pub const MemoryStats = struct {
    used_bytes: u64 = 0,
    peak_bytes: u64 = 0,
    soft_limit_bytes: u64 = 0,
    hard_limit_bytes: u64 = 0,
    soft_limit_events: u64 = 0,
    hard_limit_rejections: u64 = 0,
    accounting_errors: u64 = 0,
    pressure: Pressure = .normal,
};

/// Stable identity for one independently exhausted storage capacity domain.
/// The storage layer should derive this from the volume/quota namespace, not
/// from a table, shard, or repair identifier.
pub const CapacityDomainId = u128;

pub const CapacityObservation = struct {
    /// Null means the backend cannot observe capacity. Reservations are still
    /// coordinated and measured, but cannot be rejected on free-space grounds.
    available_bytes: ?u64 = null,
    capacity_bytes: ?u64 = null,
    /// Monotonic timestamp in the caller's process clock domain. Capacity
    /// freshness is process-local; durable wall-clock deadlines are translated
    /// before reaching ResourceManager.
    observed_at_ns: u64 = 0,
    /// Zero disables age checking (used by deterministic tests and backends
    /// whose observation is synchronously obtained during admission).
    valid_for_ns: u64 = 0,

    fn stale(self: @This(), now_ns: u64) bool {
        if (self.available_bytes == null or self.valid_for_ns == 0) return false;
        if (now_ns < self.observed_at_ns) return true;
        return now_ns - self.observed_at_ns > self.valid_for_ns;
    }
};

pub const CapacitySource = struct {
    const NativeCallbacks = struct { observe: @FieldType(CapacitySource, "observe") };
    const NativeBoundary = @import("named_callback.zig").Boundary(NativeCallbacks);
    callback_dispatch: @import("named_callback.zig").Dispatch = NativeBoundary.local_dispatch,

    ptr: *anyopaque,
    domain_id: CapacityDomainId,
    observe: *const fn (ptr: *anyopaque) anyerror!CapacityObservation,

    pub fn current(self: @This()) !CapacityObservation {
        return try NativeBoundary.call("observe", self.callback_dispatch, self.observe, .{self.ptr});
    }
};

pub const CapacityDomainStats = struct {
    domain_id: CapacityDomainId,
    reserved_bytes: u64 = 0,
    peak_reserved_bytes: u64 = 0,
    reservations: u64 = 0,
    denials: u64 = 0,
    growth_denials: u64 = 0,
    stale_observations: u64 = 0,
    last_available_bytes: ?u64 = null,
    last_capacity_bytes: ?u64 = null,
    last_safety_floor_bytes: u64 = 0,
    floor_shortfall_bytes: ?u64 = null,
    last_observed_at_ns: u64 = 0,
};

pub const CapacityStats = struct {
    reserved_bytes: u64 = 0,
    peak_reserved_bytes: u64 = 0,
    reservations: u64 = 0,
    denials: u64 = 0,
    growth_denials: u64 = 0,
    stale_observations: u64 = 0,
    domain_count: usize = 0,
};

const MutableCapacityDomain = struct {
    reserved_bytes: u64 = 0,
    peak_reserved_bytes: u64 = 0,
    reservations: u64 = 0,
    denials: u64 = 0,
    growth_denials: u64 = 0,
    stale_observations: u64 = 0,
    last_available_bytes: ?u64 = null,
    last_capacity_bytes: ?u64 = null,
    last_safety_floor_bytes: u64 = 0,
    last_observed_at_ns: u64 = 0,
};

pub const DenseReplayWindowBudgetOptions = struct {
    default_bytes: u64,
    max_bytes: u64,
    min_bytes: u64 = dense_replay_window_min_bytes,
    working_set_factor: u64 = 1,
};

pub const DenseReplayWindowLimits = struct {
    work_bytes: u64,
    working_set_bytes: u64,
};

pub const DenseReplayWindowResult = struct {
    finish_ns: u64 = 0,
    write_pressure_ns: u64 = 0,
    write_pressure_compactions: u64 = 0,
};

pub const DerivedBacklogLimits = struct {
    high_sequences: usize,
    resume_sequences: usize,
    throttle_window_sequences: usize,
};

pub const QueryEmbeddingPolicy = struct {
    enabled: bool,
    ttl_ns: u64,
    max_inflight: usize,
};

pub const IndexRepairActivationStats = struct {
    attempts: u64 = 0,
    overruns: u64 = 0,
    last_pause_ns: u64 = 0,
    max_pause_ns: u64 = 0,
    last_budget_ns: u64 = 0,
};

pub const DerivedRecoverableRetryStats = struct {
    total: u64 = 0,
    writer_locked: u64 = 0,
    resource_budget: u64 = 0,
    replay_document_not_visible: u64 = 0,
    artifact_repair_required: u64 = 0,
    not_found: u64 = 0,
};

const DerivedRecoverableRetryCounters = struct {
    total: @import("antfly_platform").atomic.Value(u64) = .init(0),
    writer_locked: @import("antfly_platform").atomic.Value(u64) = .init(0),
    resource_budget: @import("antfly_platform").atomic.Value(u64) = .init(0),
    replay_document_not_visible: @import("antfly_platform").atomic.Value(u64) = .init(0),
    artifact_repair_required: @import("antfly_platform").atomic.Value(u64) = .init(0),
    not_found: @import("antfly_platform").atomic.Value(u64) = .init(0),

    fn record(self: *@This(), err: anyerror) void {
        _ = self.total.fetchAdd(1, .monotonic);
        switch (err) {
            error.WriterLocked, error.WouldBlock, error.FileBusy, error.LiteRetirementBacklogExceeded => _ = self.writer_locked.fetchAdd(1, .monotonic),
            error.ResourceBudgetExceeded,
            error.CapacityUnavailable,
            error.CapacityObservationStale,
            error.PostingWalTooLarge,
            error.StorageDescriptorPressure,
            error.ProcessFdQuotaExceeded,
            error.SystemFdQuotaExceeded,
            error.PersistentDescriptorAdmissionExhausted,
            error.TextMergeBackpressureTimeout,
            error.TextMergeBackpressureUnavailable,
            error.TextMergeRuntimeShutdown,
            => _ = self.resource_budget.fetchAdd(1, .monotonic),
            error.ReplayDocumentNotVisible => _ = self.replay_document_not_visible.fetchAdd(1, .monotonic),
            error.ArtifactRepairRequired => _ = self.artifact_repair_required.fetchAdd(1, .monotonic),
            error.NotFound => _ = self.not_found.fetchAdd(1, .monotonic),
            else => {},
        }
    }

    fn snapshot(self: *const @This()) DerivedRecoverableRetryStats {
        return .{
            .total = self.total.load(.monotonic),
            .writer_locked = self.writer_locked.load(.monotonic),
            .resource_budget = self.resource_budget.load(.monotonic),
            .replay_document_not_visible = self.replay_document_not_visible.load(.monotonic),
            .artifact_repair_required = self.artifact_repair_required.load(.monotonic),
            .not_found = self.not_found.load(.monotonic),
        };
    }
};

const MutableSlice = struct {
    budget: Budget = .{},
    policy: Policy = .{},
    used_bytes: u64 = 0,
    peak_bytes: u64 = 0,
    soft_limit_events: u64 = 0,
    hard_limit_rejections: u64 = 0,
    oversized_single_grants: u64 = 0,
};

fn replayEscalationEnvU64(name: [:0]const u8, default: u64) u64 {
    const raw_z = if (builtin.link_libc) std.c.getenv(name) else null;
    const raw = std.mem.span(raw_z orelse return default);
    if (raw.len == 0) return default;
    return std.fmt.parseUnsigned(u64, raw, 10) catch default;
}

// catch_up_policy.RecoverableRetryBackoff's delay doubles from 10ms and caps
// at 250ms after the 6th attempt (10+20+40+80+160+250 = 560ms), so every
// retry after that adds a flat 250ms. 1200 retries is therefore about
// 560ms + 1194 * 250ms =~ 299s, five minutes. Ordinary replay-visibility lag
// between a primary-store commit and the derived journal record landing is
// sub-second to low seconds even under heavy write pressure; a document
// still missing after five full minutes of continuous retrying is not a
// transient commit-ordering race, it is a document that is never going to
// gain content (issue #938's `_edges`-only shape, or another producer like
// #928's never-written chunk). Minutes, not seconds, so a slow but honest
// catch-up window is never mistaken for one of these.
const replay_document_not_visible_default_max_retries: u64 = 1200;

fn replayDocumentNotVisibleMaxRetries() u32 {
    const configured = replayEscalationEnvU64(
        "ANTFLY_REPLAY_DOCUMENT_NOT_VISIBLE_MAX_RETRIES",
        replay_document_not_visible_default_max_retries,
    );
    return @intCast(@min(configured, std.math.maxInt(u32)));
}

/// One index's replay-visibility tracking: how many consecutive times its
/// current stuck window has retried, and how many documents it has ever
/// given up on entirely.
const ReplayWindowState = struct {
    sequence: u64 = 0,
    consecutive_failures: u32 = 0,
    /// Cumulative documents this index has given up on across every window
    /// that has ever escalated. Never reset by recordSuccess -- this is the
    /// operator-visible "documents given up on" count, not a liveness signal.
    skipped_total: u64 = 0,
};

/// One index's cumulative replay-document-not-visible skip count, summed
/// across every owner that has an index of this name, as returned by
/// `snapshotSkipped` for /metrics. The caller owns `index_name`.
pub const IndexReplayDocumentNotVisibleSkipped = struct {
    index_name: []u8,
    count: u64,
};

/// Opaque per-owner identity for ReplayNotVisibleTracker: distinguishes two
/// storage owners (table/shard replicas, each with its own DB-lifetime
/// IndexManager) that happen to have same-named indexes -- the default
/// `full_text_index_v0` is the common case -- or that happen to be at the
/// same replay sequence by coincidence. PR #957 review: without this, the
/// tracker (keyed only by index name) let two such owners alternately reset
/// or combine each other's retry counts, so neither ever escalated.
///
/// Callers pass `replayOwnerIdFromPtr` on their IndexManager (or another
/// pointer stable for exactly that owner's lifetime). The identity is only
/// ever compared for equality within one process's lifetime, never
/// persisted or compared across restarts.
pub const ReplayOwnerId = usize;

pub fn replayOwnerIdFromPtr(ptr: anytype) ReplayOwnerId {
    return @intFromPtr(ptr);
}

/// Bounds how long the derived full-text/algebraic/dense/sparse replay
/// workers retry `error.ReplayDocumentNotVisible` for the same replay
/// window, tracked independently per (owner, index), before giving up on
/// the still-missing documents there and letting the window advance
/// without them.
///
/// Without this, a document that will never gain visible content wedges the
/// worker -- and anything waiting on it to drain, such as Lite's
/// run_until_idle() -- forever. Issue #938 is one concrete trigger (a
/// document whose only content was `_edges` was reconstructed by the replay
/// window as a synthetic full-text candidate with no primary row to find);
/// this is the backstop for that whole class of bug, not a fix for one shape
/// of document. This ResourceManager, and therefore this tracker, is shared
/// process-wide across every storage owner, so tracking must be keyed by
/// (owner, index name), not index name alone -- see ReplayOwnerId.
pub const ReplayNotVisibleTracker = struct {
    mutex: std.atomic.Mutex = .unlocked,
    owners: std.AutoHashMapUnmanaged(ReplayOwnerId, std.StringHashMapUnmanaged(ReplayWindowState)) = .empty,

    fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        lockAtomic(&self.mutex);
        var owner_it = self.owners.valueIterator();
        while (owner_it.next()) |windows| freeWindows(alloc, windows);
        self.owners.deinit(alloc);
        self.owners = .empty;
        self.mutex.unlock();
    }

    fn freeWindows(alloc: std.mem.Allocator, windows: *std.StringHashMapUnmanaged(ReplayWindowState)) void {
        var key_it = windows.keyIterator();
        while (key_it.next()) |key_ptr| alloc.free(@constCast(key_ptr.*));
        windows.deinit(alloc);
    }

    fn getOrPutLocked(self: *@This(), alloc: std.mem.Allocator, owner: ReplayOwnerId, index_name: []const u8) ?*ReplayWindowState {
        const owner_gop = self.owners.getOrPut(alloc, owner) catch return null;
        if (!owner_gop.found_existing) owner_gop.value_ptr.* = .empty;
        const gop = owner_gop.value_ptr.getOrPut(alloc, index_name) catch return null;
        if (!gop.found_existing) {
            gop.key_ptr.* = alloc.dupe(u8, index_name) catch {
                _ = owner_gop.value_ptr.remove(index_name);
                return null;
            };
            gop.value_ptr.* = .{};
        }
        return gop.value_ptr;
    }

    /// Records one more failed attempt at `owner`'s `index_name` replay
    /// window ending at `sequence` and reports whether that (owner, index)
    /// pair has now retried more than `max_retries` times in a row without
    /// making progress. A different window on the SAME (owner, index) pair
    /// (a new sequence) resets that pair's count; a different owner or a
    /// different index name is tracked entirely independently, even if the
    /// index name or the sequence number happens to coincide.
    fn recordFailure(self: *@This(), alloc: std.mem.Allocator, owner: ReplayOwnerId, index_name: []const u8, sequence: u64, max_retries: u32) bool {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const state = self.getOrPutLocked(alloc, owner, index_name) orelse return false;
        if (state.sequence != sequence) {
            state.sequence = sequence;
            state.consecutive_failures = 0;
        }
        state.consecutive_failures +|= 1;
        return state.consecutive_failures > max_retries;
    }

    /// Clears the tracked window once it makes progress, so a later stall on
    /// the same (owner, index, sequence) is not mistaken for a continuation
    /// of an already-escalated stall. The cumulative skipped_total is
    /// untouched.
    fn recordSuccess(self: *@This(), owner: ReplayOwnerId, index_name: []const u8, sequence: u64) void {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const windows = self.owners.getPtr(owner) orelse return;
        const state = windows.getPtr(index_name) orelse return;
        if (state.sequence == sequence) state.consecutive_failures = 0;
    }

    /// Records that one document in `owner`'s `index_name` was given up on
    /// (its content will never arrive) rather than indexed, for operator
    /// visibility through index status and /metrics.
    fn recordSkipped(self: *@This(), alloc: std.mem.Allocator, owner: ReplayOwnerId, index_name: []const u8) void {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const state = self.getOrPutLocked(alloc, owner, index_name) orelse return;
        state.skipped_total +|= 1;
    }

    fn skippedTotal(self: *@This(), owner: ReplayOwnerId, index_name: []const u8) u64 {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const windows = self.owners.getPtr(owner) orelse return 0;
        const state = windows.getPtr(index_name) orelse return 0;
        return state.skipped_total;
    }

    fn skippedTotalAll(self: *@This()) u64 {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        var total: u64 = 0;
        var owner_it = self.owners.valueIterator();
        while (owner_it.next()) |windows| {
            var it = windows.valueIterator();
            while (it.next()) |state| total +|= state.skipped_total;
        }
        return total;
    }

    /// Snapshots skipped counts summed by index name across every owner.
    /// Owner identity is not a meaningful /metrics label -- there can be
    /// many owners, and ReplayOwnerId is not stable across restarts -- so
    /// this aggregates by index name, matching what operators scanning
    /// /metrics for "is this index losing documents" actually want. The
    /// caller frees each entry's `index_name` and the returned slice.
    fn snapshotSkipped(self: *@This(), alloc: std.mem.Allocator) ![]IndexReplayDocumentNotVisibleSkipped {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        var totals = std.StringHashMapUnmanaged(u64).empty;
        defer totals.deinit(alloc);
        var owner_it = self.owners.valueIterator();
        while (owner_it.next()) |windows| {
            var it = windows.iterator();
            while (it.next()) |entry| {
                if (entry.value_ptr.skipped_total == 0) continue;
                const gop = try totals.getOrPut(alloc, entry.key_ptr.*);
                if (!gop.found_existing) gop.value_ptr.* = 0;
                gop.value_ptr.* +|= entry.value_ptr.skipped_total;
            }
        }
        // The final size is known: reserve the output before copying names,
        // then transfer each allocation directly into an initialized entry.
        const out = try alloc.alloc(IndexReplayDocumentNotVisibleSkipped, totals.count());
        var initialized: usize = 0;
        errdefer {
            for (out[0..initialized]) |item| alloc.free(item.index_name);
            alloc.free(out);
        }
        var totals_it = totals.iterator();
        while (totals_it.next()) |entry| {
            out[initialized] = .{
                .index_name = try alloc.dupe(u8, entry.key_ptr.*),
                .count = entry.value_ptr.*,
            };
            initialized += 1;
        }
        return out;
    }

    /// Removes every tracked window for `owner` (called when its
    /// IndexManager/DB closes), so the tracker cannot grow without bound
    /// across DB/table open-close churn, and so a later owner reusing the
    /// same ReplayOwnerId (e.g. a pointer address reused by the allocator)
    /// never inherits a closed owner's retry or skip history.
    fn removeOwner(self: *@This(), alloc: std.mem.Allocator, owner: ReplayOwnerId) void {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        var removed = self.owners.fetchRemove(owner) orelse return;
        freeWindows(alloc, &removed.value);
    }
};

const MutableMemory = struct {
    budget: Budget = .{},
    used_bytes: u64 = 0,
    peak_bytes: u64 = 0,
    soft_limit_events: u64 = 0,
    hard_limit_rejections: u64 = 0,
    accounting_errors: u64 = 0,
};

const ReservationIdentity = struct {
    slice: Slice,
    bytes: u64,
    host_charge: bool,
};

const BatchReservationIdentity = struct {
    amounts: [slice_count]u64,
    host_charge_bytes: u64,
};

const ObserverIdentity = struct {
    current: u64,
    host_current: u64 = 0,
};

const ObserverKey = struct {
    slice: Slice,
    identity: usize,
};

/// A cache-owned, synchronous shrink callback. ResourceManager never invokes
/// it while holding either the accounting or reclaimer mutex. Unregistration
/// retires the stable slot and waits for its callback leases to drain, so an
/// owner can destroy its callback context immediately after unregister returns.
pub const ReclaimerFn = *const fn (context: *anyopaque, target_bytes: u64) u64;

// A pressure episode can begin without a write, and can overlap the
// post-ingest pass. Each pass needs a stable, independent access cutoff.
pub const ReadTrimPass = struct {
    id: u64,
    kind: enum { post_ingest, pressure } = .post_ingest,
};

const ReadTrimFn = *const fn (context: *anyopaque, target_bytes: u64, pass: ReadTrimPass) u64;

const ReclaimerSlot = struct {
    identity: u64 = 0,
    slice: Slice = .hbc_node_metadata_cache,
    context: ?*anyopaque = null,
    reclaim: ?ReclaimerFn = null,
    trim: ?ReclaimerFn = null,
    trim_during_reads: ?ReadTrimFn = null,
    weight: u32 = 1,
    in_flight: u32 = 0,
    retiring: bool = false,
};

const ReclaimerInvocation = struct {
    slot_index: usize,
    identity: u64,
    context: *anyopaque,
    reclaim: ReclaimerFn,
    trim: ?ReclaimerFn,
    trim_during_reads: ?ReadTrimFn,
    weight: u32,
};

pub const ReclaimerOptions = struct {
    weight: u32 = 1,
    /// Use a bounded, lease-preserving policy for voluntary idle work.
    /// A short positive result permits another turn after checking demand.
    trim: ?ReclaimerFn = null,
    trim_during_reads: ?ReadTrimFn = null,
};

test "dense aggregate resource manager bounds callers and helpers together" {
    var manager = ResourceManager.init(.{ .dense_read_extra_task_limit = 4 });
    defer manager.deinit(std.testing.allocator);
    manager.dense_aggregate_admission = true;
    manager.dense_driver_admission.capacity = 2;
    var caller = try manager.dense_driver_admission.acquire(null, null);
    defer caller.release();
    try std.testing.expect(manager.tryAcquireDenseReadTask());
    try std.testing.expect(!manager.tryAcquireDenseReadTask());
    try std.testing.expectEqual(@as(u32, 1), manager.denseReadTaskStats().active);
    manager.releaseDenseReadTask();
    try std.testing.expect(manager.tryAcquireDenseReadTask());
    manager.releaseDenseReadTask();
    caller.release();
    manager.dense_driver_admission.assertIdle();
}

/// Shared across all indexes on this manager. These are concurrent work
/// slots, not a count of kernel requests (mmap and read-ahead can fan out).
/// Never hold a read slot while joining helpers or waiting on publication.
/// A dedicated builder slot cannot consume a replay or query reservation.
pub const StorageIo = struct {
    pub const Class = enum { interactive, replay, checkpoint };
    pub threadlocal var current: Class = .interactive;

    // Scoped to a synchronous search arm. Helpers copy the descriptor
    // and join before the request owner returns. Never invoke a fallible
    // publication checkpoint or task-local callback from a queue waiter.
    pub const Request = struct {
        cancel: ?DenseSearchCancellation = null,
        deadline_ns: ?u64 = null,

        pub fn fromSearch(req: anytype) Request {
            var result = Request{ .deadline_ns = req.execution_deadline_ns };
            if (req.cancellation) |token| {
                if (token.ptr) |ptr| if (token.is_cancelled_fn) |probe| {
                    result.cancel = .{ .ptr = ptr, .is_cancelled = probe };
                };
            }
            return result;
        }

        pub fn forHydration(req: anytype) Request {
            var result = fromSearch(req);
            if (result.cancel == null) result.cancel = request.cancel;
            if (request.deadline_ns) |outer| result.deadline_ns = @min(outer, result.deadline_ns orelse outer);
            return result;
        }

        fn expired(raw: *const anyopaque) bool {
            const req: *const Request = @ptrCast(@alignCast(raw));
            if (req.deadline_ns) |deadline| if (platform_time.monotonicNs() >= deadline) return true;
            return if (req.cancel) |token| token.is_cancelled(token.ptr) else false;
        }
    };
    pub threadlocal var request: Request = .{};
    const Queue = admission.Fifo(u64);
    const Lane = struct {
        queue: Queue = .{},
        queued: u32 = 0,
        active: u32 = 0,
        waits: u64 = 0,
        wait_ns: u64 = 0,
    };
    pub const Lease = struct {
        owner: ?*StorageIo = null,
        class: Class = .interactive,
        pub fn release(self: *@This()) void {
            const owner = self.owner orelse return;
            self.owner = null;
            lockAtomic(&owner.mutex);
            defer owner.mutex.unlock();
            const lane = &owner.lanes[@backingInt(self.class)];
            std.debug.assert(lane.active != 0);
            lane.active -= 1;
            owner.dispatch();
        }
    };
    enabled: bool = false,
    mutex: std.atomic.Mutex = .unlocked,
    lanes: [3]Lane = .{ .{}, .{}, .{} },

    // Advisory only. The text and LSM planners may hold their own
    // admission locks, so they must never queue behind a device permit.
    // Count only actual waiting reads, never a checkpoint waiting on itself.
    waiting_reads: std.atomic.Value(u32) = .init(0),
    reported_replay_pressure: bool = false,
    query_scoped_helpers: bool = false,
    next_query_report_ns: u64 = 0,
    pace_cold_replay: bool = false,
    next_pace_report_ns: @import("antfly_platform").atomic.Value(u64) = .init(0),

    pub fn readPressure(self: *const StorageIo) bool {
        return self.enabled and self.waiting_reads.load(.monotonic) != 0;
    }

    fn limit(self: *StorageIo, class: Class) u32 {
        const queries = &self.lanes[@backingInt(Class.interactive)];
        return switch (class) {
            .interactive => 6,
            .replay => if (queries.active != 0 or queries.queued != 0) 1 else 3,
            .checkpoint => 1,
        };
    }

    // A replay batch already has one guaranteed participant (the caller).
    // Optional workers must never occupy the shared helper pool while queued
    // behind it. The snapshot bounds dispatch; recheck before each claim.
    fn replayParallelism(self: *StorageIo, query_active: bool) usize {
        if (!self.enabled) return std.math.maxInt(usize);
        if (!self.mutex.tryLock()) return 1;
        const lane = &self.lanes[@backingInt(Class.replay)];
        const capacity = self.limit(.replay);
        const available = if (lane.queued != 0) 1 else @max(1, capacity -| lane.active);
        const report = capacity == 1 and !self.reported_replay_pressure;
        if (report) self.reported_replay_pressure = true;
        // The physical queue may be empty while a reader scores one leaf
        // before requesting the next. Suppress only speculative fan-out.
        // No lease spans the query and the replay caller retains its lane.
        const suppress = query_active and available > 1;
        const now = if (suppress) platform_time.monotonicNs() else 0;
        const observe = suppress and now >= self.next_query_report_ns;
        if (observe) self.next_query_report_ns = now +| std.time.ns_per_s;
        self.mutex.unlock();
        if (observe and !builtin.is_test)
            std.log.info("dense replay helpers query_gap_limit=1 available={} at_ns={}", .{ available, now });
        if (suppress) return 1;
        // One observation per resource manager, outside the admission lock.
        if (report and !builtin.is_test)
            std.log.info("dense replay helpers foreground_limit=1 at_ns={}", .{platform_time.monotonicNs()});
        return available;
    }

    fn tryReplayHelper(self: *StorageIo, query_active: bool) ?Lease {
        if (!self.enabled) return .{};
        if (query_active) return null;
        if (!self.mutex.tryLock()) return null;
        defer self.mutex.unlock();
        const lane = &self.lanes[@backingInt(Class.replay)];
        const capacity = self.limit(.replay);
        if (capacity <= 1 or lane.queued != 0 or lane.active >= capacity) return null;
        lane.active += 1;
        return .{ .owner = self, .class = .replay };
    }

    // A release in one lane can change admission in another. Dispatch
    // foreground first, then always leave at least one lane for replay.
    fn dispatch(self: *StorageIo) void {
        inline for (.{ Class.interactive, Class.replay, Class.checkpoint }) |class| {
            const lane = &self.lanes[@backingInt(class)];
            while (lane.active < self.limit(class)) {
                const waiter = lane.queue.pop() orelse break;
                lane.queued -= 1;
                if (class != .checkpoint) _ = self.waiting_reads.fetchSub(1, .monotonic);
                lane.active += 1;
                lane.wait_ns +|= platform_time.monotonicNs() -| waiter.payload;
                waiter.handoff.publish();
            }
        }
    }

    fn acquire(self: *StorageIo, class: Class, io: ?std.Io, stop: ?DenseSearchCancellation) error{Canceled}!Lease {
        if (!self.enabled) return .{};
        if (stop) |token| if (token.is_cancelled(token.ptr)) return error.Canceled;
        const lane = &self.lanes[@backingInt(class)];
        lockAtomic(&self.mutex);
        if (lane.queue.head == null and lane.active < self.limit(class)) {
            lane.active += 1;
            self.mutex.unlock();
        } else {
            var waiter: Queue.Waiter = .{ .payload = platform_time.monotonicNs(), .handoff = .{ .io = io } };
            lane.queue.enqueue(&waiter);
            lane.queued += 1;
            if (class != .checkpoint) _ = self.waiting_reads.fetchAdd(1, .monotonic);
            lane.waits +|= 1;
            self.mutex.unlock();
            waiter.handoff.wait(stop) catch {
                lockAtomic(&self.mutex);
                defer self.mutex.unlock();
                if (waiter.handoff.isAdmitted()) {
                    lane.active -= 1;
                } else {
                    const removed = lane.queue.remove(&waiter);
                    std.debug.assert(removed);
                    lane.queued -= 1;
                    if (class != .checkpoint) _ = self.waiting_reads.fetchSub(1, .monotonic);
                }
                self.dispatch();
                return error.Canceled;
            };
        }
        return .{ .owner = self, .class = class };
    }

    pub fn acquireFor(manager: ?*ResourceManager, class: Class, io: ?std.Io) error{Canceled}!Lease {
        return acquireControlled(manager, class, io, request);
    }

    /// A memory hit does not occupy an I/O slot, but must still honor
    /// the interactive request's cancellation and deadline.
    pub fn checkCurrent() error{Canceled}!void {
        if (current == .interactive and Request.expired(&request)) return error.Canceled;
    }

    pub fn acquireControlled(manager: ?*ResourceManager, class: Class, io: ?std.Io, control: Request) error{Canceled}!Lease {
        // Cold ordinal reads use this boundary once per batch. Keep the
        // same request checks as cache hits even without a device queue.
        if (manager == null or !manager.?.storage_io.enabled) {
            if (class == .interactive and Request.expired(&control)) return error.Canceled;
            return .{};
        }
        const m = manager.?;
        if (class == .interactive and (control.cancel != null or control.deadline_ns != null)) {
            var lease = try m.storage_io.acquire(class, io, .{ .ptr = &control, .is_cancelled = Request.expired });
            // The handoff and cancellation can race. Return a granted
            // permit exactly once before reporting a late cancellation.
            if (Request.expired(&control)) {
                lease.release();
                return error.Canceled;
            }
            return lease;
        }
        if (class == .checkpoint) return acquireCheckpoint(m, io, null);
        return m.storage_io.acquire(class, io, null);
    }

    /// A single index can retire while another index still owns the
    /// checkpoint lane. Its stop flag lives until the builder has joined.
    pub fn acquireCheckpoint(manager: ?*ResourceManager, io: ?std.Io, local_stop: ?*const std.atomic.Value(bool)) error{Canceled}!Lease {
        const m = manager orelse return .{};
        if (!m.storage_io.enabled) return .{};
        const Stop = struct {
            manager: *const ResourceManager,
            local: ?*const std.atomic.Value(bool),

            fn stopping(raw: *const anyopaque) bool {
                const control: *const @This() = @ptrCast(@alignCast(raw));
                if (control.local) |stop| if (stop.load(.acquire)) return true;
                return control.manager.physical_maintenance_stopping.load(.acquire);
            }
        };
        const control = Stop{ .manager = m, .local = local_stop };
        var lease = try m.storage_io.acquire(.checkpoint, io, .{ .ptr = &control, .is_cancelled = Stop.stopping });
        // Admission can race the stop request. Relinquish the grant before
        // returning so the next queued builder can proceed immediately.
        if (Stop.stopping(&control)) {
            lease.release();
            return error.Canceled;
        }
        return lease;
    }

    pub fn ingestDelayNs(self: *const StorageIo) u64 {
        if (!self.enabled) return 0;
        // The caller already observed derived backlog above its watermark.
        // A single replay worker can saturate storage without ever queuing
        // behind another replay. Count queued searches too, excluding builders.
        // This hint must not contend with the permit dispatch lock.
        const queued = self.waiting_reads.load(.monotonic);
        return @as(u64, @min(10, 1 +| queued)) * std.time.ns_per_ms;
    }
};

test "storage io reservations pace backlogged ingestion for queued searches without replay waiters" {
    var budget: StorageIo = .{ .enabled = true };
    var held: [6]StorageIo.Lease = undefined;
    for (&held) |*lease| lease.* = try budget.acquire(.interactive, null, null);
    defer for (&held) |*lease| lease.release();

    // The cancellation hook runs after enqueue without the scheduling mutex.
    // Observe pressure while the seventh search is actually waiting, then
    // withdraw it without requiring a timer or a second replay worker.
    const Probe = struct {
        budget: *StorageIo,
        sampled: u64 = 0,
        enqueuing: bool = true,
        fn stop(raw: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            if (self.enqueuing) {
                self.enqueuing = false;
                return false;
            }
            self.sampled = self.budget.ingestDelayNs();
            return true;
        }
    };
    var probe = Probe{ .budget = &budget };
    try std.testing.expectEqual(std.time.ns_per_ms, budget.ingestDelayNs());
    try std.testing.expectError(error.Canceled, budget.acquire(.interactive, std.testing.io, .{ .ptr = &probe, .is_cancelled = Probe.stop }));
    try std.testing.expectEqual(2 * std.time.ns_per_ms, probe.sampled);
    try std.testing.expectEqual(std.time.ns_per_ms, budget.ingestDelayNs());
    try std.testing.expect(!budget.readPressure());
}

test "storage io reservations honor interactive deadlines without device queues" {
    var manager = ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    manager.storage_io.enabled = false;
    const saved = StorageIo.request;
    defer StorageIo.request = saved;
    StorageIo.request = .{ .deadline_ns = 0 };
    try std.testing.expectError(error.Canceled, StorageIo.acquireFor(&manager, .interactive, null));
    try std.testing.expectError(error.Canceled, StorageIo.acquireFor(null, .interactive, null));
    var replay = try StorageIo.acquireFor(&manager, .replay, null);
    replay.release();
}

test "storage io reservations cancel queued search and return racing permits" {
    var manager = ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    manager.storage_io.enabled = true;
    const Probe = struct {
        calls: usize = 0,
        fn stop(raw: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.calls += 1;
            return self.calls >= 2;
        }
    };
    var probe = Probe{};
    const control = StorageIo.Request{ .cancel = .{ .ptr = &probe, .is_cancelled = Probe.stop } };
    try std.testing.expectError(error.Canceled, StorageIo.acquireControlled(&manager, .interactive, null, .{ .deadline_ns = 0 }));
    try std.testing.expectError(error.Canceled, StorageIo.acquireControlled(&manager, .interactive, null, control));
    const lane = &manager.storage_io.lanes[@backingInt(StorageIo.Class.interactive)];
    try std.testing.expectEqual(0, lane.active);
    var held: [6]StorageIo.Lease = undefined;
    for (&held) |*lease| lease.* = try StorageIo.acquireControlled(&manager, .interactive, null, .{});
    defer for (&held) |*lease| lease.release();
    // A fanout worker has no inherited search scope. Its statement
    // cancellation must remove the waiter while all slots are still held.
    const Token = struct {
        ptr: ?*const anyopaque,
        is_cancelled_fn: ?*const fn (*const anyopaque) bool,
    };
    const hydration = StorageIo.Request.forHydration(.{
        .execution_deadline_ns = null,
        .cancellation = @as(?Token, .{ .ptr = &probe, .is_cancelled_fn = Probe.stop }),
    });
    try std.testing.expect(hydration.cancel != null);
    probe.calls = 0;
    try std.testing.expectError(error.Canceled, StorageIo.acquireControlled(&manager, .interactive, std.testing.io, hydration));
    try std.testing.expectEqual(0, lane.queued);
    try std.testing.expectEqual(6, lane.active);
    try std.testing.expect(!manager.storage_io.readPressure());
    var replay = try StorageIo.acquireControlled(&manager, .replay, null, control);
    replay.release();
}

test "storage io reservations preserve replay and interactive progress under checkpoint pressure" {
    var io: StorageIo = .{};
    var off = try io.acquire(.interactive, null, null);
    try std.testing.expect(off.owner == null);
    off.release();
    io.enabled = true;
    var cp = try io.acquire(.checkpoint, null, null);
    defer cp.release();
    try std.testing.expectEqual(3, io.limit(.replay));
    var readers: [6]StorageIo.Lease = undefined;
    for (&readers) |*r| r.* = try io.acquire(.interactive, null, null);
    try std.testing.expectEqual(1, io.limit(.replay));
    var replay = try io.acquire(.replay, null, null);
    defer replay.release();
    const Probe = struct {
        calls: usize = 0,
        fn cancel(raw: *const anyopaque) bool {
            const probe: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            probe.calls += 1;
            return probe.calls == 2;
        }
    };
    var probe = Probe{};
    try std.testing.expectError(error.Canceled, io.acquire(.replay, std.testing.io, .{ .ptr = &probe, .is_cancelled = Probe.cancel }));
    try std.testing.expectEqual(2, probe.calls);
    try std.testing.expectEqual(0, io.lanes[@backingInt(StorageIo.Class.replay)].queued);
    const Job = struct {
        budget: *StorageIo,
        done: std.Io.Event = .unset,
        fn run(job: *@This()) void {
            var lease = job.budget.acquire(.replay, std.testing.io, null) catch unreachable;
            defer lease.release();
            job.done.set(std.testing.io);
        }
    };
    var job: Job = .{ .budget = &io };
    const thread = try std.Thread.spawn(.{}, Job.run, .{&job});
    defer {
        replay.release();
        thread.join();
    }
    const start = platform_time.monotonicNs();
    while (io.ingestDelayNs() == std.time.ns_per_ms) {
        if (platform_time.monotonicNs() -| start > 2 * std.time.ns_per_s) return error.MissingReplayWaiter;
        platform_time.yieldBriefly();
    }
    try std.testing.expect(io.readPressure());
    // Releasing foreground demand must wake the queued replay reader
    // without first draining the active replay or checkpoint.
    for (&readers) |*r| r.release();
    try job.done.waitTimeout(std.testing.io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(2) } });
    try std.testing.expectEqual(3, io.limit(.replay));
    var next = try io.acquire(.replay, null, null);
    next.release();
    try std.testing.expectEqual(std.time.ns_per_ms, io.ingestDelayNs());
    try std.testing.expect(!io.readPressure());
}

pub const ResourceManager = struct {
    serving_wal: ServingWalMemory = .{},
    trace_budgeted: bool = false,
    requested: [slice_count]@import("antfly_platform").atomic.Value(u64) = @splat(.init(0)),
    lifetimes: Lifetime.Ledger = .{},
    ordinal_maps: @import("ordinal_map_budget.zig").Budget = .{},
    // Scheduling hint only. Includes finished builders until handoff or
    // cancellation. Never consulted for visibility or WAL coverage.
    dense_checkpoint_builders: @import("antfly_platform").atomic.Value(u64) = .init(0),
    dense_checkpoint_ready: @import("maintenance_signal.zig").Signal = .{},
    mutex: std.atomic.Mutex = .unlocked,
    reclaimer_mutex: std.atomic.Mutex = .unlocked,
    // Slots are never compacted while the manager is live: an invocation can
    // safely retain its index while its callback runs without holding the
    // registry mutex. Empty slots are reused, and the list grows on the
    // registration path instead of imposing a process-wide index-count cap.
    reclaimers: std.ArrayListUnmanaged(ReclaimerSlot) = .empty,
    next_reclaimer_identity: u64 = 1,
    reclaimer_cursor: usize = 0,
    reclaim_requests: @import("antfly_platform").atomic.Value(u64) = .init(0),
    reclaimed_bytes: @import("antfly_platform").atomic.Value(u64) = .init(0),
    hbc_benefit_sample_counter: @import("antfly_platform").atomic.Value(u64) = .init(0),
    hbc_cache_benefit: [@typeInfo(HbcCacheClass).@"enum".field_names.len]HbcCacheBenefitState = @splat(HbcCacheBenefitState{}),
    pressure_change: PressureChange = .{},
    memory: MutableMemory,
    // A deterministic owner can supply its awake clock before admitting
    // work. Keep the origin of each quiet deadline and its checks identical.
    quiet_window_io: ?std.Io = null,
    latency_sensitive_derived_replay_sessions: @import("antfly_platform").atomic.Value(u64) = .init(0),
    latency_sensitive_derived_replay_quiet_until_ns: @import("antfly_platform").atomic.Value(u64) = .init(0),
    /// Permanent owner teardown. Optional physical staging can abandon its
    /// unpublished output while WAL flushes and manifest installation drain.
    physical_maintenance_stopping: std.atomic.Value(bool) = .init(false),

    // The upper bit records overlap until the last caller takes a
    // fresh clock sample. Zero still means idle to all observers.
    foreground_query_sessions: @import("antfly_platform").atomic.Value(u64) = .init(0),
    foreground_query_quiet_until_ns: @import("antfly_platform").atomic.Value(u64) = .init(0),
    foreground_write_sessions: @import("antfly_platform").atomic.Value(u64) = .init(0),
    foreground_write_quiet_until_ns: @import("antfly_platform").atomic.Value(u64) = .init(0),
    dense_search_admission_mutex: std.atomic.Mutex = .unlocked,
    dense_search_bandwidth_capacity_bytes: u64 = 0,
    dense_search_active_bytes: u64 = 0,
    dense_search_peak_active_bytes: u64 = 0,
    dense_search_active_queries: u64 = 0,
    dense_search_peak_active_queries: u64 = 0,
    dense_search_waiters: DenseSearchWaiters = .{},
    // All writers hold dense_search_admission_mutex. Pinned scans can
    // sample contention without taking that mutex at every leaf.
    dense_search_queued_queries: @import("antfly_platform").atomic.Value(u64) = .init(0),
    dense_search_peak_queued_queries: u64 = 0,
    dense_search_admissions: u64 = 0,
    dense_search_waits: u64 = 0,
    dense_search_cancellations: u64 = 0,
    dense_search_wait_ns: u64 = 0,
    dense_read_extra_task_limit: u32 = 0,
    dense_rerank_admission: DenseWorkAdmission.Queue = .{},
    dense_driver_admission: DenseWorkAdmission.Queue = .{},
    dense_aggregate_admission: bool = false,
    dense_scan_rotation: bool = false,
    post_ingest_reclaim: bool = true,
    drain_idle_scratch: bool = false,
    post_replay_reclaim: bool = false,
    replay_trim_epoch: @import("antfly_platform").atomic.Value(u64) = .init(0),
    post_ingest_read_trim: bool = false,
    read_trim_epoch: u64 = 0,
    read_trim_left: u64 = 0,
    read_trim_misses: u8 = 0,
    read_trim_bytes: @import("antfly_platform").atomic.Value(u64) = .init(0),
    file_pressure: bool = false,
    file_monitor: Lifetime.Monitor = .{},
    file_lock: std.atomic.Mutex = .unlocked,
    rss_trim: bool = false,
    rss_next_ns: u64 = 0,
    rss_episode_ns: u64 = 0,
    rss_left: u64 = 0,
    rss_armed: bool = true,
    rss_misses: u8 = 0,
    trim_lock: std.atomic.Mutex = .unlocked,
    trimmed_write_epoch: @import("antfly_platform").atomic.Value(u64) = .init(0),
    trim_resume_ns: @import("antfly_platform").atomic.Value(u64) = .init(0),
    dense_timed_scan_rotation: bool = false,
    dense_scan_windows: bool = false,
    dense_phase_admission: bool = false,
    dense_adjacent_leaf_reads: bool = false,
    dense_scan_prediction: bool = false,
    dense_count_rerank_bounds: bool = false,
    dense_compact_rerank_sort: bool = false,
    dense_skip_stable_overflow: bool = false,
    // Only the isolated checkpoint fixture opts in.
    dense_refine_mask: bool = false,
    dense_fused_no_copy: bool = false,
    dense_angular_bounds: bool = false,
    dense_quantized_routing: bool = false,
    dense_centered_routing: bool = false,
    dense_subgroup_count: u8 = 0,
    dense_global_subgroup_routing: bool = false,
    dense_compact_subgroup_routing: bool = false,
    dense_certified_subgroups: bool = false,
    storage_io: StorageIo = .{},
    dense_checkpoint_during_capture: bool = false,
    dense_replay_headroom: bool = false,
    dense_checkpoint_yield: bool = false,
    dense_replay_slices: bool = false,
    dense_batch_row_repack: bool = false,
    dense_ingest_row_repack: bool = false,
    dense_inherit_delta_scans: bool = false,
    dense_reuse_delta_prefix: bool = false,
    dense_delta_metadata_ranges: bool = false,
    dense_cache_wal_nodes: bool = false,
    dense_node_patch_budget: bool = false,
    dense_patch_window: bool = false,
    dense_scan_edges: bool = false,
    dense_lease_batch_metadata: bool = false,
    dense_repack_cache: bool = false,
    dense_directory_cache: bool = false,
    dense_stage_hot_rows: bool = false,
    dense_batch_scalar_metadata: bool = false,
    dense_trim_row_delta: bool = false,
    dense_trim_row_wal: bool = false,
    dense_pack_row_wal: bool = false,
    dense_idle_row_gc: bool = false,
    dense_defer_age_repack: bool = false,
    dense_adaptive_row_idle: bool = false,
    dense_deferred_source_capture: bool = false,
    dense_reused_delete_vectors: bool = false,
    dense_stable_posting_origins: bool = false,
    dense_posting_row_deltas: bool = false,
    dense_row_split_reuse: bool = false,
    dense_exact_cache_enabled: bool = false,
    dense_projection_pages_enabled: bool = false,
    dense_projection_borrow_enabled: bool = false,
    dense_projection_trace_enabled: bool = false,
    dense_grouped_fallbacks: bool = false,
    dense_physical_rerank_order: bool = false,
    dense_member_bindings: bool = true,
    dense_query_snapshot: bool = false,
    dense_append_snapshot: bool = false,
    conservative_exact: bool = false,
    adaptive_rerank: bool = false,
    small_filter_exact: bool = false,
    io_aware_exact: bool = false,
    exact_locality: bool = false,
    coordinate_exact: bool = false,
    exact_hints: @import("exact_io.zig").Hints = .{},
    exact_meter: @import("exact_io.zig").Meter = .{},
    hybrid_query_snapshot: bool = false,
    dense_scoped_query_snapshot: bool = true,
    dense_snapshot_ordinal_ranges: bool = true,
    dense_snapshot_ordinal_windows: bool = builtin.os.tag == .linux,
    ordinal_partial: bool = false,
    ordinal_scope: bool = false,
    ordinal_compaction: bool = false,
    trace_ordinal_io: bool = false,
    ordinal_first_fill: bool = builtin.os.tag == .linux,
    ordinal_expand: bool = builtin.os.tag == .linux,
    lsm_merge_reads: bool = false,
    lsm_merge_pacing: bool = false,
    ordinal_interleaved: bool = false,
    ordinal_adaptive: bool = false,
    structured_ordinal_bitmap: bool = false,
    ordinal_window_prefix: bool = false,
    ordinal_two_way: bool = false,
    ordinal_mib: u64 = 32,
    dense_query_snapshot_native_only: bool = false,
    dense_replay_subtrees: bool = true,
    dense_configured_bulk_build: bool = false,
    dense_unified_fetch: bool = false,
    dense_exact_mapped: bool = true,
    dense_read_inline: bool = false,
    dense_read_single_helper: bool = true,
    dense_read_adaptive: ?bool = null,
    dense_read_cold_advice: bool = true,
    dense_read_profile: bool = false,
    native_chunks: std.atomic.Value(?*NativeChunks) = .init(null),
    native_chunks_mutex: std.atomic.Mutex = .unlocked,
    dense_projection_pages: std.atomic.Value(?*ProjectionPageCache.Cache) = .init(null),
    dense_projection_pages_mutex: std.atomic.Mutex = .unlocked,
    dense_read_extra_tasks: std.atomic.Value(u32) = .init(0),
    dense_read_peak_extra_tasks: std.atomic.Value(u32) = .init(0),
    dense_read_denied_tasks: @import("antfly_platform").atomic.Value(u64) = .init(0),
    dense_physically_ordered_batches: @import("antfly_platform").atomic.Value(u64) = .init(0),
    dense_physically_ordered_requests: @import("antfly_platform").atomic.Value(u64) = .init(0),
    slices: [slice_count]MutableSlice,
    /// Adaptive window size in original work units, independent of storage estimates.
    dense_replay_window_budget_bytes: u64 = 0,
    dense_replay_last_finish_ns: u64 = 0,
    dense_replay_last_write_pressure_ns: u64 = 0,
    dense_replay_last_write_pressure_compactions: u64 = 0,
    derived_backlog_high_sequences: usize,
    derived_backlog_resume_sequences: usize,
    derived_backlog_throttle_window_sequences: usize,
    disk_safety_floor_bytes: u64,
    disk_safety_floor_divisor: u64,
    disk_safety_floor_max_bytes: u64,
    capacity_domains: std.AutoHashMapUnmanaged(CapacityDomainId, MutableCapacityDomain) = .empty,
    dense_retained_files: DenseFileBudget,
    statement_retained_file_limit_bytes: u64,
    // Non-overlapping with retired files. Counts the active Lite file's
    // page span added since its oldest pin, including live replacements.
    statement_pinned_growth_bytes: @import("antfly_platform").atomic.Value(u64) = .init(0),
    statement_retained_file_bytes: @import("antfly_platform").atomic.Value(u64) = .init(0),
    query_embedding_cache_budget: cache_budget.CacheBudget,
    query_embedding_cache_ttl_ns: u64,
    query_embedding_max_inflight: usize,
    index_repair_activation: IndexRepairActivationStats = .{},
    derived_recoverable_retry_counters: DerivedRecoverableRetryCounters = .{},
    replay_not_visible_tracker: ReplayNotVisibleTracker = .{},
    capacity_source: ?CapacitySource = null,
    identity_allocator: std.mem.Allocator,
    next_identity: u64 = 1,
    reservation_identities: IdentityLedger(u64, ReservationIdentity) = .empty,
    batch_reservation_identities: IdentityLedger(u64, BatchReservationIdentity) = .empty,
    observer_identities: IdentityLedger(ObserverKey, ObserverIdentity) = .empty,

    pub fn init(options: Options) ResourceManager {
        const cpu_count = if (comptime builtin.os.tag == .freestanding) 1 else std.Thread.getCpuCount() catch 1;
        var slices: [slice_count]MutableSlice = undefined;
        for (&slices, 0..) |*slice, i| {
            slice.* = .{
                .budget = options.budgets[i],
                .policy = options.policies[i],
            };
        }
        // Whole source documents are buffered in this slice before parsing, so
        // the default caps ingestible remote documents at roughly 256 MiB.
        // Operators ingesting larger sources can raise it explicitly.
        const extraction_hard = @import("antfly_platform").env.getenvU64("ANTFLY_DOCUMENT_EXTRACTION_WORKING_SET_BYTES") orelse 0;
        if (extraction_hard > 0) slices[sliceIndex(.document_extraction_working_set)].budget = .{
            .soft_limit_bytes = extraction_hard / 4 * 3,
            .hard_limit_bytes = extraction_hard,
        };
        const high_sequences = options.derived_backlog_high_sequences;
        return .{
            .memory = .{ .budget = options.memory_budget },
            .slices = slices,
            .derived_backlog_high_sequences = high_sequences,
            .derived_backlog_resume_sequences = if (high_sequences == 0)
                0
            else
                @min(options.derived_backlog_resume_sequences, high_sequences - 1),
            .derived_backlog_throttle_window_sequences = options.derived_backlog_throttle_window_sequences,
            .disk_safety_floor_bytes = options.disk_safety_floor_bytes,
            .disk_safety_floor_divisor = options.disk_safety_floor_divisor,
            .disk_safety_floor_max_bytes = options.disk_safety_floor_max_bytes,
            .dense_retained_files = DenseFileBudget.init(options.dense_retained_file_bytes),
            .statement_retained_file_limit_bytes = options.statement_retained_file_limit_bytes,
            .query_embedding_cache_budget = cache_budget.CacheBudget.init(options.query_embedding_cache_bytes),
            .query_embedding_cache_ttl_ns = options.query_embedding_cache_ttl_ns,
            .query_embedding_max_inflight = @max(@as(usize, 1), options.query_embedding_max_inflight),
            .dense_search_bandwidth_capacity_bytes = options.dense_search_bandwidth_capacity_bytes orelse
                options.budgets[@backingInt(Slice.dense_search_working_set)].soft_limit_bytes,
            .dense_read_extra_task_limit = options.dense_read_extra_task_limit orelse
                @intCast(@min(std.math.maxInt(u32), cpu_count *| 2)),
            .dense_rerank_admission = .{ .capacity = @intCast(cpu_count) },
            .dense_driver_admission = .{ .capacity = @intCast(cpu_count) },
            .dense_aggregate_admission = dense_perf.enabled("ANTFLY_EXPERIMENT_AGGREGATE_ADMISSION"),
            .conservative_exact = dense_perf.enabled("ANTFLY_EXPERIMENT_CONSERVATIVE_EXACT"),
            .adaptive_rerank = dense_perf.enabled("ANTFLY_EXPERIMENT_ADAPTIVE_RERANK"),
            .small_filter_exact = dense_perf.enabled("ANTFLY_EXPERIMENT_SMALL_FILTER_EXACT"),
            .io_aware_exact = dense_perf.enabled("ANTFLY_EXPERIMENT_IO_AWARE_EXACT"),
            .exact_locality = dense_perf.enabled("ANTFLY_EXPERIMENT_EXACT_LOCALITY"),
            .coordinate_exact = dense_perf.enabled("ANTFLY_EXPERIMENT_COORDINATE_EXACT"),
            .hybrid_query_snapshot = dense_perf.enabled("ANTFLY_EXPERIMENT_HYBRID_SNAPSHOT"),
            .dense_query_snapshot = dense_perf.enabled("ANTFLY_EXPERIMENT_QUERY_SNAPSHOT"),
            .dense_append_snapshot = dense_perf.enabled("ANTFLY_EXPERIMENT_APPEND_SNAPSHOT"),
            .dense_snapshot_ordinal_ranges = dense_perf.enabledDefault("ANTFLY_EXPERIMENT_SNAPSHOT_ORDINAL_RANGES", true),
            .dense_snapshot_ordinal_windows = dense_perf.enabledDefault("ANTFLY_EXPERIMENT_SNAPSHOT_ORDINAL_WINDOWS", builtin.os.tag == .linux),
            .ordinal_partial = dense_perf.enabled("ANTFLY_EXPERIMENT_ORDINAL_PARTIAL"),
            .ordinal_scope = dense_perf.enabled("ANTFLY_EXPERIMENT_ORDINAL_SCOPE"),
            .ordinal_compaction = dense_perf.enabled("ANTFLY_EXPERIMENT_ORDINAL_COMPACTION"),
            .trace_ordinal_io = dense_perf.enabled("ANTFLY_BENCH_ORDINAL_IO"),
            .ordinal_first_fill = dense_perf.enabledDefault("ANTFLY_EXPERIMENT_ORDINAL_FIRST_FILL", builtin.os.tag == .linux),
            .ordinal_expand = dense_perf.enabledDefault("ANTFLY_EXPERIMENT_ORDINAL_EXPAND", builtin.os.tag == .linux),
            .ordinal_interleaved = dense_perf.enabled("ANTFLY_EXPERIMENT_ORDINAL_INTERLEAVED"),
            .ordinal_adaptive = dense_perf.linuxDefault("ANTFLY_EXPERIMENT_ORDINAL_ADAPTIVE"),
            .structured_ordinal_bitmap = dense_perf.linuxDefault("ANTFLY_EXPERIMENT_STRUCTURED_ORDINAL_BITMAP"),
            .lsm_merge_reads = dense_perf.enabled("ANTFLY_EXPERIMENT_LSM_MERGE_READS"),
            .lsm_merge_pacing = dense_perf.enabled("ANTFLY_EXPERIMENT_LSM_MERGE_PACING"),
            .ordinal_window_prefix = dense_perf.enabled("ANTFLY_EXPERIMENT_ORDINAL_WINDOW_PREFIX"),
            .ordinal_two_way = dense_perf.enabled("ANTFLY_EXPERIMENT_ORDINAL_TWO_WAY"),
            .ordinal_mib = @import("antfly_platform").env.getenvU64("ANTFLY_EXPERIMENT_ORDINAL_MIB") orelse 32,
            .dense_scoped_query_snapshot = dense_perf.enabledDefault("ANTFLY_EXPERIMENT_QUERY_SNAPSHOT", true),
            .dense_query_snapshot_native_only = dense_perf.enabled("ANTFLY_EXPERIMENT_QUERY_SNAPSHOT_NATIVE_ONLY"),
            .dense_replay_subtrees = dense_perf.enabledDefault("ANTFLY_EXPERIMENT_DENSE_REPLAY_SUBTREES", true),
            .dense_configured_bulk_build = dense_perf.enabled("ANTFLY_EXPERIMENT_CONFIGURED_BULK_BUILD"),
            .dense_unified_fetch = dense_perf.enabled("ANTFLY_EXPERIMENT_UNIFIED_VECTOR_FETCH"),
            .dense_exact_mapped = dense_perf.enabledDefault("ANTFLY_EXPERIMENT_EXACT_MAPPED", true),
            .dense_adjacent_leaf_reads = dense_perf.enabled("ANTFLY_EXPERIMENT_ADJACENT_LEAF_READS"),
            .dense_scan_rotation = dense_perf.enabled("ANTFLY_EXPERIMENT_SCAN_ROTATION"),
            .trace_budgeted = dense_perf.enabled("ANTFLY_BENCH_OWNER_ALLOCATIONS"),
            .lifetimes = .init(options.memory_budget.hard_limit_bytes),
            .ordinal_maps = .init(options.memory_budget.hard_limit_bytes),
            .serving_wal = .{ .pool_enabled = dense_perf.enabled("ANTFLY_EXPERIMENT_SERVING_WAL_POOL") },
            .file_pressure = builtin.os.tag == .linux and dense_perf.enabled("ANTFLY_EXPERIMENT_FILE_PRESSURE"),
            .rss_trim = builtin.os.tag == .linux and dense_perf.enabled("ANTFLY_EXPERIMENT_RSS_TRIM"),
            .post_ingest_read_trim = dense_perf.enabled("ANTFLY_EXPERIMENT_POST_INGEST_READ_TRIM"),
            .post_ingest_reclaim = dense_perf.enabledDefault("ANTFLY_EXPERIMENT_POST_INGEST_RECLAIM", true),
            .drain_idle_scratch = dense_perf.enabled("ANTFLY_EXPERIMENT_DRAIN_IDLE_SCRATCH"),
            .post_replay_reclaim = dense_perf.enabled("ANTFLY_EXPERIMENT_POST_REPLAY_RECLAIM"),
            .dense_timed_scan_rotation = dense_perf.enabled("ANTFLY_EXPERIMENT_TIMED_SCAN_ROTATION"),
            .dense_scan_windows = dense_perf.enabled("ANTFLY_EXPERIMENT_SCAN_WINDOWS"),
            .dense_phase_admission = dense_perf.enabled("ANTFLY_EXPERIMENT_PHASE_ADMISSION"),
            .dense_scan_prediction = dense_perf.enabled("ANTFLY_EXPERIMENT_SCAN_PREDICTION"),
            .dense_count_rerank_bounds = dense_perf.enabled("ANTFLY_EXPERIMENT_COUNT_RERANK_BOUNDS"),
            .dense_compact_rerank_sort = dense_perf.enabled("ANTFLY_EXPERIMENT_COMPACT_RERANK_SORT"),
            .dense_skip_stable_overflow = dense_perf.enabled("ANTFLY_EXPERIMENT_SKIP_STABLE_OVERFLOW"),
            .dense_fused_no_copy = dense_perf.enabled("ANTFLY_EXPERIMENT_FUSED_NO_COPY"),
            .dense_angular_bounds = dense_perf.enabled("ANTFLY_EXPERIMENT_ANGULAR_BOUNDS"),
            .dense_quantized_routing = dense_perf.enabled("ANTFLY_EXPERIMENT_QUANTIZED_ROUTING"),
            .dense_centered_routing = dense_perf.enabled("ANTFLY_EXPERIMENT_CENTERED_ROUTING"),
            .dense_subgroup_count = if (dense_perf.enabled("ANTFLY_EXPERIMENT_SUBGROUPS_16")) 16 else if (dense_perf.enabled("ANTFLY_EXPERIMENT_SUBGROUPS_8")) 8 else if (dense_perf.enabled("ANTFLY_EXPERIMENT_SUBGROUPS_4")) 4 else 0,
            .dense_global_subgroup_routing = dense_perf.enabled("ANTFLY_EXPERIMENT_GLOBAL_SUBGROUP_ROUTING"),
            .dense_compact_subgroup_routing = dense_perf.enabled("ANTFLY_EXPERIMENT_COMPACT_SUBGROUP_ROUTING"),
            .dense_certified_subgroups = dense_perf.enabled("ANTFLY_EXPERIMENT_CERTIFIED_SUBGROUPS"),
            .storage_io = .{
                .enabled = dense_perf.enabled("ANTFLY_EXPERIMENT_STORAGE_IO"),
                .query_scoped_helpers = dense_perf.enabled("ANTFLY_EXPERIMENT_REPLAY_QUERY_SCOPE"),
                .pace_cold_replay = dense_perf.enabled("ANTFLY_EXPERIMENT_PACE_COLD_REPLAY"),
            },
            .dense_checkpoint_during_capture = dense_perf.enabled("ANTFLY_EXPERIMENT_CHECKPOINT_DURING_CAPTURE"),
            .dense_replay_headroom = dense_perf.enabled("ANTFLY_EXPERIMENT_REPLAY_HEADROOM"),
            .dense_batch_row_repack = dense_perf.enabled("ANTFLY_EXPERIMENT_BATCH_ROW_REPACK"),
            .dense_ingest_row_repack = dense_perf.enabled("ANTFLY_EXPERIMENT_INGEST_ROW_REPACK"),
            .dense_inherit_delta_scans = dense_perf.enabled("ANTFLY_EXPERIMENT_INHERIT_DELTA_SCANS"),
            .dense_reuse_delta_prefix = dense_perf.enabled("ANTFLY_EXPERIMENT_REUSE_DELTA_PREFIX"),
            .dense_delta_metadata_ranges = dense_perf.enabled("ANTFLY_EXPERIMENT_DELTA_METADATA_RANGES"),
            .dense_cache_wal_nodes = dense_perf.enabled("ANTFLY_EXPERIMENT_CACHE_WAL_NODES"),
            .dense_node_patch_budget = dense_perf.enabled("ANTFLY_EXPERIMENT_NODE_PATCH_BUDGET"),
            .dense_patch_window = dense_perf.enabled("ANTFLY_EXPERIMENT_PATCH_WINDOW"),
            .dense_scan_edges = dense_perf.enabled("ANTFLY_EXPERIMENT_SCAN_EDGES"),
            .dense_lease_batch_metadata = dense_perf.enabled("ANTFLY_EXPERIMENT_LEASE_BATCH_METADATA"),
            .dense_repack_cache = dense_perf.enabled("ANTFLY_EXPERIMENT_REPACK_CACHE"),
            .dense_directory_cache = dense_perf.enabled("ANTFLY_EXPERIMENT_DIRECTORY_CACHE"),
            .dense_stage_hot_rows = dense_perf.enabled("ANTFLY_EXPERIMENT_STAGE_HOT_ROWS"),
            .dense_batch_scalar_metadata = dense_perf.enabled("ANTFLY_EXPERIMENT_BATCH_SCALAR_METADATA"),
            .dense_trim_row_delta = dense_perf.enabled("ANTFLY_EXPERIMENT_TRIM_ROW_DELTA"),
            .dense_trim_row_wal = dense_perf.enabled("ANTFLY_EXPERIMENT_TRIM_ROW_WAL"),
            .dense_pack_row_wal = dense_perf.enabled("ANTFLY_EXPERIMENT_PACK_ROW_WAL"),
            .dense_idle_row_gc = dense_perf.enabled("ANTFLY_EXPERIMENT_IDLE_ROW_GC"),
            .dense_defer_age_repack = dense_perf.enabled("ANTFLY_EXPERIMENT_DEFER_AGE_REPACK"),
            .dense_adaptive_row_idle = dense_perf.enabled("ANTFLY_EXPERIMENT_ADAPTIVE_ROW_IDLE"),
            .dense_checkpoint_yield = dense_perf.enabled("ANTFLY_EXPERIMENT_DENSE_CHECKPOINT_YIELD"),
            .dense_replay_slices = dense_perf.enabled("ANTFLY_EXPERIMENT_DENSE_REPLAY_SLICES"),
            .dense_deferred_source_capture = dense_perf.enabled("ANTFLY_EXPERIMENT_DEFER_SOURCE_CAPTURE"),
            .dense_reused_delete_vectors = dense_perf.enabled("ANTFLY_EXPERIMENT_REUSE_DELETE_VECTORS"),
            .dense_stable_posting_origins = dense_perf.enabled("ANTFLY_EXPERIMENT_STABLE_POSTING_ORIGINS"),
            .dense_posting_row_deltas = dense_perf.enabled("ANTFLY_EXPERIMENT_POSTING_ROW_DELTAS"),
            .dense_row_split_reuse = dense_perf.enabled("ANTFLY_EXPERIMENT_ROW_SPLIT_REUSE"),
            .dense_exact_cache_enabled = dense_perf.enabled("ANTFLY_EXPERIMENT_EXACT_CACHE"),
            .dense_projection_pages_enabled = dense_perf.enabled("ANTFLY_EXPERIMENT_PROJECTION_PAGES"),
            .dense_projection_borrow_enabled = dense_perf.enabled("ANTFLY_EXPERIMENT_PROJECTION_BORROW"),
            .dense_projection_trace_enabled = dense_perf.enabled("ANTFLY_EXPERIMENT_PROJECTION_TRACE"),
            .dense_grouped_fallbacks = dense_perf.enabled("ANTFLY_EXPERIMENT_GROUPED_FALLBACKS"),
            .dense_physical_rerank_order = dense_perf.enabled("ANTFLY_SOURCE_VECTOR_PHYSICAL_RERANK_ORDER"),
            .dense_member_bindings = dense_perf.enabledDefault("ANTFLY_SOURCE_VECTOR_MEMBER_BINDINGS", true),
            .dense_read_inline = dense_perf.enabled("ANTFLY_EXPERIMENT_VECTOR_READ_INLINE"),
            .dense_read_single_helper = dense_perf.enabledDefault("ANTFLY_EXPERIMENT_VECTOR_READ_SINGLE_HELPER", true),
            .dense_read_adaptive = dense_perf.enabledOverride("ANTFLY_EXPERIMENT_VECTOR_READ_ADAPTIVE"),
            .dense_read_profile = dense_perf.enabled("ANTFLY_EXPERIMENT_VECTOR_READ_PROFILE"),
            .identity_allocator = options.identity_allocator,
        };
    }

    pub fn queryEmbeddingCacheBudget(self: *ResourceManager) *cache_budget.CacheBudget {
        return &self.query_embedding_cache_budget;
    }

    const NativeChunks = struct {
        const Cache = @import("../serverless/query/lake_decoded_cache.zig").Cache;
        metadata: Reservation,
        budget: BudgetedAllocator,
        cache: Cache,
        reclaimer: u64 = 0,
        fn reclaim(ptr: *anyopaque, target: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            // Cache admission normally takes cache -> allocator locks. Reverse
            // that order only with tryLock on both; never wait for an owner.
            if (target == 0 or !allocator_residency.Guard.allowed() or !self.budget.allocator_mutex.tryLock()) return 0;
            defer self.budget.allocator_mutex.unlock();
            allocator_residency.Guard.enter(&self.budget.allocator_mutex);
            defer allocator_residency.Guard.leave();
            allocator_residency.Guard.beginReclaim();
            defer allocator_residency.Guard.endReclaim();
            const before = self.budget.reservation.bytes;
            // Spare credit is cheaper to return than useful cached payloads.
            _ = self.budget.releaseUnusedCredit();
            const remaining = target -| (before - self.budget.reservation.bytes);
            if (remaining != 0) {
                _ = self.cache.reclaim(remaining);
                // Hash-table capacity can keep the allocator alive after all
                // payloads are evicted. Trim the new spare credit as well.
                _ = self.budget.releaseUnusedCredit();
            }
            // Admission relief, rather than logical payload bytes freed.
            return before - self.budget.reservation.bytes;
        }

        fn trimIdle(ptr: *anyopaque, target: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const budget = &self.budget;
            if (target == 0 or !allocator_residency.Guard.allowed() or !budget.allocator_mutex.tryLock()) return 0;
            const spare = budget.unusedCredit();
            if (spare >= target) {
                defer budget.allocator_mutex.unlock();
                budget.reservation.shrink(target);
                return target;
            }
            const backing = budget.backing;
            budget.allocator_mutex.unlock();

            // Cold fills may need this allocator under the lookup lock.
            // Unmap through the page backing outside both locks. The registry
            // pins the owner and the live charge still covers every page.
            const freed = self.cache.trimIdleExtensions(target - spare, backing);
            if (freed != 0) {
                lockAtomic(&budget.allocator_mutex);
            } else if (spare == 0 or !budget.allocator_mutex.tryLock()) return 0;
            defer budget.allocator_mutex.unlock();
            // Reconcile with the current balance, preserving any new credit
            // acquired by a concurrent fill. Wake admissions once per batch.
            budget.noteDemand(false, freed);
            budget.live_bytes -= freed;
            const release = @min(spare + freed, budget.unusedCredit());
            budget.reservation.shrink(release);
            return release;
        }

        fn deinit(self: *@This()) void {
            self.budget.reservation.manager.unregisterReclaimer(self.reclaimer);
            self.cache.deinit();
            self.budget.deinit();
            self.metadata.release();
            std.heap.page_allocator.destroy(self);
        }
    };

    /// Shared retained extents are owned by the node, not a short-lived adapter.
    /// All allocations participate in host admission and pressure reclamation.
    pub fn nativeChunkCache(self: *ResourceManager, max_bytes: usize) ?*NativeChunks.Cache {
        if (max_bytes == 0) return null;
        if (self.native_chunks.load(.acquire)) |owner| return &owner.cache;
        if (!self.native_chunks_mutex.tryLock()) return null;
        defer self.native_chunks_mutex.unlock();
        if (self.native_chunks.load(.acquire)) |owner| return &owner.cache;
        var metadata = self.reserveImmediate(.hbc_node_metadata_cache, @sizeOf(NativeChunks)) catch return null;
        const owner = std.heap.page_allocator.create(NativeChunks) catch {
            metadata.release();
            return null;
        };
        owner.* = .{
            .metadata = metadata,
            .budget = BudgetedAllocator.init(self, .hbc_node_metadata_cache, std.heap.page_allocator, 1),
            .cache = undefined,
        };
        owner.cache = .{ .a = owner.budget.threadSafeAllocator(), .max_bytes = @min(max_bytes, 32 * 1024 * 1024) };
        owner.reclaimer = self.registerReclaimerWithOptions(.hbc_node_metadata_cache, owner, NativeChunks.reclaim, .{ .trim = NativeChunks.trimIdle }) catch {
            owner.budget.deinit();
            metadata.release();
            std.heap.page_allocator.destroy(owner);
            return null;
        };
        self.native_chunks.store(owner, .release);
        return &owner.cache;
    }

    pub fn projectionPageCache(self: *ResourceManager) ?*ProjectionPageCache.Cache {
        if (!self.dense_projection_pages_enabled) return null;
        return self.vectorPageCache(false);
    }

    pub fn exactPayloadCache(self: *ResourceManager) ?*ProjectionPageCache.Cache {
        if (!self.dense_exact_cache_enabled) return null;
        return self.vectorPageCache(false);
    }

    pub fn snapshotOrdinalCache(self: *ResourceManager) ?*ProjectionPageCache.Cache {
        if (!self.dense_snapshot_ordinal_ranges) return null;
        return self.vectorPageCache(true);
    }

    fn vectorPageCache(self: *ResourceManager, comptime optional: bool) ?*ProjectionPageCache.Cache {
        if (self.dense_projection_pages.load(.acquire)) |cache| return cache;
        if (!self.dense_projection_pages_mutex.tryLock()) return null;
        defer self.dense_projection_pages_mutex.unlock();
        if (self.dense_projection_pages.load(.acquire)) |cache| return cache;
        const cache = ProjectionPageCache.Cache.createWithAdmission(self, optional) catch return null;
        self.dense_projection_pages.store(cache, .release);
        return cache;
    }

    /// Optional parallelism is nonblocking. The admitted query caller always
    /// drains its queue, so no generation/scratch lease waits for more workers.
    pub fn tryAcquireDenseReadTask(self: *ResourceManager) bool {
        var driver: DenseWorkAdmission.Queue.Lease = .{};
        if (self.dense_aggregate_admission) {
            driver = self.dense_driver_admission.tryAcquire() orelse {
                _ = self.dense_read_denied_tasks.fetchAdd(1, .monotonic);
                return false;
            };
        }
        var granted = false;
        defer if (!granted) driver.release();
        var active = self.dense_read_extra_tasks.load(.monotonic);
        while (active < self.dense_read_extra_task_limit) {
            if (self.dense_read_extra_tasks.cmpxchgWeak(active, active + 1, .acquire, .monotonic)) |updated| {
                active = updated;
            } else {
                _ = self.dense_read_peak_extra_tasks.fetchMax(active + 1, .monotonic);
                granted = true;
                return true;
            }
        }
        _ = self.dense_read_denied_tasks.fetchAdd(1, .monotonic);
        return false;
    }

    pub fn releaseDenseReadTask(self: *ResourceManager) void {
        const previous = self.dense_read_extra_tasks.fetchSub(1, .release);
        std.debug.assert(previous != 0);
        if (self.dense_aggregate_admission) {
            var driver: DenseWorkAdmission.Queue.Lease = .{ .queue = &self.dense_driver_admission };
            driver.release();
        }
    }

    pub fn denseReadTaskStats(self: *const ResourceManager) DenseReadTaskStats {
        return .{
            .limit = self.dense_read_extra_task_limit,
            .active = self.dense_read_extra_tasks.load(.monotonic),
            .peak_active = self.dense_read_peak_extra_tasks.load(.monotonic),
            .denied = self.dense_read_denied_tasks.load(.monotonic),
            .physically_ordered_batches = self.dense_physically_ordered_batches.load(.monotonic),
            .physically_ordered_requests = self.dense_physically_ordered_requests.load(.monotonic),
        };
    }

    pub fn notePhysicallyOrderedReads(self: *ResourceManager, count: usize) void {
        _ = self.dense_physically_ordered_batches.fetchAdd(1, .monotonic);
        _ = self.dense_physically_ordered_requests.fetchAdd(@intCast(count), .monotonic);
    }

    pub fn registerReclaimer(
        self: *ResourceManager,
        slice: Slice,
        context: *anyopaque,
        reclaim: ReclaimerFn,
    ) !u64 {
        return try self.registerReclaimerWithOptions(slice, context, reclaim, .{});
    }

    pub fn registerReclaimerWithOptions(
        self: *ResourceManager,
        slice: Slice,
        context: *anyopaque,
        reclaim: ReclaimerFn,
        options: ReclaimerOptions,
    ) !u64 {
        lockAtomic(&self.reclaimer_mutex);
        defer self.reclaimer_mutex.unlock();
        for (self.reclaimers.items) |*slot| {
            if (slot.identity != 0) continue;
            const identity = self.next_reclaimer_identity;
            self.next_reclaimer_identity +%= 1;
            if (self.next_reclaimer_identity == 0) self.next_reclaimer_identity = 1;
            slot.* = .{
                .identity = identity,
                .slice = slice,
                .context = context,
                .reclaim = reclaim,
                .trim = options.trim,
                .trim_during_reads = options.trim_during_reads,
                .weight = @max(@as(u32, 1), options.weight),
            };
            return identity;
        }
        const identity = self.next_reclaimer_identity;
        self.next_reclaimer_identity +%= 1;
        if (self.next_reclaimer_identity == 0) self.next_reclaimer_identity = 1;
        try self.reclaimers.append(self.identity_allocator, .{
            .identity = identity,
            .slice = slice,
            .context = context,
            .reclaim = reclaim,
            .trim = options.trim,
            .trim_during_reads = options.trim_during_reads,
            .weight = @max(@as(u32, 1), options.weight),
        });
        return identity;
    }

    pub fn unregisterReclaimer(self: *ResourceManager, identity: u64) void {
        if (identity == 0) return;
        while (true) {
            lockAtomic(&self.reclaimer_mutex);
            var found = false;
            for (self.reclaimers.items) |*slot| {
                if (slot.identity != identity) continue;
                found = true;
                slot.retiring = true;
                if (slot.in_flight == 0) slot.* = .{};
                break;
            }
            self.reclaimer_mutex.unlock();
            if (!found) return;
            if (comptime builtin.os.tag == .freestanding) {
                std.atomic.spinLoopHint();
            } else {
                @import("antfly_platform").time.yieldNow();
            }
        }
    }

    fn releaseReclaimerInvocation(self: *ResourceManager, invocation: ReclaimerInvocation) void {
        lockAtomic(&self.reclaimer_mutex);
        defer self.reclaimer_mutex.unlock();
        if (invocation.slot_index >= self.reclaimers.items.len) return;
        const slot = &self.reclaimers.items[invocation.slot_index];
        if (slot.identity != invocation.identity) return;
        std.debug.assert(slot.in_flight > 0);
        slot.in_flight -= 1;
        if (slot.retiring and slot.in_flight == 0) slot.* = .{};
    }

    const ReclaimDebt = struct { total: u64, slice: u64 };

    // Callback return values can include logical slice credit. Only ledger
    // deficits establish whether both host and requester admission now fit.
    fn allocationReclaimDebt(self: *ResourceManager, requester: Slice, additional_bytes: u64) ReclaimDebt {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const memory_hard = self.memory.budget.hard_limit_bytes;
        const memory_target = if (memory_hard == 0)
            0
        else
            (self.memory.used_bytes +| additional_bytes) -| memory_hard;
        const requester_state = &self.slices[sliceIndex(requester)];
        const slice_hard = requester_state.budget.hard_limit_bytes;
        // These slices mix active allocations with reclaimable retained
        // state. Satisfy their slice pressure before aggregate pressure:
        // evicting an unrelated cache cannot raise this slice's ceiling.
        const requester_slice_reclaimable = requester == .dense_search_working_set or
            requester == .hbc_node_metadata_cache or
            requester == .relational_preparation_working_set or
            requester == .document_extraction_working_set or
            requester == .lite_native_page_cache or requester == .lite_docstore_snapshot_cache or requester == .graph_predicate_cache;
        const slice_target = if (!requester_slice_reclaimable or slice_hard == 0)
            0
        else
            (requester_state.used_bytes +| additional_bytes) -| slice_hard;
        return .{ .total = @max(memory_target, slice_target), .slice = slice_target };
    }

    /// Reclaim enough aggregate cache memory to make one allocation retry
    /// meaningful. Callbacks publish their decreases through accounting APIs;
    /// logical slice relief never substitutes for required host memory relief.
    pub fn reclaimForAllocation(self: *ResourceManager, requester: Slice, additional_bytes: u64) u64 {
        if (additional_bytes == 0) return 0;
        return self.reclaimToTarget(requester, additional_bytes, null);
    }

    const trim_step_bytes = 16 * 1024 * 1024;

    const trim_idle_ns = 2 * std.time.ns_per_s;
    const trim_retry_ns = 100 * std.time.ns_per_ms;
    const trim_chunk_bytes = 256 * 1024;

    /// An idle pass can finish between replay windows. Once the dense
    /// worker actually reaches its observed target, give retained buffers
    /// one more opportunity to retire. This notification is lock-free and
    /// never runs reclaimers or publishes a foreground write deadline.
    pub fn noteDenseReplayAdvance(self: *ResourceManager, through: u64, target: u64) void {
        if (!self.post_replay_reclaim or !self.post_ingest_reclaim or target == 0 or through < target) return;
        // A foreground write publishes a future quiet deadline. If
        // replay catches up inside that window, coalesce with that deadline
        // so the idle worker still sees the catch-up pass. A later write
        // must supersede the pass, so sample the deadline first.
        const write = self.foreground_write_quiet_until_ns.load(.acquire);
        _ = self.replay_trim_epoch.fetchMax(@max(write, self.quietWindowNowNs()), .release);
    }

    fn trimEpoch(self: *const ResourceManager) u64 {
        const write = self.foreground_write_quiet_until_ns.load(.acquire);
        return if (self.post_replay_reclaim) @max(write, self.replay_trim_epoch.load(.acquire)) else write;
    }

    // Cache pressure can outlive all physical LSM debt. Keep the scheduler
    // armed until the manager finishes this write epoch. Status polls never
    // take the trim lock or touch the owner registry.
    pub fn nextTrimDelayNs(self: *const ResourceManager) ?u64 {
        return self.nextTrimDelayNsAt(null);
    }

    fn nextTrimDelayNsAt(self: *const ResourceManager, at_ns: ?u64) ?u64 {
        if (!self.post_ingest_reclaim or self.physical_maintenance_stopping.load(.acquire)) return null;
        const epoch = self.trimEpoch();
        if (epoch == 0 or self.trimmed_write_epoch.load(.acquire) >= epoch) return null;
        const due = @max(epoch +| trim_idle_ns, self.trim_resume_ns.load(.acquire));
        const now = at_ns orelse self.quietWindowNowNs();
        if (now < due) return due - now;
        return if (self.trimBusy(epoch)) trim_retry_ns else 0;
    }

    /// One manager owns the budgets for all its indexes. Trim retained scratch
    /// before node caches, only after writes have quiesced, outside DB admission.
    /// A new write re-arms the pass. Never force an active lease to be returned.
    pub fn trimAfterIngest(self: *ResourceManager) u64 {
        if (!self.post_ingest_reclaim) return 0;
        return self.trimAfterIngestAt(self.quietWindowNowNs());
    }

    // Owner fixtures use small synthetic write epochs. The host can have
    // less than one idle interval of uptime on a freshly booted VM.
    pub fn trimAfterIdleForTest(self: *ResourceManager, epoch: u64) u64 {
        std.debug.assert(self.post_ingest_reclaim);
        self.foreground_write_quiet_until_ns.store(epoch, .release);
        return self.trimAfterIngestAt(@max(epoch + trim_idle_ns, self.trim_resume_ns.load(.acquire)));
    }

    fn trimAfterIngestAt(self: *ResourceManager, now: u64) u64 {
        const epoch = self.trimEpoch();
        if (epoch == 0 or now -| epoch < trim_idle_ns or
            self.trimmed_write_epoch.load(.acquire) >= epoch or
            now < self.trim_resume_ns.load(.acquire) or !self.trim_lock.tryLock()) return 0;
        defer self.trim_lock.unlock();
        if (self.trimmed_write_epoch.load(.acquire) >= epoch or
            now < self.trim_resume_ns.load(.acquire) or self.trimBusy(epoch)) return 0;
        // A shared manager can be polled through many DBs in one round.
        self.trim_resume_ns.store(now +| trim_retry_ns, .release);
        var freed: u64 = 0;
        for ([_]Slice{ .dense_search_working_set, .hbc_node_metadata_cache, .lsm_block_table_cache }) |slice| {
            if (self.trimBusy(epoch)) return freed;
            // Pass the remaining budget directly. A floor derived from an
            // earlier usage sample could grow the target on a concurrent charge.
            freed +|= self.reclaimToTarget(slice, 0, .{ .epoch = epoch, .limit = trim_step_bytes - freed });
            // Reclaimers can free an indivisible object larger than requested.
            // Continue in a later turn only if this one made progress.
            if (freed >= trim_step_bytes) return freed;
        }
        // Ordinary admission normally keeps the LSM below its soft limit.
        // After a replay drain, use the existing read-safe cold-block
        // budget even when queries leave a gap between maintenance ticks.
        // Both paths consume the same finite allowance, including refills.
        if (self.post_replay_reclaim and self.post_ingest_read_trim and
            self.replay_trim_epoch.load(.acquire) == epoch and !self.trimBusy(epoch))
        {
            if (freed != 0) return freed;
            const cold = self.trimColdBlocksLocked(epoch, now);
            if (cold != 0 or self.read_trim_left != 0) return cold;
        }
        if (!self.trimBusy(epoch)) self.trimmed_write_epoch.store(epoch, .release);
        return freed;
    }

    // A busy query stream may never grant an ordinary idle interval. Only
    // owners with a dedicated, nonblocking read-safe callback participate.
    // Never chase refills or repeat this pass just because traffic continues.
    const read_trim_step = 2 * 1024 * 1024;
    const read_trim_attempts = 3;

    fn trimBlocker(self: *const ResourceManager, epoch: u64) ?Lifetime.Event {
        if (self.physical_maintenance_stopping.load(.acquire)) return .trim_busy;
        if (self.storage_io.readPressure()) return .trim_io;
        if (self.foreground_write_sessions.load(.acquire) != 0 or
            self.trimEpoch() != epoch) return .trim_recent_write;
        if (self.latency_sensitive_derived_replay_sessions.load(.acquire) != 0) return .trim_replay;
        return null;
    }

    fn readTrimBlocked(self: *const ResourceManager, epoch: u64) bool {
        return self.trimBlocker(epoch) != null;
    }

    fn filePressureSample(self: *ResourceManager) ?@import("antfly_platform").process_memory.FileCachePressure {
        const proc = @import("antfly_platform").process_memory;
        const sample = proc.fileCachePressure(self.lifetimes.io_signal) orelse return null;
        if (sample.limit != 0) return sample;
        const memory = proc.pressureSnapshot();
        if (!memory.available) return null;
        lockAtomic(&self.mutex);
        const soft = self.memory.budget.soft_limit_bytes;
        self.mutex.unlock();
        return Lifetime.withBudget(sample, memory.anonymous_bytes, soft);
    }

    pub fn monitorFilePressure(self: *const ResourceManager) bool {
        return self.file_pressure or self.lifetimes.io_signal or self.lifetimes.adaptive_blocks or self.lifetimes.flex_windows or
            self.lifetimes.retain_postings or self.lifetimes.retain_vector_directory or
            self.lifetimes.retain_tables or self.lifetimes.retain_leveled_tables;
    }

    pub fn trimDuringQueries(self: *ResourceManager) u64 {
        // File reads belong to maintenance, outside admission and ledger
        // locks. Sample freshness uses the ledger's host monotonic clock,
        // independent of the clock driving write and replay deadlines.
        if (self.monitorFilePressure() and self.file_lock.tryLock()) {
            defer self.file_lock.unlock();
            const sampled_at = platform_time.monotonicNs();
            if (sampled_at -| self.file_monitor.at >= std.time.ns_per_s)
                self.file_monitor.observe(&self.lifetimes, sampled_at, self.filePressureSample());
        }
        if (!self.post_ingest_reclaim) return 0;
        const now = self.quietWindowNowNs();
        if (self.rss_trim or self.file_pressure) {
            const released = self.trimForAnonymousAt(now, null);
            if (released != 0) return released;
        }
        if (!self.post_ingest_read_trim) return 0;
        return self.trimDuringQueriesAt(now);
    }

    // The existing maintenance worker invokes this outside admission. Do
    // not count file-backed mappings as non-reclaimable heap, or add RSS to
    // the resource ledger. Sample at most once a second. One pressure episode
    // can evict at most one eighth of the LSM soft budget, in cold-block
    // batches, until anonymous RSS falls below the low watermark.
    fn trimForAnonymousAt(self: *ResourceManager, now: u64, injected_anon: ?u64) u64 {
        const epoch = self.trimEpoch();
        const ledger = &self.lifetimes;
        if (now -| epoch < trim_idle_ns) return ledger.skip(.trim_recent_write);
        if (self.trimBlocker(epoch)) |reason| return ledger.skip(reason);
        if (now < self.trim_resume_ns.load(.acquire)) return ledger.skip(.trim_paced);
        if (!self.trim_lock.tryLock()) return ledger.skip(.trim_busy);
        defer self.trim_lock.unlock();
        if (now < self.rss_next_ns) return ledger.skip(.trim_paced);
        if (self.trimBlocker(epoch)) |reason| return ledger.skip(reason);
        self.rss_next_ns = now +| std.time.ns_per_s;
        const anonymous = injected_anon orelse blk: {
            if (builtin.os.tag != .linux) return ledger.skip(.unavailable);
            const proc = @import("antfly_platform").process_memory.pressureSnapshot();
            if (!proc.available or proc.anonymous_bytes == 0) return ledger.skip(.unavailable);
            break :blk proc.anonymous_bytes;
        };
        lockAtomic(&self.mutex);
        const soft = self.memory.budget.soft_limit_bytes;
        const cache_soft = self.slices[sliceIndex(.lsm_block_table_cache)].budget.soft_limit_bytes;
        const debt = self.readTrimDebtLocked();
        self.mutex.unlock();
        if (soft == 0 or cache_soft == 0) return ledger.skip(.trim_budget);
        const pressure = self.file_pressure and self.lifetimes.underPressure();
        // File pressure permits an earlier release of cold blocks only.
        // A file-only experiment never silently enables RSS-only trimming.
        const target = if (pressure) soft - soft / 8 else soft;
        if (anonymous <= target or (self.file_pressure and !pressure and !self.rss_trim)) {
            self.rss_left = 0;
            if (anonymous <= soft - soft / 8 or (!self.rss_trim and !pressure)) self.rss_armed = true;
            return ledger.skip(.trim_below);
        }
        if (debt == 0) return ledger.skip(.trim_below);
        if (self.rss_armed) {
            self.rss_armed = false;
            self.rss_episode_ns = now;
            self.rss_left = @min(debt, cache_soft / 8);
            self.rss_misses = 0;
        }
        if (self.rss_left == 0) return ledger.skip(.trim_budget);
        var calls: u8 = read_trim_step / trim_chunk_bytes;
        const freed = self.reclaimToTarget(.lsm_block_table_cache, 0, .{
            .epoch = epoch,
            .pressure_episode = self.rss_episode_ns,
            .limit = @min(self.rss_left, anonymous - target, read_trim_step),
            .remaining_calls = &calls,
        });
        if (freed != 0) {
            self.rss_left -|= freed;
            self.rss_misses = 0;
            _ = self.read_trim_bytes.fetchAdd(freed, .monotonic);
        } else if (!self.readTrimBlocked(epoch)) {
            self.rss_misses += 1;
            if (self.rss_misses == read_trim_attempts) self.rss_left = 0;
        }
        ledger.observeEvent(if (freed == 0) .trim_miss else .trim_released);
        return freed;
    }

    // Insertion already evicts down to the soft limit. A busy pass that
    // waits for usage above it will normally never find a cold block. Try
    // a single extra eighth of headroom after a write epoch, keeping the
    // other seven eighths for the steady-state working set.
    fn readTrimDebtLocked(self: *ResourceManager) u64 {
        const lsm = &self.slices[sliceIndex(.lsm_block_table_cache)];
        const soft = lsm.budget.soft_limit_bytes;
        if (soft == 0) return 0;
        return lsm.used_bytes -| (soft - soft / 8);
    }

    pub fn trimDuringQueriesForTest(self: *ResourceManager, tick: u64) u64 {
        std.debug.assert(self.post_ingest_reclaim and self.post_ingest_read_trim);
        return self.trimDuringQueriesAt(self.trimEpoch() + trim_idle_ns + tick * trim_retry_ns);
    }

    fn trimDuringQueriesAt(self: *ResourceManager, now: u64) u64 {
        const epoch = self.trimEpoch();
        if (epoch == 0 or now -| epoch < trim_idle_ns or
            self.trimmed_write_epoch.load(.acquire) >= epoch or
            now < self.trim_resume_ns.load(.acquire) or !self.trim_lock.tryLock()) return 0;
        defer self.trim_lock.unlock();
        if (self.trimmed_write_epoch.load(.acquire) >= epoch or
            now < self.trim_resume_ns.load(.acquire) or self.readTrimBlocked(epoch)) return 0;
        switch (self.maintenancePressure()) {
            .query, .query_quiet => {},
            else => return 0,
        }
        return self.trimColdBlocksLocked(epoch, now);
    }

    fn trimColdBlocksLocked(self: *ResourceManager, epoch: u64, now: u64) u64 {
        const slice = Slice.lsm_block_table_cache;
        if (self.read_trim_epoch != epoch) {
            lockAtomic(&self.mutex);
            self.read_trim_left = self.readTrimDebtLocked();
            self.mutex.unlock();
            self.read_trim_epoch = epoch;
            self.read_trim_misses = 0;
        }
        if (self.read_trim_left == 0) return 0;
        self.trim_resume_ns.store(now +| trim_retry_ns, .release);
        // Cap work even when owners release only a few bytes per call.
        var remaining_calls: u8 = read_trim_step / trim_chunk_bytes;
        const freed = self.reclaimToTarget(slice, 0, .{
            .epoch = epoch,
            .limit = @min(self.read_trim_left, read_trim_step),
            .remaining_calls = &remaining_calls,
        });
        if (freed != 0) {
            self.read_trim_left -|= freed;
            self.read_trim_misses = 0;
            _ = self.read_trim_bytes.fetchAdd(freed, .monotonic);
        } else if (!self.readTrimBlocked(epoch)) {
            self.read_trim_misses += 1;
            if (self.read_trim_misses == read_trim_attempts) self.read_trim_left = 0;
        }
        // Idle maintenance has a different completion fence and can still
        // release search scratch and metadata once foreground traffic ends.
        return freed;
    }

    fn trimBusy(self: *const ResourceManager, epoch: u64) bool {
        return self.physical_maintenance_stopping.load(.acquire) or
            self.maintenancePressure() != .idle or
            self.latency_sensitive_derived_replay_sessions.load(.acquire) != 0 or
            self.trimEpoch() != epoch;
    }

    const Trim = struct {
        epoch: u64,
        pressure_episode: ?u64 = null,
        limit: u64,
        remaining_calls: ?*u8 = null,

        fn blocked(self: Trim, manager: *ResourceManager) bool {
            if (self.remaining_calls) |left| return left.* == 0 or manager.readTrimBlocked(self.epoch);
            return manager.trimBusy(self.epoch);
        }
    };

    // The host ledger is authoritative for aggregate pressure. In particular,
    // logical slice usage includes mappings which must not be counted twice.
    fn idleExcessLocked(self: *ResourceManager, slice: Slice) u64 {
        const state = &self.slices[sliceIndex(slice)];
        const local = state.budget.soft_limit_bytes;
        const host = self.memory.budget.soft_limit_bytes;
        // After ingestion, leave a small reusable workspace even when there
        // is no soft-limit debt. Only the idle pass uses this target. Active
        // leases are never requested back from a query.
        const warm = 2 * 1024 * 1024;
        const target: u64 = if (self.drain_idle_scratch and slice == .dense_search_working_set)
            (if (local == 0) warm else @min(warm, local))
        else
            local;
        const local_debt = if (target == 0) 0 else state.used_bytes -| target;
        const host_debt = if (host == 0) 0 else self.memory.used_bytes -| host;
        return @min(state.used_bytes, @max(local_debt, host_debt));
    }

    fn reclaimDebt(self: *ResourceManager, requester: Slice, additional_bytes: u64, trim: ?Trim) ReclaimDebt {
        const guard = trim orelse return self.allocationReclaimDebt(requester, additional_bytes);
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        if (guard.remaining_calls != null) {
            const extra = @min(self.readTrimDebtLocked(), guard.limit);
            return .{ .total = extra, .slice = extra };
        }
        const excess = @min(self.idleExcessLocked(requester), guard.limit);
        // A standalone cache may need one more observer for a detached
        // batch. Prepare space while sampling debt, before any reader
        // fence is held. Failure must not block other cache owners.
        if (requester == .hbc_node_metadata_cache and excess != 0 and
            self.observer_identities.map.available == 0 and self.observer_identities.count() != 0)
            self.observer_identities.map.ensureUnusedCapacity(self.identity_allocator, 1) catch {};
        return .{ .total = excess, .slice = excess };
    }

    // Keep exclusive cache holds short. Each callback drops its owner
    // lock before we check for foreground traffic and remeasure pressure.
    // The registry pins the owner throughout this bounded invocation.
    fn trimOwner(self: *ResourceManager, invocation: ReclaimerInvocation, slice: Slice, target: u64, guard: Trim) u64 {
        var released: u64 = 0;
        var remaining = target;
        const reclaim = invocation.trim orelse invocation.reclaim;
        while (remaining != 0 and !guard.blocked(self)) {
            const chunk = @min(remaining, trim_chunk_bytes);
            const bytes = if (guard.remaining_calls) |left| blk: {
                const callback = invocation.trim_during_reads orelse break;
                left.* -= 1;
                const pass: ReadTrimPass = if (guard.pressure_episode) |start|
                    .{ .kind = .pressure, .id = start }
                else
                    .{ .id = guard.epoch };
                break :blk callback(invocation.context, chunk, pass);
            } else reclaim(invocation.context, chunk);
            released +|= bytes;
            if (bytes == 0 or released >= target or (bytes < chunk and invocation.trim == null and guard.remaining_calls == null)) break;
            remaining = @min(target - released, self.reclaimDebt(slice, 0, guard).total);
        }
        return released;
    }

    fn reclaimToTarget(self: *ResourceManager, requester: Slice, additional_bytes: u64, trim: ?Trim) u64 {
        const targets = self.reclaimDebt(requester, additional_bytes, trim);
        if (targets.total == 0) return 0;
        var debt = targets;

        _ = self.reclaim_requests.fetchAdd(1, .monotonic);
        var reclaimed: u64 = 0;
        lockAtomic(&self.reclaimer_mutex);
        const scan_len = self.reclaimers.items.len;
        if (scan_len == 0) {
            self.reclaimer_mutex.unlock();
            return 0;
        }
        const start_cursor = self.reclaimer_cursor % scan_len;
        self.reclaimer_cursor = (start_cursor + 1) % scan_len;
        // A registration can reuse an empty slot while callbacks execute.
        // Restrict this bounded pass to identities that existed at its start,
        // so the pressure path neither revisits a slot nor allocates memory.
        const identity_cutoff = self.next_reclaimer_identity -% 1;
        self.reclaimer_mutex.unlock();
        // Idle search scratch is cheaper to reconstruct than cached index or
        // table content. Include the requester's own search slice so one index
        // can reuse capacity retained by another; callbacks use non-blocking
        // owner locks and therefore skip an in-flight scratch handle safely.
        const candidates = [_]Slice{ requester, .dense_search_working_set, .document_extraction_working_set, .relational_preparation_working_set, .hbc_node_metadata_cache, .lsm_block_table_cache, .lite_native_page_cache, .lite_docstore_snapshot_cache, .graph_predicate_cache };
        for (candidates, 0..) |candidate_slice, candidate_index| {
            if (candidate_index == 0) {
                if (targets.slice == 0) continue;
            } else if (targets.slice != 0) {
                // The first pass is the only one that can resolve local
                // pressure. Do not discard useful unrelated cache contents
                // when live owners prevented that pass from making progress.
                if (debt.slice != 0) break;
                if (candidate_slice == requester) continue;
            }
            if (trim == null and candidate_slice == requester and
                candidate_slice != .dense_search_working_set and
                candidate_slice != .hbc_node_metadata_cache and
                candidate_slice != .relational_preparation_working_set and
                candidate_slice != .document_extraction_working_set and
                candidate_slice != .lite_native_page_cache and candidate_slice != .lite_docstore_snapshot_cache and candidate_slice != .graph_predicate_cache) continue;
            // Preserve weighted fairness on the first pass. If some owners
            // cannot use their share, offer the remaining debt once more to
            // available owners before rejecting otherwise admissible work.
            // Both passes use the original identity fence and non-blocking
            // callbacks; no allocation or unbounded pressure wait is added.
            for (0..2) |pass| {
                const before_pass = reclaimed;
                var divided_target = false;
                var remaining_weight: u64 = 0;
                lockAtomic(&self.reclaimer_mutex);
                for (0..scan_len) |offset| {
                    const index = (start_cursor + offset) % scan_len;
                    const slot = &self.reclaimers.items[index];
                    if (slot.identity == 0 or slot.identity > identity_cutoff or
                        slot.retiring or slot.slice != candidate_slice or
                        (trim != null and trim.?.remaining_calls != null and slot.trim_during_reads == null)) continue;
                    remaining_weight +|= slot.weight;
                }
                self.reclaimer_mutex.unlock();

                for (0..scan_len) |offset| {
                    lockAtomic(&self.reclaimer_mutex);
                    const index = (start_cursor + offset) % scan_len;
                    const slot = &self.reclaimers.items[index];
                    if (slot.identity == 0 or slot.identity > identity_cutoff or
                        slot.retiring or slot.slice != candidate_slice or
                        (trim != null and trim.?.remaining_calls != null and slot.trim_during_reads == null))
                    {
                        self.reclaimer_mutex.unlock();
                        continue;
                    }
                    const invocation = ReclaimerInvocation{
                        .slot_index = index,
                        .identity = slot.identity,
                        .context = slot.context.?,
                        .reclaim = slot.reclaim.?,
                        .trim = slot.trim,
                        .trim_during_reads = slot.trim_during_reads,
                        .weight = slot.weight,
                    };
                    slot.in_flight += 1;
                    // New allocations can raise measured debt during a pass.
                    // A background trim must not chase a moving target.
                    const remaining_target = if (trim != null) @min(debt.total, targets.total -| reclaimed) else debt.total;
                    if (pass == 0 and remaining_weight > invocation.weight) divided_target = true;
                    const fair_target = if (pass != 0 or remaining_weight <= invocation.weight)
                        remaining_target
                    else
                        @max(@as(u64, 1), mulDivSaturating(remaining_target, invocation.weight, remaining_weight));
                    remaining_weight -|= invocation.weight;
                    self.reclaimer_mutex.unlock();

                    reclaimed +|= if (trim) |guard|
                        self.trimOwner(invocation, requester, fair_target, guard)
                    else
                        invocation.reclaim(invocation.context, fair_target);
                    self.releaseReclaimerInvocation(invocation);
                    if (trim) |guard| {
                        if (reclaimed >= targets.total or guard.blocked(self)) break;
                    }
                    debt = self.reclaimDebt(requester, additional_bytes, trim);
                    if (debt.total == 0) break;
                }
                if (debt.total == 0 or reclaimed == before_pass or !divided_target or (trim != null and reclaimed >= targets.total)) break;
            }
            if (debt.total == 0) break;
        }
        _ = self.reclaimed_bytes.fetchAdd(reclaimed, .monotonic);
        return reclaimed;
    }

    /// Marks a replay session whose query-visible projection work should take
    /// precedence over optional background compaction. This does not relax LSM
    /// durability or hard write-pressure limits; it only lets backends defer
    /// their soft compaction lane while replay is actively consuming the same
    /// CPU and storage bandwidth.
    pub fn beginLatencySensitiveDerivedReplay(self: *ResourceManager) void {
        _ = self.latency_sensitive_derived_replay_sessions.fetchAdd(1, .release);
    }

    fn quietWindowNowNs(self: *const ResourceManager) u64 {
        if (self.quiet_window_io) |io| return platform_time.awakeNs(io);
        return platform_time.monotonicNs();
    }

    pub fn finishLatencySensitiveDerivedReplay(self: *ResourceManager) void {
        const previous = self.latency_sensitive_derived_replay_sessions.fetchSub(1, .acq_rel);
        std.debug.assert(previous > 0);
        if (previous == 1) {
            const now_ns = self.quietWindowNowNs();
            self.latency_sensitive_derived_replay_quiet_until_ns.store(
                now_ns +| dense_replay_soft_compaction_quiet_ns,
                .release,
            );
        }
    }

    pub fn shouldDeferSoftCompactionForDerivedReplay(self: *const ResourceManager) bool {
        if (self.latency_sensitive_derived_replay_sessions.load(.acquire) != 0) return true;
        return self.quietWindowNowNs() < self.latency_sensitive_derived_replay_quiet_until_ns.load(.acquire);
    }

    fn replayQueryActive(self: *const ResourceManager) bool {
        return self.storage_io.enabled and self.storage_io.query_scoped_helpers and
            self.foreground_query_sessions.load(.acquire) != 0;
    }

    pub fn replayParallelism(self: *ResourceManager) usize {
        return self.storage_io.replayParallelism(self.replayQueryActive());
    }

    pub fn tryReplayHelper(self: *ResourceManager) ?StorageIo.Lease {
        return self.storage_io.tryReplayHelper(self.replayQueryActive());
    }

    /// Foreground searches share storage bandwidth with LSM compaction and
    /// whole-HBC checkpoint construction. Optional maintenance yields while a
    /// query is active and for a short coalescing interval afterward. Hard WAL
    /// and write-pressure work deliberately does not consult this signal.
    pub fn beginForegroundQuery(self: *ResourceManager) void {
        _ = self.foreground_query_sessions.fetchAdd(1, .release);
    }

    const foreground_overlap = @as(u64, 1) << 63;

    // Keep the last session visible while sampling and publishing its
    // deadline. Otherwise an idle poll can see zero active callers and
    // complete the previous write epoch in the middle of this release.
    fn finishForegroundSession(self: *ResourceManager, comptime kind: enum { query, write }) void {
        const sessions = if (kind == .write) &self.foreground_write_sessions else &self.foreground_query_sessions;
        const deadline = if (kind == .write) &self.foreground_write_quiet_until_ns else &self.foreground_query_quiet_until_ns;
        const delay = if (kind == .write) foreground_write_maintenance_quiet_ns else foreground_query_maintenance_quiet_ns;

        var state = sessions.load(.monotonic);
        while (true) {
            const active = state & ~foreground_overlap;
            std.debug.assert(active != 0);
            if (active > 1) {
                // Invalidate any sample already in flight, even if the
                // active count goes from one to two and back to one.
                const next = foreground_overlap | (active - 1);
                state = sessions.cmpxchgWeak(state, next, .acq_rel, .monotonic) orelse return;
                continue;
            }
            // Only a caller that overlapped needs to clear the bit.
            // A lone request still uses one RMW to finish.
            if (state != 1) {
                if (sessions.cmpxchgWeak(state, 1, .acq_rel, .monotonic)) |changed| {
                    state = changed;
                    continue;
                }
            }
            deadline.store(self.quietWindowNowNs() +| delay, .release);
            state = sessions.cmpxchgStrong(1, 0, .release, .monotonic) orelse return;
        }
    }

    pub fn finishForegroundQuery(self: *ResourceManager) void {
        self.finishForegroundSession(.query);
    }

    pub const ForegroundWriteLease = struct {
        manager: ?*ResourceManager = null,

        pub fn release(self: *ForegroundWriteLease) void {
            const manager = self.manager orelse return;
            manager.finishForegroundSession(.write);
            self.manager = null;
        }
    };

    /// Marks only the latency-sensitive mutation portion of a request. Callers
    /// release this lease immediately after primary WAL publication, before
    /// any explicit full-index visibility wait.
    pub fn beginForegroundWrite(self: *ResourceManager) ForegroundWriteLease {
        _ = self.foreground_write_sessions.fetchAdd(1, .release);
        return .{ .manager = self };
    }

    fn denseSearchGrantBytes(self: *const ResourceManager, requested_bytes: u64) u64 {
        const capacity = self.dense_search_bandwidth_capacity_bytes;
        if (capacity == 0) return 0;
        return @min(@max(requested_bytes, 1), capacity);
    }

    fn canGrantDenseSearchLocked(self: *const ResourceManager, bytes: u64) bool {
        return bytes <= self.dense_search_bandwidth_capacity_bytes -| self.dense_search_active_bytes;
    }

    fn noteDenseSearchGrantLocked(self: *ResourceManager, bytes: u64) void {
        self.dense_search_active_bytes += bytes;
        self.dense_search_active_queries += 1;
        self.dense_search_peak_active_bytes = @max(self.dense_search_peak_active_bytes, self.dense_search_active_bytes);
        self.dense_search_peak_active_queries = @max(self.dense_search_peak_active_queries, self.dense_search_active_queries);
        self.dense_search_admissions +|= 1;
    }

    fn admitDenseSearchWaitersLocked(self: *ResourceManager) void {
        while (self.dense_search_waiters.head) |head| {
            if (!self.canGrantDenseSearchLocked(head.payload.bytes)) return;
            const waiter = self.dense_search_waiters.pop().?;
            self.dense_search_queued_queries.store(self.dense_search_queued_queries.load(.monotonic) - 1, .release);
            self.noteDenseSearchGrantLocked(waiter.payload.bytes);
            waiter.payload.queue_ns = platform_time.monotonicNs() -| waiter.payload.enqueued_ns;
            self.dense_search_wait_ns +|= waiter.payload.queue_ns;
            waiter.handoff.publish();
        }
    }

    fn cancelDenseSearchWaiter(self: *ResourceManager, waiter: *DenseSearchWaiter) void {
        lockAtomic(&self.dense_search_admission_mutex);
        defer self.dense_search_admission_mutex.unlock();
        if (waiter.handoff.isAdmitted()) {
            // Cancellation was observed before grant but lost the queue-lock
            // race. No lease escapes: return its charge here exactly once.
            std.debug.assert(self.dense_search_active_queries > 0);
            std.debug.assert(self.dense_search_active_bytes >= waiter.payload.bytes);
            self.dense_search_active_queries -= 1;
            self.dense_search_active_bytes -= waiter.payload.bytes;
        } else {
            const removed = self.dense_search_waiters.remove(waiter);
            std.debug.assert(removed);
            self.dense_search_queued_queries.store(self.dense_search_queued_queries.load(.monotonic) - 1, .release);
            self.dense_search_wait_ns +|= platform_time.monotonicNs() -| waiter.payload.enqueued_ns;
        }
        self.dense_search_cancellations +|= 1;
        self.admitDenseSearchWaitersLocked();
    }

    /// Acquire a fair node-wide permit for the estimated candidate bytes one
    /// dense search will scan. Waiters must not hold mutable index/cache locks
    /// or a publication fence. Native two-phase searches may retain immutable
    /// generation leases and separately budgeted request scratch. Oversized searches consume the
    /// whole budget and therefore retain correctness progress without letting
    /// smaller requests starve them indefinitely.
    pub fn acquireDenseSearchBandwidth(
        self: *ResourceManager,
        requested_bytes: u64,
        cancellation: ?DenseSearchCancellation,
        wait_io: ?std.Io,
    ) !DenseSearchAdmissionLease {
        const bytes = self.denseSearchGrantBytes(requested_bytes);
        if (bytes == 0) return .{};
        if (cancellation) |token| {
            if (token.is_cancelled(token.ptr)) return error.Cancelled;
        }

        lockAtomic(&self.dense_search_admission_mutex);
        if (self.dense_search_waiters.head == null and self.canGrantDenseSearchLocked(bytes)) {
            self.noteDenseSearchGrantLocked(bytes);
            self.dense_search_admission_mutex.unlock();
            return .{ .manager = self, .bytes = bytes };
        }
        var waiter = DenseSearchWaiter{
            .payload = .{ .bytes = bytes, .enqueued_ns = platform_time.monotonicNs() },
            .handoff = .{ .io = wait_io },
        };
        self.dense_search_waiters.enqueue(&waiter);
        const queued = self.dense_search_queued_queries.load(.monotonic) + 1;
        self.dense_search_queued_queries.store(queued, .release);
        self.dense_search_peak_queued_queries = @max(self.dense_search_peak_queued_queries, queued);
        self.dense_search_waits +|= 1;
        self.dense_search_admission_mutex.unlock();

        waiter.handoff.wait(cancellation) catch |err| {
            self.cancelDenseSearchWaiter(&waiter);
            return err;
        };
        return .{ .manager = self, .bytes = bytes, .queue_ns = waiter.payload.queue_ns };
    }

    fn releaseDenseSearchBandwidth(self: *ResourceManager, bytes: u64) void {
        if (bytes == 0) return;
        lockAtomic(&self.dense_search_admission_mutex);
        std.debug.assert(self.dense_search_active_queries > 0);
        std.debug.assert(self.dense_search_active_bytes >= bytes);
        self.dense_search_active_queries -= 1;
        self.dense_search_active_bytes -= bytes;
        self.admitDenseSearchWaitersLocked();
        self.dense_search_admission_mutex.unlock();
    }

    pub fn denseSearchAdmissionStats(self: *ResourceManager) DenseSearchAdmissionStats {
        lockAtomic(&self.dense_search_admission_mutex);
        defer self.dense_search_admission_mutex.unlock();
        return .{
            .capacity_bytes = self.dense_search_bandwidth_capacity_bytes,
            .active_bytes = self.dense_search_active_bytes,
            .peak_active_bytes = self.dense_search_peak_active_bytes,
            .active_queries = self.dense_search_active_queries,
            .peak_active_queries = self.dense_search_peak_active_queries,
            .queued_queries = self.dense_search_queued_queries.load(.monotonic),
            .peak_queued_queries = self.dense_search_peak_queued_queries,
            .admissions = self.dense_search_admissions,
            .waits = self.dense_search_waits,
            .cancellations = self.dense_search_cancellations,
            .wait_ns = self.dense_search_wait_ns,
        };
    }

    /// Expensive optional rewrites need a longer idle interval than a
    /// short maintenance turn. Use the same session handoff and timestamp
    /// without extending the quiet period for other maintenance.
    pub fn recentReadDemand(self: *const ResourceManager, at: u64, interval_ns: u64) bool {
        if (self.storage_io.readPressure() or self.foreground_query_sessions.load(.acquire) != 0) return true;
        const until = self.foreground_query_quiet_until_ns.load(.acquire);
        if (until == 0) return false;
        const last = until -| foreground_query_maintenance_quiet_ns;
        return at -| last < interval_ns;
    }

    pub fn shouldDeferOptionalMaintenanceForForegroundTraffic(self: *const ResourceManager) bool {
        return self.maintenancePressure() != .idle;
    }

    pub const MaintenancePressure = @import("posting_checkpoint_pause.zig").Pressure;

    // Report the highest priority reason. Query and write include their
    // quiet intervals. A concurrent writer never masks a waiting read.
    pub fn maintenancePressure(self: *const ResourceManager) MaintenancePressure {
        if (self.storage_io.readPressure()) return .read_queue;
        if (self.foreground_query_sessions.load(.acquire) != 0) return .query;
        if (self.quietWindowNowNs() < self.foreground_query_quiet_until_ns.load(.acquire)) return .query_quiet;
        if (self.shouldDeferPostingRefreshForForegroundWrites()) return .write;
        return .idle;
    }

    /// A small posting refresh admitted through the DB's nonblocking apply
    /// fence may use a gap between queries without waiting for a query-quiet
    /// interval that a steady serving workload might never provide.
    pub fn shouldDeferPostingRefreshForForegroundWrites(self: *const ResourceManager) bool {
        if (self.foreground_write_sessions.load(.acquire) != 0) return true;
        return self.quietWindowNowNs() < self.foreground_write_quiet_until_ns.load(.acquire);
    }

    /// Soft compaction builders call this at bounded work intervals. Each
    /// pause is capped: a compaction selected before hard pressure developed
    /// must continue making progress even under a sustained query stream.
    pub fn yieldOptionalMaintenanceForForegroundQuery(self: *const ResourceManager) void {
        const deadline_ns = platform_time.monotonicNs() +| foreground_query_compaction_yield_max_ns;
        while (self.shouldDeferOptionalMaintenanceForForegroundTraffic()) {
            if (self.physical_maintenance_stopping.load(.acquire)) return;
            if (platform_time.monotonicNs() >= deadline_ns) return;
            platform_time.yieldBriefly();
        }
    }

    pub fn queryEmbeddingPolicy(self: *const ResourceManager) QueryEmbeddingPolicy {
        return .{
            .enabled = self.query_embedding_cache_budget.max_bytes != 0 and self.query_embedding_cache_ttl_ns != 0,
            .ttl_ns = self.query_embedding_cache_ttl_ns,
            .max_inflight = self.query_embedding_max_inflight,
        };
    }

    pub fn recordIndexRepairActivation(self: *ResourceManager, pause_ns: u64, budget_ns: u64) void {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        self.index_repair_activation.attempts +|= 1;
        if (pause_ns > budget_ns) self.index_repair_activation.overruns +|= 1;
        self.index_repair_activation.last_pause_ns = pause_ns;
        self.index_repair_activation.max_pause_ns = @max(self.index_repair_activation.max_pause_ns, pause_ns);
        self.index_repair_activation.last_budget_ns = budget_ns;
    }

    pub fn indexRepairActivationStats(self: *ResourceManager) IndexRepairActivationStats {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        return self.index_repair_activation;
    }

    /// Process-lifetime retry counters for the provisioned storage domain.
    /// Per-DB executors can be evicted and reopened, so Prometheus counters
    /// must be owned by this longer-lived manager instead of those executors.
    pub fn recordDerivedRecoverableRetry(self: *ResourceManager, err: anyerror) void {
        self.derived_recoverable_retry_counters.record(err);
    }

    pub fn derivedRecoverableRetryStats(self: *const ResourceManager) DerivedRecoverableRetryStats {
        return self.derived_recoverable_retry_counters.snapshot();
    }

    /// Reports whether replay of `owner`'s `index_name` window ending at
    /// `sequence` has now failed with `error.ReplayDocumentNotVisible` more
    /// times in a row than `ANTFLY_REPLAY_DOCUMENT_NOT_VISIBLE_MAX_RETRIES`
    /// allows. The caller is expected to treat this as "stop waiting for the
    /// still-missing documents in this window" rather than retrying again --
    /// see ReplayNotVisibleTracker's doc comment. `owner` must distinguish
    /// this storage owner from any other that might have a same-named index
    /// or coincidentally be at the same sequence (see ReplayOwnerId).
    pub fn shouldEscalateReplayDocumentNotVisible(self: *ResourceManager, owner: ReplayOwnerId, index_name: []const u8, sequence: u64) bool {
        return self.replay_not_visible_tracker.recordFailure(self.identity_allocator, owner, index_name, sequence, replayDocumentNotVisibleMaxRetries());
    }

    /// Clears escalation tracking for `owner`'s `index_name` window ending
    /// at `sequence` once it has actually applied successfully.
    pub fn clearReplayDocumentNotVisibleEscalation(self: *ResourceManager, owner: ReplayOwnerId, index_name: []const u8, sequence: u64) void {
        self.replay_not_visible_tracker.recordSuccess(owner, index_name, sequence);
    }

    /// Records that one document in `owner`'s `index_name` was given up on
    /// by replay (its content will never arrive) rather than indexed.
    /// Surfaced through
    /// `replayDocumentNotVisibleSkippedTotal`/`...All`/`snapshotReplayDocumentNotVisibleSkipped`
    /// for index status and /metrics.
    pub fn recordReplayDocumentNotVisibleSkipped(self: *ResourceManager, owner: ReplayOwnerId, index_name: []const u8) void {
        self.replay_not_visible_tracker.recordSkipped(self.identity_allocator, owner, index_name);
    }

    /// Cumulative documents `owner`'s `index_name` has ever given up on via
    /// bounded replay-document-not-visible escalation.
    pub fn replayDocumentNotVisibleSkippedTotal(self: *ResourceManager, owner: ReplayOwnerId, index_name: []const u8) u64 {
        return self.replay_not_visible_tracker.skippedTotal(owner, index_name);
    }

    /// Sum of `replayDocumentNotVisibleSkippedTotal` across every owner and
    /// index, for a single process-wide /metrics counter.
    pub fn replayDocumentNotVisibleSkippedTotalAll(self: *ResourceManager) u64 {
        return self.replay_not_visible_tracker.skippedTotalAll();
    }

    /// Per-index breakdown (summed across owners) for a labeled /metrics
    /// sample. The caller frees each entry's `index_name` and the returned
    /// slice.
    pub fn snapshotReplayDocumentNotVisibleSkipped(self: *ResourceManager, alloc: std.mem.Allocator) ![]IndexReplayDocumentNotVisibleSkipped {
        return self.replay_not_visible_tracker.snapshotSkipped(alloc);
    }

    /// Removes every tracked replay-document-not-visible window and skip
    /// count for `owner`. Callers must invoke this when the owner (its
    /// IndexManager/DB) closes, so this process-wide tracker cannot grow
    /// without bound across DB/table open-close churn.
    pub fn removeReplayNotVisibleOwner(self: *ResourceManager, owner: ReplayOwnerId) void {
        self.replay_not_visible_tracker.removeOwner(self.identity_allocator, owner);
    }

    /// Install the capacity source for this manager's storage domain.
    ///
    /// A source is part of the manager's lifetime contract: DBs copy the
    /// callback when they open and reservations are coordinated by its domain
    /// identity. Replacing it at runtime could split one physical domain into
    /// inconsistent admission views, so installation is immutable. Repeating
    /// the exact same installation is harmless and supports idempotent runtime
    /// composition.
    pub fn installCapacitySource(self: *ResourceManager, source: CapacitySource) !void {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        if (self.capacity_source) |existing| {
            if (existing.ptr == source.ptr and
                existing.domain_id == source.domain_id and
                existing.observe == source.observe)
            {
                return;
            }
            return error.CapacitySourceAlreadyInstalled;
        }
        if (self.capacity_domains.count() != 0) return error.CapacitySourceInstalledAfterAdmission;
        self.capacity_source = source;
    }

    pub fn capacitySource(self: *ResourceManager) ?CapacitySource {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        return self.capacity_source;
    }

    /// Required only for managers that have admitted capacity reservations.
    /// Owners must call this after all reservations have been released.
    ///
    /// Observations are manager-owned accounting snapshots rather than leases:
    /// destroying the manager is the terminal cancellation boundary for any
    /// observer that was not explicitly reconciled to zero. This matters for
    /// shutdown and failed-open paths, where the observed allocation and its
    /// manager are torn down together and there is no later consumer of the
    /// ledger. Reservation handles remain strict because they can outlive the
    /// backing allocation and must be released before their manager.
    pub fn deinit(self: *ResourceManager, alloc: std.mem.Allocator) void {
        self.dense_checkpoint_ready.assertUnbound();
        self.dense_rerank_admission.assertIdle();
        self.dense_driver_admission.assertIdle();
        if (self.native_chunks.load(.acquire)) |owner| owner.deinit();
        if (self.dense_projection_pages.load(.acquire)) |cache| cache.deinit();
        if (self.dense_read_extra_tasks.load(.acquire) != 0)
            @panic("resource manager deinitialized with active dense read workers");
        lockAtomic(&self.dense_search_admission_mutex);
        if (self.dense_search_active_queries != 0 or self.dense_search_waiters.head != null)
            @panic("resource manager deinitialized with active dense search admission");
        self.dense_search_admission_mutex.unlock();

        _ = alloc;
        lockAtomic(&self.reclaimer_mutex);
        for (self.reclaimers.items) |slot| {
            if (slot.identity != 0 or slot.in_flight != 0)
                @panic("resource manager deinitialized with live reclaimers");
        }
        self.reclaimers.deinit(self.identity_allocator);
        self.reclaimers = .empty;
        self.reclaimer_mutex.unlock();

        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        var it = self.capacity_domains.valueIterator();
        while (it.next()) |domain| {
            if (domain.reserved_bytes != 0)
                @panic("resource manager deinitialized with live capacity reservations");
        }
        if (self.reservation_identities.count() != 0)
            @panic("resource manager deinitialized with live reservations");
        if (self.batch_reservation_identities.count() != 0)
            @panic("resource manager deinitialized with live batch reservations");
        self.capacity_domains.deinit(self.identity_allocator);
        self.capacity_domains = .empty;
        self.reservation_identities.deinit(self.identity_allocator);
        self.reservation_identities = .empty;
        self.batch_reservation_identities.deinit(self.identity_allocator);
        self.batch_reservation_identities = .empty;
        self.observer_identities.deinit(self.identity_allocator);
        self.observer_identities = .empty;
        self.replay_not_visible_tracker.deinit(self.identity_allocator);
        self.replay_not_visible_tracker = .{};
    }

    pub fn reserveCapacity(
        self: *ResourceManager,
        alloc: std.mem.Allocator,
        domain_id: CapacityDomainId,
        bytes: u64,
        observation: CapacityObservation,
        now_ns: u64,
    ) !CapacityReservation {
        _ = alloc;
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        const entry = try self.capacity_domains.getOrPut(self.identity_allocator, domain_id);
        if (!entry.found_existing) entry.value_ptr.* = .{};
        const domain = entry.value_ptr;
        self.observeCapacityLocked(domain, observation);
        domain.last_safety_floor_bytes = self.capacitySafetyFloorLocked(observation);
        if (observation.stale(now_ns)) {
            domain.stale_observations +|= 1;
            domain.denials +|= 1;
            return error.CapacityObservationStale;
        }
        const next = std.math.add(u64, domain.reserved_bytes, bytes) catch {
            domain.denials +|= 1;
            return error.CapacityUnavailable;
        };
        if (!self.capacityFitsLocked(next, observation)) {
            domain.denials +|= 1;
            return error.CapacityUnavailable;
        }
        domain.reserved_bytes = next;
        domain.peak_reserved_bytes = @max(domain.peak_reserved_bytes, next);
        domain.reservations +|= 1;
        return .{ .manager = self, .domain_id = domain_id, .bytes = bytes };
    }

    fn growCapacityReservation(
        self: *ResourceManager,
        domain_id: CapacityDomainId,
        additional_bytes: u64,
        observation: CapacityObservation,
        now_ns: u64,
    ) !void {
        if (additional_bytes == 0) return;
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const domain = self.capacity_domains.getPtr(domain_id) orelse return error.CapacityReservationReleased;
        self.observeCapacityLocked(domain, observation);
        domain.last_safety_floor_bytes = self.capacitySafetyFloorLocked(observation);
        if (observation.stale(now_ns)) {
            domain.stale_observations +|= 1;
            domain.denials +|= 1;
            domain.growth_denials +|= 1;
            return error.CapacityObservationStale;
        }
        const next = std.math.add(u64, domain.reserved_bytes, additional_bytes) catch {
            domain.denials +|= 1;
            domain.growth_denials +|= 1;
            return error.CapacityUnavailable;
        };
        if (!self.capacityFitsLocked(next, observation)) {
            domain.denials +|= 1;
            domain.growth_denials +|= 1;
            return error.CapacityUnavailable;
        }
        domain.reserved_bytes = next;
        domain.peak_reserved_bytes = @max(domain.peak_reserved_bytes, next);
    }

    fn revalidateCapacityReservation(
        self: *ResourceManager,
        domain_id: CapacityDomainId,
        observation: CapacityObservation,
        now_ns: u64,
    ) !void {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const domain = self.capacity_domains.getPtr(domain_id) orelse return error.CapacityReservationReleased;
        self.observeCapacityLocked(domain, observation);
        domain.last_safety_floor_bytes = self.capacitySafetyFloorLocked(observation);
        if (observation.stale(now_ns)) {
            domain.stale_observations +|= 1;
            domain.denials +|= 1;
            domain.growth_denials +|= 1;
            return error.CapacityObservationStale;
        }
        if (!self.capacityFitsLocked(domain.reserved_bytes, observation)) {
            domain.denials +|= 1;
            domain.growth_denials +|= 1;
            return error.CapacityUnavailable;
        }
    }

    fn capacityReservationFits(
        self: *ResourceManager,
        domain_id: CapacityDomainId,
        observation: CapacityObservation,
        now_ns: u64,
    ) !bool {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const domain = self.capacity_domains.getPtr(domain_id) orelse return error.CapacityReservationReleased;
        self.observeCapacityLocked(domain, observation);
        domain.last_safety_floor_bytes = self.capacitySafetyFloorLocked(observation);
        if (observation.stale(now_ns)) {
            // Staleness cannot be corrected by reconciling materialized bytes;
            // it is a real fail-closed admission event.
            domain.stale_observations +|= 1;
            domain.denials +|= 1;
            domain.growth_denials +|= 1;
            return error.CapacityObservationStale;
        }
        return self.capacityFitsLocked(domain.reserved_bytes, observation);
    }

    fn releaseCapacity(self: *ResourceManager, domain_id: CapacityDomainId, bytes: u64) void {
        if (bytes == 0) return;
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const domain = self.capacity_domains.getPtr(domain_id) orelse unreachable;
        std.debug.assert(domain.reserved_bytes >= bytes);
        domain.reserved_bytes -= bytes;
    }

    fn observeCapacityLocked(_: *ResourceManager, domain: *MutableCapacityDomain, observation: CapacityObservation) void {
        domain.last_available_bytes = observation.available_bytes;
        domain.last_capacity_bytes = observation.capacity_bytes;
        domain.last_observed_at_ns = observation.observed_at_ns;
    }

    fn capacityFitsLocked(self: *ResourceManager, reserved_bytes: u64, observation: CapacityObservation) bool {
        const available = observation.available_bytes orelse return true;
        return reserved_bytes <= available -| self.capacitySafetyFloorLocked(observation);
    }

    fn capacitySafetyFloorLocked(self: *ResourceManager, observation: CapacityObservation) u64 {
        var floor = self.disk_safety_floor_bytes;
        if (self.disk_safety_floor_divisor != 0) {
            if (observation.capacity_bytes) |capacity| {
                var proportional = capacity / self.disk_safety_floor_divisor;
                if (self.disk_safety_floor_max_bytes != 0) {
                    proportional = @min(proportional, self.disk_safety_floor_max_bytes);
                }
                floor = @max(floor, proportional);
            }
        }
        return floor;
    }

    pub fn capacityStats(self: *ResourceManager) CapacityStats {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        var out = CapacityStats{ .domain_count = self.capacity_domains.count() };
        var it = self.capacity_domains.valueIterator();
        while (it.next()) |domain| {
            out.reserved_bytes +|= domain.reserved_bytes;
            out.peak_reserved_bytes +|= domain.peak_reserved_bytes;
            out.reservations +|= domain.reservations;
            out.denials +|= domain.denials;
            out.growth_denials +|= domain.growth_denials;
            out.stale_observations +|= domain.stale_observations;
        }
        return out;
    }

    /// Attribute the deficit to an index only when the volume is unambiguous.
    pub fn singleDomainFloorShortfall(self: *ResourceManager) ?u64 {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        if (self.capacity_domains.count() != 1) return null;
        var it = self.capacity_domains.valueIterator();
        const domain = it.next().?;
        const free = domain.last_available_bytes orelse return null;
        return (domain.last_safety_floor_bytes +| domain.reserved_bytes) -| free;
    }

    pub fn capacityDomainStats(self: *ResourceManager, alloc: std.mem.Allocator) ![]CapacityDomainStats {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const out = try alloc.alloc(CapacityDomainStats, self.capacity_domains.count());
        var index: usize = 0;
        var it = self.capacity_domains.iterator();
        while (it.next()) |entry| : (index += 1) {
            const domain = entry.value_ptr.*;
            out[index] = .{
                .domain_id = entry.key_ptr.*,
                .reserved_bytes = domain.reserved_bytes,
                .peak_reserved_bytes = domain.peak_reserved_bytes,
                .reservations = domain.reservations,
                .denials = domain.denials,
                .growth_denials = domain.growth_denials,
                .stale_observations = domain.stale_observations,
                .last_available_bytes = domain.last_available_bytes,
                .last_capacity_bytes = domain.last_capacity_bytes,
                .last_safety_floor_bytes = domain.last_safety_floor_bytes,
                .floor_shortfall_bytes = if (domain.last_available_bytes) |free| (domain.last_safety_floor_bytes +| domain.reserved_bytes) -| free else null,
                .last_observed_at_ns = domain.last_observed_at_ns,
            };
        }
        return out;
    }

    pub fn derivedBacklogLimits(self: *const ResourceManager) DerivedBacklogLimits {
        return .{
            .high_sequences = self.derived_backlog_high_sequences,
            .resume_sequences = self.derived_backlog_resume_sequences,
            .throttle_window_sequences = self.derived_backlog_throttle_window_sequences,
        };
    }

    pub const ClassifiedBatchReserveError = error{
        DuplicateResourceSlice,
        ResourceRequestTooLarge,
        ResourceTemporarilyUnavailable,
    };

    fn normalizeSliceAmounts(
        amounts: []const SliceAmount,
    ) error{DuplicateResourceSlice}![slice_count]u64 {
        var normalized = @as([slice_count]u64, @splat(0));
        for (amounts) |amount| {
            if (amount.bytes == 0) continue;
            const index = sliceIndex(amount.slice);
            if (normalized[index] != 0) return error.DuplicateResourceSlice;
            normalized[index] = amount.bytes;
        }
        return normalized;
    }

    fn hostChargeForAmounts(amounts: []const SliceAmount) ClassifiedBatchReserveError!u64 {
        var total: u64 = 0;
        for (amounts) |amount| {
            total = std.math.add(u64, total, amount.bytes) catch
                return error.ResourceRequestTooLarge;
        }
        return total;
    }

    fn commitMemoryLocked(self: *ResourceManager, next: u64) void {
        self.memory.used_bytes = next;
        self.memory.peak_bytes = @max(self.memory.peak_bytes, next);
        if (self.memory.budget.soft_limit_bytes > 0 and next > self.memory.budget.soft_limit_bytes)
            self.memory.soft_limit_events +|= 1;
    }

    fn checkMemoryLocked(self: *ResourceManager, additional_bytes: u64) !u64 {
        const next = std.math.add(u64, self.memory.used_bytes, additional_bytes) catch {
            self.memory.hard_limit_rejections +|= 1;
            return error.ResourceBudgetExceeded;
        };
        if (self.memory.budget.hard_limit_bytes > 0 and next > self.memory.budget.hard_limit_bytes) {
            self.memory.hard_limit_rejections +|= 1;
            return error.ResourceBudgetExceeded;
        }
        return next;
    }

    fn issueIdentityLocked(self: *ResourceManager) u64 {
        var identity = self.next_identity;
        while (identity == 0 or
            self.reservation_identities.contains(identity) or
            self.batch_reservation_identities.contains(identity))
        {
            identity +%= 1;
        }
        self.next_identity = identity +% 1;
        if (self.next_identity == 0) self.next_identity = 1;
        return identity;
    }

    fn registerReservationIdentityLocked(
        self: *ResourceManager,
        slice: Slice,
        bytes: u64,
        host_charge: bool,
    ) !u64 {
        const identity = self.issueIdentityLocked();
        try self.reservation_identities.put(
            self.identity_allocator,
            identity,
            .{ .slice = slice, .bytes = bytes, .host_charge = host_charge },
        );
        return identity;
    }

    fn reservationIdentityLocked(
        self: *ResourceManager,
        reservation: *Reservation,
    ) !*ReservationIdentity {
        if (reservation.identity == 0) {
            if (reservation.bytes != 0) {
                self.memory.accounting_errors +|= 1;
                return error.ResourceAccountingMismatch;
            }
            reservation.identity = try self.registerReservationIdentityLocked(
                reservation.slice,
                0,
                reservation.host_charge,
            );
        }
        const owned = self.reservation_identities.getPtr(reservation.identity) orelse {
            self.memory.accounting_errors +|= 1;
            return error.ReservationReleased;
        };
        if (owned.slice != reservation.slice or owned.bytes != reservation.bytes or owned.host_charge != reservation.host_charge) {
            self.memory.accounting_errors +|= 1;
            return error.ResourceAccountingMismatch;
        }
        return owned;
    }

    /// Atomically reserve several independent slices while distinguishing a
    /// request that can never fit from temporary contention with reservations
    /// already held by other work.
    ///
    /// The intrinsic-size pass deliberately precedes the contention pass so a
    /// multi-slice request has a stable classification independent of slice
    /// order. Both passes and the commit occur under one lock.
    pub fn reserveBatchClassified(
        self: *ResourceManager,
        amounts: []const SliceAmount,
    ) ClassifiedBatchReserveError!BatchReservation {
        const host_charge_bytes = try hostChargeForAmounts(amounts);
        return self.reserveBatchClassifiedWithHostCharge(amounts, host_charge_bytes);
    }

    /// Reserve logical slices while charging only their physical host-memory
    /// component to the process aggregate. This is used by bridges whose
    /// logical metrics include accelerator bytes; ordinary callers should use
    /// `reserveBatchClassified`, which charges the full batch.
    pub fn reserveBatchClassifiedWithHostCharge(
        self: *ResourceManager,
        amounts: []const SliceAmount,
        host_charge_bytes: u64,
    ) ClassifiedBatchReserveError!BatchReservation {
        return self.reserveBatchClassifiedWithHostChargeOnce(amounts, host_charge_bytes) catch |err| {
            if (err != error.ResourceTemporarilyUnavailable) return err;
            const requester = blk: {
                for (amounts) |amount| switch (amount.slice) {
                    .hbc_node_metadata_cache, .lsm_block_table_cache => {},
                    else => break :blk amount.slice,
                };
                break :blk if (amounts.len == 0) Slice.dense_apply_working_set else amounts[0].slice;
            };
            if (self.reclaimForAllocation(requester, host_charge_bytes) == 0) return err;
            return self.reserveBatchClassifiedWithHostChargeOnce(amounts, host_charge_bytes);
        };
    }

    fn reserveBatchClassifiedWithHostChargeOnce(
        self: *ResourceManager,
        amounts: []const SliceAmount,
        host_charge_bytes: u64,
    ) ClassifiedBatchReserveError!BatchReservation {
        const normalized = try normalizeSliceAmounts(amounts);

        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        const memory_hard_limit = self.memory.budget.hard_limit_bytes;
        if (memory_hard_limit > 0 and host_charge_bytes > memory_hard_limit) {
            self.memory.hard_limit_rejections +|= 1;
            return error.ResourceRequestTooLarge;
        }

        for (amounts) |amount| {
            if (amount.bytes == 0) continue;
            const state = &self.slices[sliceIndex(amount.slice)];
            const hard_limit = state.budget.hard_limit_bytes;
            if (hard_limit > 0 and amount.bytes > hard_limit) {
                state.hard_limit_rejections +|= 1;
                return error.ResourceRequestTooLarge;
            }
        }

        const next_memory = std.math.add(u64, self.memory.used_bytes, host_charge_bytes) catch {
            self.memory.hard_limit_rejections +|= 1;
            return error.ResourceTemporarilyUnavailable;
        };
        if (memory_hard_limit > 0 and next_memory > memory_hard_limit) {
            self.memory.hard_limit_rejections +|= 1;
            return error.ResourceTemporarilyUnavailable;
        }

        for (amounts) |amount| {
            if (amount.bytes == 0) continue;
            const state = &self.slices[sliceIndex(amount.slice)];
            const next = std.math.add(u64, state.used_bytes, amount.bytes) catch {
                state.hard_limit_rejections +|= 1;
                return error.ResourceTemporarilyUnavailable;
            };
            if (state.budget.hard_limit_bytes > 0 and next > state.budget.hard_limit_bytes) {
                state.hard_limit_rejections +|= 1;
                return error.ResourceTemporarilyUnavailable;
            }
        }

        const identity = self.issueIdentityLocked();
        self.batch_reservation_identities.put(
            self.identity_allocator,
            identity,
            .{
                .amounts = normalized,
                .host_charge_bytes = host_charge_bytes,
            },
        ) catch {
            self.memory.hard_limit_rejections +|= 1;
            return error.ResourceTemporarilyUnavailable;
        };

        for (amounts) |amount| {
            if (amount.bytes == 0) continue;
            const state = &self.slices[sliceIndex(amount.slice)];
            state.used_bytes += amount.bytes;
            state.peak_bytes = @max(state.peak_bytes, state.used_bytes);
            if (state.budget.soft_limit_bytes > 0 and state.used_bytes > state.budget.soft_limit_bytes)
                state.soft_limit_events +|= 1;
        }
        self.commitMemoryLocked(next_memory);
        self.pressure_change.advance();
        return .{
            .manager = self,
            .identity = identity,
            .amounts = normalized,
            .host_charge_bytes = host_charge_bytes,
        };
    }

    /// Compatibility wrapper for callers that do not need denial
    /// classification.
    pub fn reserveBatch(self: *ResourceManager, amounts: []const SliceAmount) !BatchReservation {
        return self.reserveBatchClassified(amounts) catch |err| switch (err) {
            error.DuplicateResourceSlice => error.DuplicateResourceSlice,
            error.ResourceRequestTooLarge,
            error.ResourceTemporarilyUnavailable,
            => error.ResourceBudgetExceeded,
        };
    }

    fn retainBatchReservation(
        self: *ResourceManager,
        reservation: *BatchReservation,
        retained: [slice_count]u64,
        retained_host_charge_bytes: u64,
    ) !void {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        const owned = self.batch_reservation_identities.getPtr(reservation.identity) orelse {
            self.memory.accounting_errors +|= 1;
            return error.ReservationReleased;
        };
        if (!std.meta.eql(owned.amounts, reservation.amounts) or
            owned.host_charge_bytes != reservation.host_charge_bytes)
        {
            self.memory.accounting_errors +|= 1;
            return error.ResourceAccountingMismatch;
        }

        if (retained_host_charge_bytes > reservation.host_charge_bytes) {
            self.memory.accounting_errors +|= 1;
            return error.InvalidReservationReduction;
        }
        inline for (0..slice_count) |index| {
            if (retained[index] > reservation.amounts[index]) {
                self.memory.accounting_errors +|= 1;
                return error.InvalidReservationReduction;
            }
        }

        const released_host = reservation.host_charge_bytes - retained_host_charge_bytes;
        if (released_host > self.memory.used_bytes) {
            self.memory.accounting_errors +|= 1;
            return error.ResourceAccountingMismatch;
        }
        inline for (0..slice_count) |index| {
            const released = reservation.amounts[index] - retained[index];
            if (released > self.slices[index].used_bytes) {
                self.memory.accounting_errors +|= 1;
                return error.ResourceAccountingMismatch;
            }
        }
        inline for (0..slice_count) |index| {
            self.slices[index].used_bytes -= reservation.amounts[index] - retained[index];
        }
        self.memory.used_bytes -= released_host;
        reservation.amounts = retained;
        reservation.host_charge_bytes = retained_host_charge_bytes;
        owned.amounts = retained;
        owned.host_charge_bytes = retained_host_charge_bytes;
        self.pressure_change.advance();
    }

    pub fn recordAccountingError(self: *ResourceManager) void {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        self.memory.accounting_errors +|= 1;
    }

    fn releaseBatchReservation(
        self: *ResourceManager,
        reservation: *const BatchReservation,
    ) bool {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        const owned = self.batch_reservation_identities.get(reservation.identity) orelse {
            self.memory.accounting_errors +|= 1;
            return false;
        };
        if (!std.meta.eql(owned.amounts, reservation.amounts) or
            owned.host_charge_bytes != reservation.host_charge_bytes)
        {
            self.memory.accounting_errors +|= 1;
            return false;
        }

        if (reservation.host_charge_bytes > self.memory.used_bytes) {
            self.memory.accounting_errors +|= 1;
            return false;
        }
        inline for (0..slice_count) |index| {
            if (reservation.amounts[index] > self.slices[index].used_bytes) {
                self.memory.accounting_errors +|= 1;
                return false;
            }
        }
        inline for (0..slice_count) |index|
            self.slices[index].used_bytes -= reservation.amounts[index];
        self.memory.used_bytes -= reservation.host_charge_bytes;
        _ = self.batch_reservation_identities.remove(reservation.identity);
        self.pressure_change.advance();
        return true;
    }

    pub fn reserve(self: *ResourceManager, slice: Slice, bytes: u64) !Reservation {
        return self.reserveOnce(slice, bytes) catch |err| {
            if (err != error.ResourceBudgetExceeded) return err;
            if (self.reclaimForAllocation(slice, bytes) == 0) return err;
            return self.reserveOnce(slice, bytes);
        };
    }

    /// Performs the final non-blocking admission check at a commit boundary.
    /// Unlike `reserve`, this never invokes reclaimers: callers may use it
    /// while holding a short mutation fence when failure still precedes WAL
    /// publication. Any slower pacing or reclamation belongs above that fence.
    pub fn reserveImmediate(self: *ResourceManager, slice: Slice, bytes: u64) !Reservation {
        return try self.reserveOnce(slice, bytes);
    }

    /// Attempt admission exactly once and never invoke a reclaimer callback.
    /// Use this while holding a storage transaction or another subsystem lock
    /// whose lock order cannot safely include arbitrary cache owners.
    pub fn reserveWithoutReclaim(self: *ResourceManager, slice: Slice, bytes: u64) !Reservation {
        return self.reserveOnce(slice, bytes);
    }

    /// Atomically owns a required secondary credit and as much of the requested
    /// primary credit as currently fits. The full request gets the normal cache
    /// reclamation opportunity before the partial fallback is considered.
    ///
    /// Unlike a "leave N bytes free" calculation, both returned credits belong
    /// to this reservation until release, so concurrent work cannot consume the
    /// secondary credit between admission and allocation.
    pub fn reserveOwnedSplitAtMost(
        self: *ResourceManager,
        slice: Slice,
        requested_primary_bytes: u64,
        required_secondary_bytes: u64,
    ) !OwnedSplitReservation {
        return self.reserveOwnedSplitAtMostWithPolicy(slice, requested_primary_bytes, required_secondary_bytes, true);
    }

    /// Preserve the mandatory retained-output requirement when distinguishing
    /// permanent oversize from another owner's temporary use of the envelope.
    pub fn reserveOwnedSplitAtMostClassified(self: *ResourceManager, slice: Slice, requested_primary_bytes: u64, required_secondary_bytes: u64) !OwnedSplitReservation {
        return self.reserveOwnedSplitAtMost(slice, requested_primary_bytes, required_secondary_bytes) catch |err| {
            if (err != error.ResourceBudgetExceeded) return err;
            const minimum = std.math.add(u64, required_secondary_bytes, @intFromBool(requested_primary_bytes > 0)) catch return error.ResourceRequestTooLarge;
            return self.classifyRequestDenial(slice, minimum);
        };
    }

    /// Call only after an admission failure. Classification depends on the
    /// request's own demand and immutable limits, never on a racy usage sample.
    pub fn classifyRequestDenial(self: *ResourceManager, slice: Slice, bytes: u64) error{ ResourceRequestTooLarge, ResourceTemporarilyUnavailable } {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const limit = self.slices[sliceIndex(slice)].budget.hard_limit_bytes;
        const host_limit = self.memory.budget.hard_limit_bytes;
        return if ((limit != 0 and bytes > limit) or (host_limit != 0 and bytes > host_limit)) error.ResourceRequestTooLarge else error.ResourceTemporarilyUnavailable;
    }

    /// Atomically grant available headroom up to the requested ceiling. Like
    /// reserveWithoutReclaim, this never calls cache owners while the caller
    /// holds another subsystem's resources. A nonzero request requires a
    /// nonzero grant; partial grants remain ordinary owned reservations.
    pub fn reserveAtMostWithoutReclaim(self: *ResourceManager, slice: Slice, requested_bytes: u64) !Reservation {
        const split = try self.reserveOwnedSplitAtMostWithPolicy(slice, requested_bytes, 0, false);
        return split.reservation;
    }

    fn reserveOwnedSplitAtMostWithPolicy(
        self: *ResourceManager,
        slice: Slice,
        requested_primary_bytes: u64,
        required_secondary_bytes: u64,
        allow_reclaim: bool,
    ) !OwnedSplitReservation {
        const requested_total = std.math.add(u64, requested_primary_bytes, required_secondary_bytes) catch
            return error.ResourceBudgetExceeded;
        if (requested_total == 0) return .{
            .reservation = .{ .manager = self, .identity = 0, .slice = slice, .bytes = 0 },
            .primary_bytes = 0,
            .secondary_bytes = 0,
        };

        if (if (allow_reclaim) self.reserve(slice, requested_total) else self.reserveWithoutReclaim(slice, requested_total)) |reservation| {
            return .{
                .reservation = reservation,
                .primary_bytes = requested_primary_bytes,
                .secondary_bytes = required_secondary_bytes,
            };
        } else |err| {
            if (err != error.ResourceBudgetExceeded) return err;
        }

        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        const state = &self.slices[sliceIndex(slice)];
        const slice_available = if (state.budget.hard_limit_bytes == 0)
            requested_total
        else
            state.budget.hard_limit_bytes -| state.used_bytes;
        const memory_available = if (self.memory.budget.hard_limit_bytes == 0)
            requested_total
        else
            self.memory.budget.hard_limit_bytes -| self.memory.used_bytes;
        const available = @min(slice_available, memory_available);
        if (available < required_secondary_bytes) return error.ResourceBudgetExceeded;
        const primary_bytes = @min(requested_primary_bytes, available - required_secondary_bytes);
        if (requested_primary_bytes > 0 and primary_bytes == 0) return error.ResourceBudgetExceeded;
        const granted = std.math.add(u64, primary_bytes, required_secondary_bytes) catch
            return error.ResourceBudgetExceeded;

        const next_slice = std.math.add(u64, state.used_bytes, granted) catch {
            state.hard_limit_rejections +|= 1;
            return error.ResourceBudgetExceeded;
        };
        const next_memory = std.math.add(u64, self.memory.used_bytes, granted) catch {
            self.memory.hard_limit_rejections +|= 1;
            return error.ResourceBudgetExceeded;
        };

        const identity = try self.registerReservationIdentityLocked(slice, granted, true);
        state.used_bytes = next_slice;
        state.peak_bytes = @max(state.peak_bytes, state.used_bytes);
        if (state.budget.soft_limit_bytes > 0 and state.used_bytes > state.budget.soft_limit_bytes)
            state.soft_limit_events +|= 1;
        self.memory.used_bytes = next_memory;
        self.memory.peak_bytes = @max(self.memory.peak_bytes, self.memory.used_bytes);
        if (self.memory.budget.soft_limit_bytes > 0 and self.memory.used_bytes > self.memory.budget.soft_limit_bytes)
            self.memory.soft_limit_events +|= 1;
        self.pressure_change.advance();
        return .{
            .reservation = .{ .manager = self, .identity = identity, .slice = slice, .bytes = granted },
            .primary_bytes = primary_bytes,
            .secondary_bytes = required_secondary_bytes,
        };
    }

    /// Optional cache advice must not wait behind foreground accounting,
    /// reclaim other owners, or race another builder across a soft limit.
    pub fn tryReserveOptional(self: *ResourceManager, slice: Slice, bytes: u64) ?Reservation {
        if (bytes == 0 or !self.mutex.tryLock()) return null;
        defer self.mutex.unlock();
        if (!self.optionalFitsLocked(slice, bytes)) return null;
        return self.reserveOnceLocked(slice, bytes) catch null;
    }

    fn optionalFitsLocked(self: *const ResourceManager, slice: Slice, bytes: u64) bool {
        const state = &self.slices[sliceIndex(slice)];
        return pressureFor(state.budget, state.used_bytes +| bytes) == .normal and
            pressureFor(self.memory.budget, self.memory.used_bytes +| bytes) == .normal;
    }

    fn reserveOnce(self: *ResourceManager, slice: Slice, bytes: u64) !Reservation {
        if (bytes == 0) return .{ .manager = self, .identity = 0, .slice = slice, .bytes = 0 };

        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        return self.reserveOnceLocked(slice, bytes);
    }

    fn reserveOnceLocked(self: *ResourceManager, slice: Slice, bytes: u64) !Reservation {
        const idx = sliceIndex(slice);
        const state = &self.slices[idx];
        const next = std.math.add(u64, state.used_bytes, bytes) catch {
            state.hard_limit_rejections += 1;
            return error.ResourceBudgetExceeded;
        };
        if (state.budget.hard_limit_bytes > 0 and next > state.budget.hard_limit_bytes) {
            state.hard_limit_rejections += 1;
            return error.ResourceBudgetExceeded;
        }
        const next_memory = try self.checkMemoryLocked(bytes);
        const identity = try self.registerReservationIdentityLocked(slice, bytes, true);
        state.used_bytes = next;
        state.peak_bytes = @max(state.peak_bytes, next);
        if (state.budget.soft_limit_bytes > 0 and next > state.budget.soft_limit_bytes) {
            state.soft_limit_events += 1;
        }
        self.commitMemoryLocked(next_memory);
        self.pressure_change.advance();
        return .{ .manager = self, .identity = identity, .slice = slice, .bytes = bytes };
    }

    /// Admits one bounded minimum-progress operation even when its working set
    /// is larger than the slice's normal hard limit. The slice must otherwise
    /// be idle, so this cannot multiply memory through concurrent oversized
    /// jobs. Usage remains fully accounted and therefore exposes hard pressure
    /// until the reservation is released.
    pub fn reserveBoundedOversizedSingle(
        self: *ResourceManager,
        slice: Slice,
        bytes: u64,
        max_hard_limit_multiple: u64,
    ) !Reservation {
        if (bytes == 0) return .{ .manager = self, .identity = 0, .slice = slice, .bytes = 0 };

        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        const state = &self.slices[sliceIndex(slice)];
        const next = std.math.add(u64, state.used_bytes, bytes) catch {
            state.hard_limit_rejections +|= 1;
            return error.ResourceBudgetExceeded;
        };
        const hard_limit = state.budget.hard_limit_bytes;
        var oversized_grant = false;
        if (hard_limit > 0 and next > hard_limit) {
            const bounded_limit = std.math.mul(u64, hard_limit, max_hard_limit_multiple) catch std.math.maxInt(u64);
            if (max_hard_limit_multiple <= 1 or state.used_bytes != 0 or bytes > bounded_limit) {
                state.hard_limit_rejections +|= 1;
                return error.ResourceBudgetExceeded;
            }
            oversized_grant = true;
        }
        // Minimum-progress exceptions are local slice policy; they may never
        // bypass the process-wide physical-memory envelope.
        const next_memory = try self.checkMemoryLocked(bytes);
        const identity = try self.registerReservationIdentityLocked(slice, bytes, true);
        if (oversized_grant) state.oversized_single_grants +|= 1;
        state.used_bytes = next;
        state.peak_bytes = @max(state.peak_bytes, next);
        if (state.budget.soft_limit_bytes > 0 and next > state.budget.soft_limit_bytes) {
            state.soft_limit_events +|= 1;
        }
        self.commitMemoryLocked(next_memory);
        self.pressure_change.advance();
        return .{ .manager = self, .identity = identity, .slice = slice, .bytes = bytes };
    }

    fn growReservationBoundedOversized(
        self: *ResourceManager,
        reservation: *Reservation,
        additional_bytes: u64,
        max_hard_limit_multiple: u64,
    ) !void {
        if (additional_bytes == 0) return;
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        try self.growReservationLocked(reservation, additional_bytes, max_hard_limit_multiple);
    }

    fn growReservationLocked(self: *ResourceManager, reservation: *Reservation, additional_bytes: u64, max_hard_limit_multiple: u64) !void {
        const owned = try self.reservationIdentityLocked(reservation);
        const state = &self.slices[sliceIndex(reservation.slice)];
        const next = std.math.add(u64, state.used_bytes, additional_bytes) catch {
            state.hard_limit_rejections +|= 1;
            return error.ResourceBudgetExceeded;
        };
        const next_reservation = std.math.add(u64, reservation.bytes, additional_bytes) catch {
            state.hard_limit_rejections +|= 1;
            return error.ResourceBudgetExceeded;
        };
        const hard_limit = state.budget.hard_limit_bytes;
        var oversized_grant = false;
        if (hard_limit > 0 and next > hard_limit) {
            const bounded_limit = std.math.mul(u64, hard_limit, max_hard_limit_multiple) catch std.math.maxInt(u64);
            const reservation_is_sole_user = state.used_bytes == reservation.bytes;
            if (max_hard_limit_multiple <= 1 or !reservation_is_sole_user or next_reservation > bounded_limit) {
                state.hard_limit_rejections +|= 1;
                return error.ResourceBudgetExceeded;
            }
            oversized_grant = reservation.bytes <= hard_limit;
        }
        const next_memory = try self.checkMemoryLocked(if (reservation.host_charge) additional_bytes else 0);
        if (oversized_grant) state.oversized_single_grants +|= 1;
        state.used_bytes = next;
        reservation.bytes = next_reservation;
        owned.bytes = next_reservation;
        state.peak_bytes = @max(state.peak_bytes, next);
        if (state.budget.soft_limit_bytes > 0 and next > state.budget.soft_limit_bytes) {
            state.soft_limit_events +|= 1;
        }
        self.commitMemoryLocked(next_memory);
        self.pressure_change.advance();
    }

    fn growReservationAmortized(
        self: *ResourceManager,
        reservation: *Reservation,
        minimum_bytes: u64,
        preferred_bytes: u64,
        max_hard_limit_multiple: u64,
        other_owner_bytes: u64,
    ) !u64 {
        if (minimum_bytes == 0) return 0;
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        const owned = try self.reservationIdentityLocked(reservation);
        const state = &self.slices[sliceIndex(reservation.slice)];
        const hard_limit = state.budget.hard_limit_bytes;
        const bounded_limit = if (hard_limit == 0)
            std.math.maxInt(u64)
        else
            std.math.mul(u64, hard_limit, max_hard_limit_multiple) catch std.math.maxInt(u64);
        const owner_bytes = std.math.add(u64, reservation.bytes, other_owner_bytes) catch return error.ResourceBudgetExceeded;
        const reservation_is_sole_user = state.used_bytes == owner_bytes;

        const Candidate = struct {
            fn allowed(
                current_used: u64,
                current_reservation: u64,
                additional: u64,
                hard: u64,
                bounded: u64,
                sole_user: bool,
                multiple: u64,
            ) bool {
                const next = std.math.add(u64, current_used, additional) catch return false;
                if (hard == 0 or next <= hard) return true;
                if (multiple <= 1 or !sole_user) return false;
                const next_reservation = std.math.add(u64, current_reservation, additional) catch return false;
                return next_reservation <= bounded;
            }
        };

        var granted = @max(minimum_bytes, preferred_bytes);
        if (!Candidate.allowed(
            state.used_bytes,
            owner_bytes,
            granted,
            hard_limit,
            bounded_limit,
            reservation_is_sole_user,
            max_hard_limit_multiple,
        )) {
            granted = minimum_bytes;
            if (!Candidate.allowed(
                state.used_bytes,
                owner_bytes,
                granted,
                hard_limit,
                bounded_limit,
                reservation_is_sole_user,
                max_hard_limit_multiple,
            )) {
                state.hard_limit_rejections +|= 1;
                return error.ResourceBudgetExceeded;
            }
        }

        const MemoryCandidate = struct {
            fn allowed(current: u64, additional: u64, hard: u64) bool {
                const next = std.math.add(u64, current, additional) catch return false;
                return hard == 0 or next <= hard;
            }
        };
        if (reservation.host_charge and !MemoryCandidate.allowed(self.memory.used_bytes, granted, self.memory.budget.hard_limit_bytes)) {
            granted = minimum_bytes;
            if (!Candidate.allowed(
                state.used_bytes,
                owner_bytes,
                granted,
                hard_limit,
                bounded_limit,
                reservation_is_sole_user,
                max_hard_limit_multiple,
            ) or !MemoryCandidate.allowed(
                self.memory.used_bytes,
                granted,
                self.memory.budget.hard_limit_bytes,
            )) {
                self.memory.hard_limit_rejections +|= 1;
                return error.ResourceBudgetExceeded;
            }
        }

        const previous_reservation = reservation.bytes;
        const next_memory = std.math.add(u64, self.memory.used_bytes, if (reservation.host_charge) granted else 0) catch unreachable;
        state.used_bytes += granted;
        reservation.bytes += granted;
        owned.bytes = reservation.bytes;
        state.peak_bytes = @max(state.peak_bytes, state.used_bytes);
        if (hard_limit > 0 and state.used_bytes > hard_limit and previous_reservation <= hard_limit)
            state.oversized_single_grants +|= 1;
        if (state.budget.soft_limit_bytes > 0 and state.used_bytes > state.budget.soft_limit_bytes)
            state.soft_limit_events +|= 1;
        self.commitMemoryLocked(next_memory);
        self.pressure_change.advance();
        return granted;
    }

    fn releaseReservation(self: *ResourceManager, reservation: *const Reservation) bool {
        if (reservation.identity == 0 and reservation.bytes == 0) return true;
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        const owned = self.reservation_identities.get(reservation.identity) orelse {
            self.memory.accounting_errors +|= 1;
            return false;
        };
        if (owned.slice != reservation.slice or owned.bytes != reservation.bytes or owned.host_charge != reservation.host_charge) {
            self.memory.accounting_errors +|= 1;
            return false;
        }
        const state = &self.slices[sliceIndex(owned.slice)];
        if (owned.bytes > state.used_bytes or (owned.host_charge and owned.bytes > self.memory.used_bytes)) {
            self.memory.accounting_errors +|= 1;
            return false;
        }
        state.used_bytes -= owned.bytes;
        if (owned.host_charge) self.memory.used_bytes -= owned.bytes;
        _ = self.reservation_identities.remove(reservation.identity);
        self.pressure_change.advance();
        return true;
    }

    fn shrinkReservation(self: *ResourceManager, reservation: *Reservation, bytes: u64) bool {
        if (bytes == 0 or reservation.bytes == 0) return true;
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const owned = self.reservation_identities.getPtr(reservation.identity) orelse {
            self.memory.accounting_errors +|= 1;
            return false;
        };
        if (owned.slice != reservation.slice or owned.bytes != reservation.bytes or owned.host_charge != reservation.host_charge) {
            self.memory.accounting_errors +|= 1;
            return false;
        }
        const released = @min(bytes, owned.bytes);
        const state = &self.slices[sliceIndex(owned.slice)];
        if (released > state.used_bytes or (owned.host_charge and released > self.memory.used_bytes)) {
            self.memory.accounting_errors +|= 1;
            return false;
        }
        state.used_bytes -= released;
        if (owned.host_charge) self.memory.used_bytes -= released;
        owned.bytes -= released;
        reservation.bytes -= released;
        self.pressure_change.advance();
        return true;
    }

    /// Reclassify an existing owner atomically without a second host charge.
    /// No allocation or callback occurs; destination slice admission still applies.
    fn reclassifyReservation(self: *ResourceManager, reservation: *Reservation, destination: Slice) !void {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const owned = self.reservation_identities.getPtr(reservation.identity) orelse return error.ReservationReleased;
        if (reservation.manager != self or reservation.released or owned.slice != reservation.slice or owned.bytes != reservation.bytes or owned.host_charge != reservation.host_charge)
            return error.ResourceAccountingMismatch;
        if (destination == reservation.slice) return;
        const source = &self.slices[sliceIndex(reservation.slice)];
        const target = &self.slices[sliceIndex(destination)];
        const next = std.math.add(u64, target.used_bytes, reservation.bytes) catch return error.ResourceBudgetExceeded;
        if (target.budget.hard_limit_bytes != 0 and next > target.budget.hard_limit_bytes) return error.ResourceBudgetExceeded;
        if (source.used_bytes < reservation.bytes) return error.ResourceAccountingMismatch;
        source.used_bytes -= reservation.bytes;
        target.used_bytes = next;
        target.peak_bytes = @max(target.peak_bytes, next);
        if (target.budget.soft_limit_bytes != 0 and next > target.budget.soft_limit_bytes) target.soft_limit_events +|= 1;
        owned.slice = destination;
        reservation.slice = destination;
        self.pressure_change.advance();
    }

    /// Move already-accounted credit between two live reservations without
    /// changing slice or host usage. This is the ownership handoff used when
    /// operation admission pre-reserves allocator headroom before the
    /// destination BudgetedAllocator exists or begins allocating.
    fn transferReservationCredit(
        self: *ResourceManager,
        source: *Reservation,
        destination: *Reservation,
        bytes: u64,
    ) !void {
        if (bytes == 0) return;
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        if (source.manager != self or destination.manager != self or
            source.slice != destination.slice or source.host_charge != destination.host_charge or source == destination or
            (source.identity != 0 and source.identity == destination.identity) or
            source.released or destination.released)
        {
            self.memory.accounting_errors +|= 1;
            return error.ResourceAccountingMismatch;
        }

        // Register an empty destination first. The insertion may rehash the
        // identity map, so acquire both entry pointers only afterwards.
        _ = try self.reservationIdentityLocked(destination);
        const source_owned = self.reservation_identities.getPtr(source.identity) orelse {
            self.memory.accounting_errors +|= 1;
            return error.ReservationReleased;
        };
        const destination_owned = self.reservation_identities.getPtr(destination.identity) orelse {
            self.memory.accounting_errors +|= 1;
            return error.ReservationReleased;
        };
        if (source_owned.slice != source.slice or source_owned.bytes != source.bytes or source_owned.host_charge != source.host_charge or
            destination_owned.slice != destination.slice or destination_owned.bytes != destination.bytes or destination_owned.host_charge != destination.host_charge or
            bytes > source.bytes)
        {
            self.memory.accounting_errors +|= 1;
            return error.ResourceAccountingMismatch;
        }
        const next_destination = std.math.add(u64, destination.bytes, bytes) catch {
            self.memory.accounting_errors +|= 1;
            return error.ResourceAccountingMismatch;
        };
        source.bytes -= bytes;
        source_owned.bytes = source.bytes;
        destination.bytes = next_destination;
        destination_owned.bytes = next_destination;
    }

    fn reconcileUsageLocked(
        self: *ResourceManager,
        slice: Slice,
        observer_id: usize,
        previous: u64,
        next: u64,
        enforce_limits: bool,
    ) !void {
        return self.reconcileUsageWithHostChargeLocked(slice, observer_id, previous, next, next, enforce_limits);
    }

    fn reconcileUsageWithHostChargeLocked(
        self: *ResourceManager,
        slice: Slice,
        observer_id: usize,
        previous: u64,
        next: u64,
        host_next: u64,
        enforce_limits: bool,
    ) !void {
        if (host_next > next) return error.ResourceAccountingMismatch;
        const key = ObserverKey{ .slice = slice, .identity = observer_id };
        var inserted = false;
        const owned = self.observer_identities.getPtr(key) orelse blk: {
            if (previous != 0) {
                self.memory.accounting_errors +|= 1;
                return error.ResourceAccountingMismatch;
            }
            if (next == 0) return;
            const entry = try self.observer_identities.getOrPut(
                self.identity_allocator,
                key,
            );
            entry.value_ptr.* = .{ .current = 0 };
            inserted = true;
            break :blk entry.value_ptr;
        };
        errdefer {
            if (inserted) _ = self.observer_identities.remove(key);
        }
        if (owned.current != previous) {
            self.memory.accounting_errors +|= 1;
            return error.ResourceAccountingMismatch;
        }

        const state = &self.slices[sliceIndex(slice)];
        if (previous > state.used_bytes or owned.host_current > self.memory.used_bytes) {
            self.memory.accounting_errors +|= 1;
            return error.ResourceAccountingMismatch;
        }
        const slice_next = std.math.add(u64, state.used_bytes - previous, next) catch
            return error.ResourceBudgetExceeded;
        const memory_next = std.math.add(u64, self.memory.used_bytes - owned.host_current, host_next) catch
            return error.ResourceBudgetExceeded;
        // Observation-only callers may report allocations that already exist,
        // but admission callers must reject growth before allocation. A
        // validated decrease is always accepted, even while the aggregate is
        // still above a hard limit, so owners can converge out of pressure.
        if (enforce_limits and (next > previous or host_next > owned.host_current)) {
            if ((state.budget.hard_limit_bytes > 0 and slice_next > state.budget.hard_limit_bytes) or
                (self.memory.budget.hard_limit_bytes > 0 and memory_next > self.memory.budget.hard_limit_bytes))
            {
                state.hard_limit_rejections +|= 1;
                if (self.memory.budget.hard_limit_bytes > 0 and memory_next > self.memory.budget.hard_limit_bytes)
                    self.memory.hard_limit_rejections +|= 1;
                return error.ResourceBudgetExceeded;
            }
        }

        const observed_host = host_next != 0 or owned.host_current != 0;
        state.used_bytes = slice_next;
        self.memory.used_bytes = memory_next;
        owned.current = next;
        owned.host_current = host_next;
        state.peak_bytes = @max(state.peak_bytes, slice_next);
        self.memory.peak_bytes = @max(self.memory.peak_bytes, memory_next);
        if (state.budget.soft_limit_bytes > 0 and slice_next > state.budget.soft_limit_bytes)
            state.soft_limit_events +|= 1;
        if (!enforce_limits and observed_host and state.budget.hard_limit_bytes > 0 and slice_next > state.budget.hard_limit_bytes)
            state.hard_limit_rejections +|= 1;
        if (self.memory.budget.soft_limit_bytes > 0 and memory_next > self.memory.budget.soft_limit_bytes)
            self.memory.soft_limit_events +|= 1;
        if (!enforce_limits and observed_host and self.memory.budget.hard_limit_bytes > 0 and memory_next > self.memory.budget.hard_limit_bytes)
            self.memory.hard_limit_rejections +|= 1;
        if (next == 0) _ = self.observer_identities.remove(key);
        self.pressure_change.advance();
    }

    /// Move construction credit into an observed retained owner atomically.
    /// Destination growth includes metadata; only its excess over transferred
    /// credit adds host usage. No reclamation callback runs under this lock.
    pub fn adoptReservationUsage(self: *ResourceManager, reservation: *Reservation, destination: Slice, current: *u64, added: u64) !void {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        if (reservation.manager != self or reservation.released or !reservation.host_charge) return error.ResourceAccountingMismatch;
        const source_owned = try self.reservationIdentityLocked(reservation);
        const credit = @min(reservation.bytes, added);
        const key: ObserverKey = .{ .slice = destination, .identity = @intFromPtr(current) };
        var inserted = false;
        const observed = self.observer_identities.getPtr(key) orelse blk: {
            if (current.* != 0) return error.ResourceAccountingMismatch;
            const entry = try self.observer_identities.getOrPut(self.identity_allocator, key);
            entry.value_ptr.* = .{ .current = 0 };
            inserted = true;
            break :blk entry.value_ptr;
        };
        errdefer {
            if (inserted) _ = self.observer_identities.remove(key);
        }
        if (observed.current != current.* or observed.host_current != observed.current) return error.ResourceAccountingMismatch;
        const source = &self.slices[sliceIndex(reservation.slice)];
        const target = &self.slices[sliceIndex(destination)];
        if (source.used_bytes < credit or self.memory.used_bytes < credit) return error.ResourceAccountingMismatch;
        const target_previous = target.used_bytes - if (reservation.slice == destination) credit else @as(u64, 0);
        const target_next = std.math.add(u64, target_previous, added) catch return error.ResourceBudgetExceeded;
        const memory_next = std.math.add(u64, self.memory.used_bytes - credit, added) catch return error.ResourceBudgetExceeded;
        const observed_next = std.math.add(u64, current.*, added) catch return error.ResourceBudgetExceeded;
        if ((target.budget.hard_limit_bytes != 0 and target_next > target.budget.hard_limit_bytes) or
            (self.memory.budget.hard_limit_bytes != 0 and memory_next > self.memory.budget.hard_limit_bytes))
        {
            target.hard_limit_rejections +|= 1;
            if (self.memory.budget.hard_limit_bytes != 0 and memory_next > self.memory.budget.hard_limit_bytes) self.memory.hard_limit_rejections +|= 1;
            return error.ResourceBudgetExceeded;
        }
        source.used_bytes -= credit;
        target.used_bytes = target_next;
        target.peak_bytes = @max(target.peak_bytes, target_next);
        if (target.budget.soft_limit_bytes != 0 and target_next > target.budget.soft_limit_bytes) target.soft_limit_events +|= 1;
        reservation.bytes -= credit;
        source_owned.bytes = reservation.bytes;
        observed.current = observed_next;
        observed.host_current = observed_next;
        current.* = observed_next;
        self.commitMemoryLocked(memory_next);
        self.pressure_change.advance();
    }

    pub fn adjustUsage(self: *ResourceManager, slice: Slice, current: *u64, next: u64) !void {
        errdefer if (builtin.link_libc) {
            if (std.c.getenv("ANTFLY_RESOURCE_ALLOCATION_DIAGNOSTICS")) |raw| {
                if (std.mem.eql(u8, std.mem.span(raw), "1")) {
                    const snapshot_stats = self.snapshot();
                    const state = snapshot_stats.slices[sliceIndex(slice)];
                    std.log.warn("observer admission denied slice={s} current={d} next={d} slice_used={d} slice_limit={d} aggregate_used={d} aggregate_limit={d}", .{ @tagName(slice), current.*, next, state.used_bytes, state.hard_limit_bytes, snapshot_stats.memory.used_bytes, snapshot_stats.memory.hard_limit_bytes });
                    std.debug.dumpCurrentStackTrace(.{});
                }
            }
        };
        self.adjustUsageOnce(slice, current, next) catch |err| {
            if (err != error.ResourceBudgetExceeded or next <= current.*) return err;
            if (self.reclaimForAllocation(slice, next - current.*) == 0) return err;
            return self.adjustUsageOnce(slice, current, next);
        };
    }

    /// Atomically admits as much of a requested observer growth as the slice
    /// and aggregate memory limits currently permit. A full admission first
    /// gets the normal reclamation opportunity; the partial fallback is
    /// selected and recorded under one lock so concurrent slice users cannot
    /// invalidate a stats-based estimate between observation and reservation.
    pub fn adjustUsageAtMost(
        self: *ResourceManager,
        slice: Slice,
        current: *u64,
        requested_additional: u64,
    ) !u64 {
        if (requested_additional == 0) return 0;
        const requested_next = std.math.add(u64, current.*, requested_additional) catch
            return error.ResourceBudgetExceeded;
        self.adjustUsage(slice, current, requested_next) catch |err| {
            if (err != error.ResourceBudgetExceeded) return err;
            return self.adjustUsageAtMostOnce(slice, current, requested_additional);
        };
        return requested_additional;
    }

    fn adjustUsageAtMostOnce(
        self: *ResourceManager,
        slice: Slice,
        current: *u64,
        requested_additional: u64,
    ) !u64 {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        const state = &self.slices[sliceIndex(slice)];
        const slice_available = if (state.budget.hard_limit_bytes == 0)
            requested_additional
        else
            state.budget.hard_limit_bytes -| state.used_bytes;
        const memory_available = if (self.memory.budget.hard_limit_bytes == 0)
            requested_additional
        else
            self.memory.budget.hard_limit_bytes -| self.memory.used_bytes;
        const granted = @min(requested_additional, @min(slice_available, memory_available));
        if (granted == 0) return error.ResourceBudgetExceeded;
        const next = std.math.add(u64, current.*, granted) catch return error.ResourceBudgetExceeded;
        try self.reconcileUsageLocked(slice, @intFromPtr(current), current.*, next, true);
        current.* = next;
        return granted;
    }

    /// Atomically moves accounting between two observer-owned contributions in
    /// the same slice. This is the ownership handoff used when a pre-admitted
    /// retained reservation becomes a live cache object: the allocation is
    /// never invisible, but it is also never double-counted in pressure or peak
    /// telemetry. The destination identity may be created on this fallible path
    /// before the object is published.
    pub fn transferUsage(
        self: *ResourceManager,
        slice: Slice,
        source: *u64,
        source_next: u64,
        destination: *u64,
        destination_next: u64,
    ) !void {
        if (source == destination) return error.InvalidArgument;
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        return self.transferUsageLocked(slice, source, source_next, destination, destination_next);
    }

    /// A voluntary eviction may detach a batch only if it can move the
    /// entire charge without waiting on foreground admission.
    pub fn tryDetachUsage(self: *ResourceManager, slice: Slice, source: *u64, destination: *u64, bytes: u64) bool {
        if (!self.mutex.tryLock()) return false;
        defer self.mutex.unlock();
        if (source == destination or bytes > source.*) return false;
        // A competing observer can consume the slot since the debt sample.
        // Decline this batch instead of resizing the ledger under the gate.
        if (destination.* == 0 and self.observer_identities.map.available == 0) return false;
        const next = std.math.add(u64, destination.*, bytes) catch return false;
        self.transferUsageLocked(slice, source, source.* - bytes, destination, next) catch return false;
        return true;
    }

    fn transferUsageLocked(
        self: *ResourceManager,
        slice: Slice,
        source: *u64,
        source_next: u64,
        destination: *u64,
        destination_next: u64,
    ) !void {
        const source_key = ObserverKey{ .slice = slice, .identity = @intFromPtr(source) };
        const destination_key = ObserverKey{ .slice = slice, .identity = @intFromPtr(destination) };
        const source_owned = self.observer_identities.get(source_key) orelse {
            self.memory.accounting_errors +|= 1;
            return error.ResourceAccountingMismatch;
        };
        if (source_owned.current != source.* or source_next > source_owned.current) {
            self.memory.accounting_errors +|= 1;
            return error.ResourceAccountingMismatch;
        }
        if (source_owned.host_current != source_owned.current) return error.ResourceAccountingMismatch;
        const destination_previous = if (self.observer_identities.get(destination_key)) |owned| blk: {
            if (owned.current != destination.* or owned.host_current != owned.current) {
                self.memory.accounting_errors +|= 1;
                return error.ResourceAccountingMismatch;
            }
            break :blk owned.current;
        } else blk: {
            if (destination.* != 0) {
                self.memory.accounting_errors +|= 1;
                return error.ResourceAccountingMismatch;
            }
            break :blk 0;
        };

        var inserted_destination = false;
        if (destination_previous == 0 and destination_next != 0 and
            !self.observer_identities.contains(destination_key))
        {
            const entry = try self.observer_identities.getOrPut(self.identity_allocator, destination_key);
            entry.value_ptr.* = .{ .current = 0 };
            inserted_destination = true;
        }
        errdefer {
            if (inserted_destination) _ = self.observer_identities.remove(destination_key);
        }

        const previous_total = std.math.add(u64, source_owned.current, destination_previous) catch {
            self.memory.accounting_errors +|= 1;
            return error.ResourceAccountingMismatch;
        };
        const next_total = std.math.add(u64, source_next, destination_next) catch
            return error.ResourceBudgetExceeded;
        const state = &self.slices[sliceIndex(slice)];
        if (previous_total > state.used_bytes or previous_total > self.memory.used_bytes) {
            self.memory.accounting_errors +|= 1;
            return error.ResourceAccountingMismatch;
        }
        const slice_next = std.math.add(u64, state.used_bytes - previous_total, next_total) catch
            return error.ResourceBudgetExceeded;
        const memory_next = std.math.add(u64, self.memory.used_bytes - previous_total, next_total) catch
            return error.ResourceBudgetExceeded;
        if (next_total > previous_total and
            ((state.budget.hard_limit_bytes > 0 and slice_next > state.budget.hard_limit_bytes) or
                (self.memory.budget.hard_limit_bytes > 0 and memory_next > self.memory.budget.hard_limit_bytes)))
        {
            state.hard_limit_rejections +|= 1;
            if (self.memory.budget.hard_limit_bytes > 0 and memory_next > self.memory.budget.hard_limit_bytes)
                self.memory.hard_limit_rejections +|= 1;
            return error.ResourceBudgetExceeded;
        }

        if (source_next == 0) {
            _ = self.observer_identities.remove(source_key);
        } else {
            self.observer_identities.getPtr(source_key).?.current = source_next;
            self.observer_identities.getPtr(source_key).?.host_current = source_next;
        }
        if (destination_next == 0) {
            _ = self.observer_identities.remove(destination_key);
        } else {
            self.observer_identities.getPtr(destination_key).?.current = destination_next;
            self.observer_identities.getPtr(destination_key).?.host_current = destination_next;
        }
        source.* = source_next;
        destination.* = destination_next;
        // A pure handoff changes neither budget. Wake blocked admissions
        // on the actual release, after the cache drops its reader fence.
        if (next_total == previous_total) return;
        state.used_bytes = slice_next;
        self.memory.used_bytes = memory_next;
        state.peak_bytes = @max(state.peak_bytes, slice_next);
        self.memory.peak_bytes = @max(self.memory.peak_bytes, memory_next);
        if (state.budget.soft_limit_bytes > 0 and slice_next > state.budget.soft_limit_bytes)
            state.soft_limit_events +|= 1;
        if (self.memory.budget.soft_limit_bytes > 0 and memory_next > self.memory.budget.soft_limit_bytes)
            self.memory.soft_limit_events +|= 1;
        self.pressure_change.advance();
    }

    /// A speculative cache fill must not evict other users or invoke a
    /// reclaim callback while its accounting lock is held.
    pub fn adjustUsageOnce(self: *ResourceManager, slice: Slice, current: *u64, next: u64) !void {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        try self.reconcileUsageLocked(slice, @intFromPtr(current), current.*, next, true);
        current.* = next;
    }

    /// Keep logical residency telemetry separate from owned host memory.
    /// File-backed mappings are reclaimable address space, not heap claims.
    pub fn observeUsageWithHostCharge(self: *ResourceManager, slice: Slice, current: *u64, next: u64, host_next: u64) void {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        self.reconcileUsageWithHostChargeLocked(slice, @intFromPtr(current), current.*, next, host_next, false) catch return;
        current.* = next;
    }

    pub fn observeUsage(self: *ResourceManager, slice: Slice, current: *u64, next: u64) void {
        _ = self.tryObserveUsage(slice, current, next);
    }

    /// Reconcile one observer-owned contribution without allowing stale input
    /// to debit bytes belonging to another observer or slice. On failure both
    /// ledgers and the caller's current value remain unchanged.
    pub fn tryObserveUsage(self: *ResourceManager, slice: Slice, current: *u64, next: u64) bool {
        if (!self.tryObserveUsageIdentity(slice, @intFromPtr(current), current.*, next))
            return false;
        current.* = next;
        return true;
    }

    /// Reconcile an owner-issued stable observer identity. ABI adapters use
    /// this form because their local hash-map values may move during growth;
    /// identity remains stable and stale previous totals still fail closed.
    pub fn tryObserveUsageIdentity(
        self: *ResourceManager,
        slice: Slice,
        observer_id: usize,
        previous: u64,
        next: u64,
    ) bool {
        if (observer_id == 0) {
            self.recordAccountingError();
            return false;
        }
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        self.reconcileUsageLocked(slice, observer_id, previous, next, false) catch {
            return false;
        };
        return true;
    }

    /// Reconcile an owner-issued stable identity as an admission operation.
    /// Growth is rejected before it crosses either the slice or aggregate hard
    /// limit. Validated shrink and teardown always remain possible so pressure
    /// cannot strand cache memory above a newly tightened limit.
    pub fn tryAdjustUsageIdentity(
        self: *ResourceManager,
        slice: Slice,
        observer_id: usize,
        previous: u64,
        next: u64,
    ) bool {
        if (observer_id == 0) {
            self.recordAccountingError();
            return false;
        }
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        self.reconcileUsageLocked(slice, observer_id, previous, next, true) catch {
            return false;
        };
        return true;
    }

    pub fn snapshot(self: *ResourceManager) Stats {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        var stats: [slice_count]SliceStats = undefined;
        inline for (std.enums.values(Slice), 0..) |slice, i| {
            const state = self.slices[i];
            stats[i] = .{
                .requested_bytes = self.requested[i].load(.monotonic),
                .name = slice.name(),
                .used_bytes = state.used_bytes,
                .peak_bytes = state.peak_bytes,
                .soft_limit_bytes = state.budget.soft_limit_bytes,
                .hard_limit_bytes = state.budget.hard_limit_bytes,
                .soft_limit_events = state.soft_limit_events,
                .hard_limit_rejections = state.hard_limit_rejections,
                .oversized_single_grants = state.oversized_single_grants,
                .pressure = pressureFor(state.budget, state.used_bytes),
                .soft_action = state.policy.soft_action,
                .hard_action = state.policy.hard_action,
            };
        }
        return .{
            .memory = .{
                .used_bytes = self.memory.used_bytes,
                .peak_bytes = self.memory.peak_bytes,
                .soft_limit_bytes = self.memory.budget.soft_limit_bytes,
                .hard_limit_bytes = self.memory.budget.hard_limit_bytes,
                .soft_limit_events = self.memory.soft_limit_events,
                .hard_limit_rejections = self.memory.hard_limit_rejections,
                .accounting_errors = self.memory.accounting_errors,
                .pressure = pressureFor(self.memory.budget, self.memory.used_bytes),
            },
            .slices = stats,
            .lifetime = self.lifetimes.snapshot(),
            .ordinal_forward = self.ordinal_maps.forward.load(.monotonic),
            .ordinal_reverse = self.ordinal_maps.reverse.load(.monotonic),
            .ordinal_limit = self.ordinal_maps.limit,
            .ordinal_bypasses = self.ordinal_maps.bypasses.load(.monotonic),
            .serving_wal = self.serving_wal.snapshot(),
            .read_trim_bytes = self.read_trim_bytes.load(.monotonic),
            .reclaim_requests = self.reclaim_requests.load(.monotonic),
            .reclaimed_bytes = self.reclaimed_bytes.load(.monotonic),
            .dense_search_admission = self.denseSearchAdmissionStats(),
            .dense_read_tasks = self.denseReadTaskStats(),
        };
    }

    pub fn sliceStats(self: *ResourceManager, slice: Slice) SliceStats {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        const state = self.slices[sliceIndex(slice)];
        var result = sliceStatsFromState(slice, state);
        result.requested_bytes = self.requested[sliceIndex(slice)].load(.monotonic);
        return result;
    }

    /// Advisory headroom for sizing a bounded unit of work. Admission still
    /// checks both limits atomically; concurrent users can consume this space.
    /// Unlike snapshot(), this avoids collecting unrelated slice statistics.
    pub fn availableAdmissionBytes(self: *ResourceManager, slice: Slice) u64 {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const state = self.slices[sliceIndex(slice)];
        const slice_available = if (state.budget.hard_limit_bytes == 0)
            std.math.maxInt(u64)
        else
            state.budget.hard_limit_bytes -| state.used_bytes;
        const memory_available = if (self.memory.budget.hard_limit_bytes == 0)
            std.math.maxInt(u64)
        else
            self.memory.budget.hard_limit_bytes -| self.memory.used_bytes;
        return @min(slice_available, memory_available);
    }

    /// Stable capacity, not momentary free space: durable transaction admission
    /// must not turn unrelated concurrent requests into permanent size limits.
    /// Zero means neither the node nor this slice has a hard limit.
    pub fn memoryHardLimitForSlice(self: *ResourceManager, slice: Slice) u64 {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        const node = self.memory.budget.hard_limit_bytes;
        const local = self.slices[sliceIndex(slice)].budget.hard_limit_bytes;
        if (node == 0) return local;
        if (local == 0) return node;
        return @min(node, local);
    }

    /// Returns the configured response for the slice's current pressure. Usage
    /// observed outside ResourceManager (for example allocator-backed LSM
    /// state) must consult this decision at its admission boundary; observing
    /// usage alone intentionally does not reject an allocation after the fact.
    pub fn pressureDecision(self: *ResourceManager, slice: Slice) PressureDecision {
        return self.admissionDecision(slice, 0);
    }

    /// Returns whether the configured policy requires background work to yield
    /// at the slice's current pressure. Rejection is also a deferral signal for
    /// maintenance: foreground admission owns the remaining capacity.
    pub fn shouldDeferBackgroundWork(self: *ResourceManager, slice: Slice) bool {
        const decision = self.pressureDecision(slice);
        if (decision.pressure == .normal) return false;
        return decision.action == .defer_background_work or decision.action == .reject_work;
    }

    /// Evaluates an allocation before it joins an externally accounted slice.
    /// The returned epoch can be used to sleep until some producer releases or
    /// otherwise changes accounted usage.
    pub fn admissionDecision(self: *ResourceManager, slice: Slice, additional_bytes: u64) PressureDecision {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        const state = self.slices[sliceIndex(slice)];
        const projected_bytes = state.used_bytes +| additional_bytes;
        const slice_pressure = pressureFor(state.budget, projected_bytes);
        const projected_memory = self.memory.used_bytes +| additional_bytes;
        const memory_pressure = pressureFor(self.memory.budget, projected_memory);
        const aggregate_dominates = memory_pressure != .normal and
            @backingInt(memory_pressure) >= @backingInt(slice_pressure);
        const pressure = if (aggregate_dominates) memory_pressure else slice_pressure;
        return .{
            .pressure = pressure,
            .action = if (aggregate_dominates and pressure == .hard)
                .reject_work
            else switch (pressure) {
                .normal => .report,
                .soft => state.policy.soft_action,
                .hard => state.policy.hard_action,
            },
            .used_bytes = if (aggregate_dominates) projected_memory else projected_bytes,
            .soft_limit_bytes = if (aggregate_dominates) self.memory.budget.soft_limit_bytes else state.budget.soft_limit_bytes,
            .hard_limit_bytes = if (aggregate_dominates) self.memory.budget.hard_limit_bytes else state.budget.hard_limit_bytes,
            .change_epoch = self.pressure_change.snapshot(),
        };
    }

    pub fn canWaitForPressureChange(_: *const ResourceManager) bool {
        return supports_pressure_wait;
    }

    pub fn waitForPressureChange(self: *ResourceManager, observed_epoch: u64) void {
        self.pressure_change.waitForChange(observed_epoch);
    }

    /// Applies a slice's admission policy at a boundary that is safe to
    /// block. This does not reserve `additional_bytes`; callers must still
    /// re-check or reserve at their mutation/allocation boundary. Its purpose
    /// is to keep pressure waits above higher-level critical sections while a
    /// lower layer retains a non-blocking hard guard.
    pub fn awaitAdmission(self: *ResourceManager, slice: Slice, additional_bytes: u64) !void {
        while (true) {
            const decision = self.admissionDecision(slice, additional_bytes);
            // No amount of waiting can admit a single request whose projected
            // footprint exceeds the entire slice. Avoid an unbounded wait when
            // the configured hard action is write throttling.
            if (decision.hard_limit_bytes > 0 and additional_bytes > decision.hard_limit_bytes) {
                return error.ResourceBudgetExceeded;
            }
            switch (decision.action) {
                .report, .shrink_cache, .defer_background_work => return,
                .reject_work => return error.ResourceBudgetExceeded,
                .throttle_writes => {
                    // Soft pressure is pacing, not a request to hold an HTTP
                    // write until an arbitrarily large compaction publishes.
                    // Apply a small bounded delay, then let the caller reach
                    // its non-blocking projected hard guard. Hard pressure
                    // keeps waiting on an ownership change because admitting
                    // it would only be rejected before WAL append below.
                    if (decision.pressure == .soft) {
                        shared_platform_time.sleepNs(soft_throttle_delay_ns);
                        return;
                    }
                },
            }
            if (!self.canWaitForPressureChange()) {
                if (decision.pressure == .soft) return;
                return error.ResourceBudgetExceeded;
            }
            self.waitForPressureChange(decision.change_epoch);
        }
    }

    /// Retirement and final release can run under backend locks. A separate
    /// disk counter avoids re-entering the manager or invoking reclaimers.
    pub fn chargeRetiredFile(self: *ResourceManager, bytes: u64) void {
        _ = self.statement_retained_file_bytes.fetchAdd(bytes, .release);
    }

    pub fn dischargeRetiredFile(self: *ResourceManager, bytes: u64) void {
        const prior = self.statement_retained_file_bytes.fetchSub(bytes, .release);
        std.debug.assert(prior >= bytes);
    }

    /// Check the aggregate and the resources pinned by a single published
    /// search statement under one observation of the resource ledger.
    pub fn statementRetentionPressureIsHard(self: *ResourceManager) bool {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        if (pressureFor(self.memory.budget, self.memory.used_bytes) == .hard) return true;
        if (self.statement_retained_file_limit_bytes != 0 and
            (self.statement_retained_file_bytes.load(.acquire) +| self.statement_pinned_growth_bytes.load(.acquire)) > self.statement_retained_file_limit_bytes) return true;
        inline for (.{ .full_text_segment_residency, .full_text_statement_visibility, .lite_docstore_snapshot_cache, .lite_native_page_cache, .lsm_wal_retention, .lsm_compaction_work }) |slice| {
            if (self.slicePressureLocked(slice) == .hard) return true;
        }
        return false;
    }

    /// Returns whether replay retention has reached a hard limit while a
    /// repair is pinning the projection cursor. Keeping this policy here
    /// prevents write paths from owning resource thresholds or taking the
    /// manager mutex once per slice.
    pub fn denseRepairReplayPressureIsHard(self: *ResourceManager) bool {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        const wal = self.slices[sliceIndex(.lsm_wal_retention)];
        const backlog = self.slices[sliceIndex(.derived_backlog)];
        return pressureFor(wal.budget, wal.used_bytes) == .hard or
            pressureFor(backlog.budget, backlog.used_bytes) == .hard;
    }

    /// Derive HBC's internal count ceilings from the resource manager's byte
    /// budget. A shared cache owns its own dynamic CLOCK, so local arrays only
    /// need a non-zero gate. Local caches retain bounded arrays while exact
    /// entry bytes are admitted through `hbc_node_metadata_cache`.
    pub fn hbcCacheLimits(self: *ResourceManager, dims: u32, shared_cache: bool) HbcCacheLimits {
        if (shared_cache) {
            return .{
                .max_cached_nodes = 1,
                .max_cached_vectors = 1,
                .max_cached_metadata = 1,
            };
        }

        const stats = self.sliceStats(.hbc_node_metadata_cache);
        const budget_bytes = if (stats.hard_limit_bytes > 0)
            stats.hard_limit_bytes
        else if (stats.soft_limit_bytes > 0)
            stats.soft_limit_bytes
        else
            std.math.maxInt(u64);
        const vector_bytes = @max(
            hbc_estimated_vector_overhead_bytes,
            @as(u64, dims) * @sizeOf(f32) + hbc_estimated_vector_overhead_bytes,
        );
        return .{
            .max_cached_nodes = hbcClockEntries(budget_bytes, hbc_estimated_node_entry_bytes),
            .max_cached_vectors = hbcClockEntries(budget_bytes, vector_bytes),
            .max_cached_metadata = hbcClockEntries(budget_bytes, hbc_estimated_metadata_entry_bytes),
        };
    }

    /// Derive the internal HBC cache-class policy from the process-owned byte
    /// envelope. Routing nodes and quantized routing payloads keep protected
    /// working-set targets; exact vectors consume the elastic remainder and
    /// are the first reclaim source. These targets deliberately sum to less
    /// than the aggregate target so hot classes can borrow unused capacity.
    pub fn hbcCachePolicy(self: *ResourceManager) HbcCachePolicy {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        return self.hbcCachePolicyLocked();
    }

    /// Idle eviction already holds the cache's reader fence. Let it
    /// decline the turn if foreground accounting owns the ledger.
    pub fn tryHbcCachePolicy(self: *ResourceManager) ?HbcCachePolicy {
        if (!self.mutex.tryLock()) return null;
        defer self.mutex.unlock();
        return self.hbcCachePolicyLocked();
    }

    fn hbcCachePolicyLocked(self: *const ResourceManager) HbcCachePolicy {
        const state = self.slices[sliceIndex(.hbc_node_metadata_cache)];
        const target_bytes = if (state.budget.soft_limit_bytes > 0)
            state.budget.soft_limit_bytes
        else
            state.budget.hard_limit_bytes;
        const slice_pressure = pressureFor(state.budget, state.used_bytes);
        const memory_pressure = pressureFor(self.memory.budget, self.memory.used_bytes);
        const pressure = if (slice_pressure == .hard or memory_pressure == .hard)
            Pressure.hard
        else if (slice_pressure == .soft or memory_pressure == .soft)
            Pressure.soft
        else
            Pressure.normal;

        var policy: HbcCachePolicy = .{
            .target_bytes = target_bytes,
            .node_protected_bytes = target_bytes / 8,
            .quantized_protected_bytes = target_bytes / 4,
            .metadata_protected_bytes = target_bytes / 32,
            .concurrent_vector_admission_stride = switch (pressure) {
                // Normal-pressure serial searches should warm decoded
                // residency eagerly. The cache adds an overlap-aware
                // doorkeeper while another decoded fill is active and also
                // samples replacement once the byte target is full.
                .normal => 1,
                .soft => 8,
                .hard => 0,
            },
        };
        var total_score: u64 = 0;
        for (self.hbc_cache_benefit) |benefit| total_score +|= benefit.score;
        if (total_score == 0 or target_bytes == 0) return policy;

        // Adapt only a bounded quarter of the target. The static priority-band
        // minima above remain intact, so noisy feedback cannot starve routing
        // state or make one observation swing the whole cache.
        const adaptive_pool = target_bytes / 4;
        const node_share = mulDivSaturating(adaptive_pool, self.hbc_cache_benefit[@backingInt(HbcCacheClass.node)].score, total_score);
        const quantized_share = mulDivSaturating(adaptive_pool, self.hbc_cache_benefit[@backingInt(HbcCacheClass.quantized)].score, total_score);
        const vector_share = mulDivSaturating(adaptive_pool, self.hbc_cache_benefit[@backingInt(HbcCacheClass.vector)].score, total_score);
        const metadata_share = mulDivSaturating(adaptive_pool, self.hbc_cache_benefit[@backingInt(HbcCacheClass.metadata)].score, total_score);
        policy.node_protected_bytes = @min(target_bytes / 3, policy.node_protected_bytes +| node_share);
        policy.quantized_protected_bytes = @min(target_bytes / 2, policy.quantized_protected_bytes +| quantized_share);
        policy.vector_protected_bytes = @min(target_bytes / 2, vector_share);
        policy.metadata_protected_bytes = @min(target_bytes / 8, policy.metadata_protected_bytes +| metadata_share);
        policy.adaptive = true;
        return policy;
    }

    /// Claim the deliberately sparse cache-feedback sample. Callers use this
    /// before collecting resident-byte snapshots so the 63 unsampled queries
    /// do not pay cache-map locking or aggregation overhead.
    pub fn beginHbcCacheBenefitSample(self: *ResourceManager) bool {
        const ticket = self.hbc_benefit_sample_counter.fetchAdd(1, .monotonic);
        return ticket & 63 == 0;
    }

    pub fn observeHbcCacheBenefitSampled(self: *ResourceManager, samples: [@typeInfo(HbcCacheClass).@"enum".field_names.len]HbcCacheBenefitSample) void {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        for (samples, 0..) |sample, i| {
            const state = &self.hbc_cache_benefit[i];
            if (sample.hits == 0 and sample.misses == 0) continue;
            if (sample.misses > 0 and sample.miss_service_ns > 0) {
                const observed_service = @max(@as(u64, 1), sample.miss_service_ns / sample.misses);
                state.miss_service_ns_per_miss = if (state.miss_service_ns_per_miss == 0)
                    observed_service
                else
                    state.miss_service_ns_per_miss - state.miss_service_ns_per_miss / 8 + observed_service / 8;
            }
            const raw_score = cacheBenefitPerByte(sample, state.miss_service_ns_per_miss);
            state.score = if (state.observations == 0)
                raw_score
            else if (raw_score == 0)
                state.score - state.score / 16
            else
                state.score - state.score / 8 + raw_score / 8;
            state.observations +|= 1;
        }
    }

    /// Convenience entry point for non-hot-path callers and tests.
    pub fn observeHbcCacheBenefit(self: *ResourceManager, samples: [@typeInfo(HbcCacheClass).@"enum".field_names.len]HbcCacheBenefitSample) void {
        if (!self.beginHbcCacheBenefitSample()) return;
        self.observeHbcCacheBenefitSampled(samples);
    }

    pub fn denseReplayWindowBudget(self: *ResourceManager, options: DenseReplayWindowBudgetOptions) u64 {
        return self.denseReplayWindowLimits(options).working_set_bytes;
    }

    /// Adapt in original work units. Scale only the memory estimate, then
    /// cap it against the same live slice headroom under this lock.
    pub fn denseReplayWindowLimits(self: *ResourceManager, options: DenseReplayWindowBudgetOptions) DenseReplayWindowLimits {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        const cap = self.denseReplayWindowHardCapLocked(options);
        var current = self.dense_replay_window_budget_bytes;
        if (current == 0) current = options.default_bytes;
        current = clampU64(current, options.min_bytes, cap);

        const memory_pressure = self.slicePressureLocked(.derived_replay_window) != .normal or
            self.slicePressureLocked(.dense_apply_working_set) != .normal or
            self.slicePressureLocked(.dense_routing_working_set) != .normal;
        const finish_too_slow = self.dense_replay_last_finish_ns > dense_replay_finish_hard_ns;
        const write_pressure_too_high = self.dense_replay_last_write_pressure_compactions > 0 and
            self.dense_replay_last_write_pressure_ns > dense_replay_write_pressure_hard_ns;

        if (memory_pressure or finish_too_slow or write_pressure_too_high) {
            current = current * dense_replay_window_shrink_numerator / dense_replay_window_shrink_denominator;
        } else if (self.dense_replay_last_finish_ns == 0 or self.dense_replay_last_finish_ns < dense_replay_finish_target_ns) {
            current = current * dense_replay_window_growth_numerator / dense_replay_window_growth_denominator;
        }

        current = clampU64(current, options.min_bytes, cap);
        self.dense_replay_window_budget_bytes = current;
        const factor = @max(@as(u64, 1), options.working_set_factor);
        if (factor == 1) return .{ .work_bytes = current, .working_set_bytes = current };
        const memory_cap = self.denseReplayWindowHardCapLocked(.{
            .default_bytes = options.default_bytes *| factor,
            .max_bytes = options.max_bytes *| factor,
            .min_bytes = options.min_bytes,
        });
        return .{ .work_bytes = current, .working_set_bytes = @min(current *| factor, memory_cap) };
    }

    pub fn noteDenseReplayWindowResult(self: *ResourceManager, result: DenseReplayWindowResult) void {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        self.dense_replay_last_finish_ns = result.finish_ns;
        self.dense_replay_last_write_pressure_ns = result.write_pressure_ns;
        self.dense_replay_last_write_pressure_compactions = result.write_pressure_compactions;
    }

    fn denseReplayWindowHardCapLocked(self: *ResourceManager, options: DenseReplayWindowBudgetOptions) u64 {
        var cap = @max(options.min_bytes, options.max_bytes);
        cap = @min(cap, self.sliceWindowCapLocked(.derived_replay_window, 1));
        cap = @min(cap, self.sliceWindowCapLocked(.dense_apply_working_set, 2));
        cap = @min(cap, self.sliceWindowCapLocked(.dense_routing_working_set, 2));
        return @max(options.min_bytes, cap);
    }

    fn sliceWindowCapLocked(self: *ResourceManager, slice: Slice, reserve_divisor: u64) u64 {
        const state = self.slices[sliceIndex(slice)];
        if (state.budget.hard_limit_bytes == 0) return std.math.maxInt(u64);
        const available = state.budget.hard_limit_bytes -| state.used_bytes;
        const reserved = if (reserve_divisor == 0) available else available / reserve_divisor;
        return @max(@as(u64, 1), reserved);
    }

    fn slicePressureLocked(self: *ResourceManager, slice: Slice) Pressure {
        const state = self.slices[sliceIndex(slice)];
        return pressureFor(state.budget, state.used_bytes);
    }
};

pub const CapacityReservation = struct {
    manager: *ResourceManager,
    domain_id: CapacityDomainId,
    bytes: u64,
    released: bool = false,

    pub fn grow(self: *CapacityReservation, additional_bytes: u64, observation: CapacityObservation, now_ns: u64) !void {
        if (self.released) return error.CapacityReservationReleased;
        try self.manager.growCapacityReservation(self.domain_id, additional_bytes, observation, now_ns);
        self.bytes = std.math.add(u64, self.bytes, additional_bytes) catch unreachable;
    }

    /// Reconcile a future-growth claim as planned bytes materialize on disk.
    /// Shrinking is admission-free because the filesystem observation already
    /// reflects materialized bytes; growing revalidates current capacity.
    pub fn resize(self: *CapacityReservation, target_bytes: u64, observation: CapacityObservation, now_ns: u64) !void {
        if (self.released) return error.CapacityReservationReleased;
        if (target_bytes == self.bytes) return;
        if (target_bytes > self.bytes) {
            return try self.grow(target_bytes - self.bytes, observation, now_ns);
        }
        self.manager.releaseCapacity(self.domain_id, self.bytes - target_bytes);
        self.bytes = target_bytes;
    }

    pub fn revalidate(self: *CapacityReservation, observation: CapacityObservation, now_ns: u64) !void {
        if (self.released) return error.CapacityReservationReleased;
        try self.manager.revalidateCapacityReservation(self.domain_id, observation, now_ns);
    }

    /// Checks whether the aggregate claim fits without recording a denial.
    /// Repair admission uses this before exact materialized-byte reconciliation;
    /// only the final post-reconciliation decision contributes denial metrics.
    pub fn fits(self: *CapacityReservation, observation: CapacityObservation, now_ns: u64) !bool {
        if (self.released) return error.CapacityReservationReleased;
        return try self.manager.capacityReservationFits(self.domain_id, observation, now_ns);
    }

    pub fn release(self: *CapacityReservation) void {
        if (self.released) return;
        self.manager.releaseCapacity(self.domain_id, self.bytes);
        self.released = true;
    }
};

fn hbcClockEntries(budget_bytes: u64, estimated_entry_bytes: u64) usize {
    const entries = @min(hbc_max_clock_entries, @max(@as(u64, 1), budget_bytes / estimated_entry_bytes));
    return @intCast(entries);
}

pub const Reservation = struct {
    manager: *ResourceManager,
    identity: u64,
    slice: Slice,
    bytes: u64,
    /// Admission against a slice may refer to residency already charged by another owner.
    host_charge: bool = true,
    released: bool = false,

    pub fn reservedBytes(self: *const Reservation) u64 {
        return self.bytes;
    }

    pub fn release(self: *Reservation) void {
        if (self.released) return;
        _ = self.manager.releaseReservation(self);
        self.released = true;
    }

    pub fn growBoundedOversized(
        self: *Reservation,
        additional_bytes: u64,
        max_hard_limit_multiple: u64,
    ) !void {
        if (self.released) return error.ReservationReleased;
        try self.manager.growReservationBoundedOversized(
            self,
            additional_bytes,
            max_hard_limit_multiple,
        );
    }

    /// Grow an optional cache charge in place. A declined fill keeps
    /// the original allocation and never queues for the accounting lock.
    pub fn tryGrowOptional(self: *Reservation, additional_bytes: u64) bool {
        if (self.released or !self.host_charge) return false;
        if (additional_bytes == 0) return true;
        const manager = self.manager;
        if (!manager.mutex.tryLock()) return false;
        defer manager.mutex.unlock();
        if (!manager.optionalFitsLocked(self.slice, additional_bytes)) return false;
        manager.growReservationLocked(self, additional_bytes, 1) catch return false;
        return true;
    }

    pub fn shrink(self: *Reservation, bytes: u64) void {
        if (self.released or bytes == 0) return;
        _ = self.manager.shrinkReservation(self, bytes);
    }

    pub fn reclassify(self: *Reservation, destination: Slice) !void {
        if (self.released) return error.ReservationReleased;
        if (self.bytes == 0 and self.identity == 0) {
            self.slice = destination;
            return;
        }
        try self.manager.reclassifyReservation(self, destination);
    }

    pub fn transferCreditTo(self: *Reservation, destination: *Reservation, bytes: u64) !void {
        if (self.released or destination.released) return error.ReservationReleased;
        try self.manager.transferReservationCredit(self, destination, bytes);
    }
};

/// One ResourceManager reservation split into independently enforced owner
/// credits. The manager accounts the sum; callers cap the native and allocator
/// owners at `primary_bytes` and `secondary_bytes` respectively.
pub const OwnedSplitReservation = struct {
    reservation: Reservation,
    primary_bytes: u64,
    secondary_bytes: u64,

    pub fn release(self: *OwnedSplitReservation) void {
        self.reservation.release();
    }

    /// Hand secondary credit to an allocator using its normal idle-credit
    /// reclamation policy. The ResourceManager total is unchanged; only
    /// reservation ownership moves.
    pub fn transferSecondaryTo(self: *OwnedSplitReservation, destination: *BudgetedAllocator) !void {
        if (self.secondary_bytes == 0) return;
        try destination.adoptReservationCredit(&self.reservation, self.secondary_bytes);
        self.secondary_bytes = 0;
    }

    /// Transfer a credit that must remain available across several bounded
    /// allocation windows. The destination releases it only at deinit.
    pub fn transferSecondaryToPinned(self: *OwnedSplitReservation, destination: *BudgetedAllocator) !void {
        if (self.secondary_bytes == 0) return;
        try destination.adoptPinnedReservationCredit(&self.reservation, self.secondary_bytes);
        self.secondary_bytes = 0;
    }
};

/// Accounts allocator-backed working sets before each allocation reaches the
/// backing allocator. One operation may make bounded progress above the normal
/// hard limit only while it is the slice's sole user.
pub const BudgetedAllocator = struct {
    pub const AllocationFailure = struct {
        cause: enum { admission, backing },
        requested_bytes: usize,
        live_bytes: u64,
        slice_used_bytes: u64,
        slice_limit_bytes: u64,
        aggregate_used_bytes: u64,
        aggregate_limit_bytes: u64,
        return_address: usize,
    };

    residency: allocator_residency.Registry = .{},
    allocator_mutex: std.atomic.Mutex = .unlocked,
    backing: std.mem.Allocator,
    reservation: Reservation,
    max_hard_limit_multiple: u64,
    live_bytes: u64 = 0,
    borrowed_bytes: u64 = 0,
    pinned_bytes: u64 = 0,
    credit_quantum: u64,
    budget_denied: bool = false,
    denial_generation: u64 = 0,
    reclaim_on_denial: bool = false,
    local_reclaimer: ?struct { context: *anyopaque, reclaim: ReclaimerFn } = null,
    reclaim_deficit: u64 = 0,
    last_allocation_failure: ?AllocationFailure = null,
    reservation_floor: u64 = 0,

    /// Independent admission for borrowed working storage. Unlike nested
    /// scratch floors, these leases may be released in any order.
    pub const BorrowedScratch = struct {
        owner: *BudgetedAllocator,
        bytes: usize = 0,
        reservation: Reservation,

        pub fn growTo(self: *BorrowedScratch, bytes: usize) !void {
            if (self.reservation.released) return error.ReservationReleased;
            if (bytes <= self.bytes) return;
            const growth = bytes - self.bytes;
            while (true) {
                const failure: anyerror = attempt: {
                    lockAtomic(&self.owner.allocator_mutex);
                    defer self.owner.allocator_mutex.unlock();
                    const other_borrowed = std.math.sub(u64, self.owner.borrowed_bytes, self.bytes) catch return error.ResourceAccountingMismatch;
                    const other = std.math.add(u64, self.owner.reservation.bytes, other_borrowed) catch return error.ResourceBudgetExceeded;
                    _ = self.reservation.manager.growReservationAmortized(&self.reservation, growth, growth, self.owner.max_hard_limit_multiple, other) catch |err| break :attempt err;
                    self.owner.borrowed_bytes += growth;
                    self.owner.noteDemand(true, growth);
                    self.owner.live_bytes += growth;
                    self.bytes = bytes;
                    return;
                };
                // Borrowed buffers need independent credit: allocator spare
                // cannot satisfy their admission until returned to the manager.
                // Retry actual admission after each release, outside owner locks.
                if (failure == error.ResourceBudgetExceeded and allocator_residency.Guard.allowed()) {
                    if (self.owner.releaseUnusedCreditThreadSafe() != 0) continue;
                    if (self.owner.residency.active() and self.owner.residency.reclaimOne()) continue;
                }
                lockAtomic(&self.owner.allocator_mutex);
                defer self.owner.allocator_mutex.unlock();
                self.owner.recordDenial();
                self.owner.recordAllocationFailure(.admission, growth, @returnAddress());
                return failure;
            }
        }

        pub fn shrinkTo(self: *BorrowedScratch, bytes: usize) void {
            std.debug.assert(bytes <= self.bytes);
            lockAtomic(&self.owner.allocator_mutex);
            defer self.owner.allocator_mutex.unlock();
            const released = self.bytes - bytes;
            if (!self.reservation.manager.shrinkReservation(&self.reservation, released)) return;
            self.owner.borrowed_bytes -= released;
            self.owner.noteDemand(false, released);
            self.owner.live_bytes -= released;
            self.bytes = bytes;
            self.owner.releaseBytes(0);
        }

        pub fn release(self: *BorrowedScratch) void {
            if (self.reservation.released) return;
            self.shrinkTo(0);
            self.reservation.release();
        }
    };

    pub fn borrowScratch(self: *BudgetedAllocator, bytes: usize) !BorrowedScratch {
        return self.borrowResidentScratch(bytes, null);
    }

    /// Enforce query admission without charging already accounted residency twice.
    pub fn borrowResidentScratch(self: *BudgetedAllocator, bytes: usize, resident_manager: ?*ResourceManager) !BorrowedScratch {
        var receipt = BorrowedScratch{ .owner = self, .reservation = .{
            .manager = self.reservation.manager,
            .identity = 0,
            .slice = self.reservation.slice,
            .bytes = 0,
            .host_charge = resident_manager != self.reservation.manager,
        } };
        errdefer receipt.reservation.release();
        try receipt.growTo(bytes);
        return receipt;
    }

    pub const ScratchReservation = struct {
        owner: *BudgetedAllocator,
        previous_floor: u64,

        pub fn release(self: ScratchReservation) void {
            lockAtomic(&self.owner.allocator_mutex);
            defer self.owner.allocator_mutex.unlock();
            self.owner.reservation_floor = self.previous_floor;
            self.owner.releaseBytes(0);
        }
    };

    /// Admit an operation's temporary working set before durable mutation.
    /// Allocations consume these same credits instead of being charged twice.
    /// Scopes nest and release in reverse order under owner serialization.
    pub fn reserveScratch(self: *BudgetedAllocator, bytes: usize) !ScratchReservation {
        for (0..2) |attempt| {
            lockAtomic(&self.allocator_mutex);
            const previous_floor = self.reservation_floor;
            if (self.reserveGrowth(bytes, false)) {
                self.reservation_floor = @max(previous_floor, self.live_bytes - self.borrowed_bytes);
                self.noteDemand(false, bytes);
                self.live_bytes -= bytes;
                self.allocator_mutex.unlock();
                return .{ .owner = self, .previous_floor = previous_floor };
            }
            self.recordAllocationFailure(.admission, bytes, @returnAddress());
            const deficit = self.reclaim_deficit;
            self.allocator_mutex.unlock();
            if (attempt == 1 or !self.reclaim_on_denial or deficit == 0 or !self.reclaimAllocation(deficit))
                return error.ResourceBudgetExceeded;
        }
        unreachable;
    }

    pub fn allocationFailureThreadSafe(self: *BudgetedAllocator) ?AllocationFailure {
        lockAtomic(&self.allocator_mutex);
        defer self.allocator_mutex.unlock();
        return self.last_allocation_failure;
    }

    fn recordAllocationFailure(self: *BudgetedAllocator, cause: @FieldType(AllocationFailure, "cause"), bytes: usize, ret_addr: usize) void {
        const snapshot = self.reservation.manager.snapshot();
        const slice = snapshot.slices[@backingInt(self.reservation.slice)];
        self.last_allocation_failure = .{
            .cause = cause,
            .requested_bytes = bytes,
            .live_bytes = self.live_bytes,
            .slice_used_bytes = slice.used_bytes,
            .slice_limit_bytes = slice.hard_limit_bytes,
            .aggregate_used_bytes = snapshot.memory.used_bytes,
            .aggregate_limit_bytes = snapshot.memory.hard_limit_bytes,
            .return_address = ret_addr,
        };
        // Opt-in stack diagnostics allocate through the debug runtime, never
        // this allocator. Normal admission records only a bounded receipt.
        if (@import("builtin").link_libc) {
            const general = if (std.c.getenv("ANTFLY_RESOURCE_ALLOCATION_DIAGNOSTICS")) |raw| std.mem.eql(u8, std.mem.span(raw), "1") else false;
            const source = self.reservation.slice == .dense_source_payload_state and if (std.c.getenv("ANTFLY_SOURCE_VECTOR_ALLOCATION_DIAGNOSTICS")) |raw| std.mem.eql(u8, std.mem.span(raw), "1") else false;
            if (general or source) {
                std.log.warn("allocation denied slice={s} cause={s} requested={d} live={d} slice_used={d} slice_limit={d} aggregate_used={d} aggregate_limit={d} caller=0x{x}", .{ @tagName(self.reservation.slice), @tagName(cause), bytes, self.live_bytes, slice.used_bytes, slice.hard_limit_bytes, snapshot.memory.used_bytes, snapshot.memory.hard_limit_bytes, ret_addr });
                std.debug.dumpCurrentStackTrace(.{});
            }
        }
    }

    pub fn init(
        manager: *ResourceManager,
        slice: Slice,
        backing: std.mem.Allocator,
        max_hard_limit_multiple: u64,
    ) BudgetedAllocator {
        const stats = manager.sliceStats(slice);
        const credit_quantum = if (stats.hard_limit_bytes == 0)
            1024 * 1024
        else
            @max(@as(u64, 1), @min(@as(u64, 1024 * 1024), stats.hard_limit_bytes / 64));
        return .{
            .backing = backing,
            .reservation = .{
                .manager = manager,
                .identity = 0,
                .slice = slice,
                .bytes = 0,
            },
            .max_hard_limit_multiple = max_hard_limit_multiple,
            .credit_quantum = credit_quantum,
        };
    }

    /// Opt in only at allocation sites whose lock order permits invoking cache
    /// owners. Ordinary init remains callback-free for storage transactions and
    /// cache-internal allocators. Admission retries once, without raising limits.
    pub fn initReclaiming(
        manager: *ResourceManager,
        slice: Slice,
        backing: std.mem.Allocator,
        max_hard_limit_multiple: u64,
    ) BudgetedAllocator {
        var self = init(manager, slice, backing, max_hard_limit_multiple);
        self.reclaim_on_denial = true;
        return self;
    }

    /// Limit retries to an owner-local, storage-independent cache. The
    /// callback may run under the caller's storage snapshot.
    pub fn withLocalReclaimer(self: BudgetedAllocator, context: *anyopaque, reclaim: ReclaimerFn) BudgetedAllocator {
        var result = self;
        std.debug.assert(result.reservation.identity == 0);
        result.reclaim_on_denial = true;
        result.local_reclaimer = .{ .context = context, .reclaim = reclaim };
        return result;
    }

    fn reclaimAllocation(self: *BudgetedAllocator, deficit: u64) bool {
        return if (self.local_reclaimer) |local|
            local.reclaim(local.context, deficit) != 0
        else
            self.reservation.manager.reclaimForAllocation(self.reservation.slice, deficit) != 0;
    }

    pub fn deinit(self: *BudgetedAllocator) void {
        std.debug.assert(!self.residency.active());
        std.debug.assert(self.borrowed_bytes == 0);
        self.noteDemand(false, self.live_bytes);
        self.reservation.release();
        self.* = undefined;
    }

    /// Recognize our allocator through standard arenas and transparent
    /// pressure layers. Unknown quota/failure wrappers remain boundaries.
    pub fn fromAllocator(candidate: std.mem.Allocator) ?*BudgetedAllocator {
        var current = candidate;
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        const arena_vtable = arena.allocator().vtable;
        for (0..8) |_| {
            if (current.vtable.alloc == alloc or current.vtable.alloc == lockedAlloc)
                return @ptrCast(@alignCast(current.ptr));
            if (@import("antfly_platform").allocator.PressureAllocator.parentAllocator(current)) |parent| {
                current = parent;
                continue;
            }
            if (current.vtable != arena_vtable) return null;
            const wrapped: *std.heap.ArenaAllocator = @ptrCast(@alignCast(current.ptr));
            current = wrapped.child_allocator;
        }
        return null;
    }

    /// Direct refundable host layer, without unwrapping arenas or quotas.
    /// Callers retain this allocator for all storage and pre-acquire its lock
    /// nonblockingly before reclaiming optional buffers from another owner.
    pub fn reclamationLayer(candidate: std.mem.Allocator) ?struct { owner: *BudgetedAllocator, backing: std.mem.Allocator, mutex: *std.atomic.Mutex } {
        if (candidate.vtable.alloc != lockedAlloc) return null;
        const self: *BudgetedAllocator = @ptrCast(@alignCast(candidate.ptr));
        if (!self.reclaim_on_denial) return null;
        return .{ .owner = self, .backing = self.backing, .mutex = &self.allocator_mutex };
    }
    pub fn availableAllocationBytesThreadSafe(self: *BudgetedAllocator) usize {
        const held = allocator_residency.Guard.held(&self.allocator_mutex);
        if (!held) lockAtomic(&self.allocator_mutex);
        defer if (!held) self.allocator_mutex.unlock();
        const spare = self.reservation.bytes -| (self.live_bytes - self.borrowed_bytes);
        return std.math.cast(usize, spare +| self.reservation.manager.availableAdmissionBytes(self.reservation.slice)) orelse std.math.maxInt(usize);
    }
    pub fn prepareAllocation(self: *BudgetedAllocator, growth: usize) void {
        if (growth == 0 or !allocator_residency.Guard.allowed() or !self.residency.active()) return;
        while (growth > self.availableAllocationBytesThreadSafe()) {
            if (!self.residency.reclaimOne()) return;
        }
    }
    pub fn allocator(self: *BudgetedAllocator) std.mem.Allocator {
        return .{
            .ptr = self,
            .vtable = &.{
                .alloc = alloc,
                .resize = resize,
                .remap = remap,
                .free = free,
            },
        };
    }

    /// Shared immutable generations may release their final allocation on a
    /// query thread while the source writer allocates a successor. Owners that
    /// publish such leases must use this interface for every allocation.
    /// Reclamation runs outside the owner lock; admission is revalidated on retry.
    pub fn threadSafeAllocator(self: *BudgetedAllocator) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = lockedAlloc, .resize = lockedResize, .remap = lockedRemap, .free = lockedFree } };
    }

    pub fn liveBytesThreadSafe(self: *BudgetedAllocator) u64 {
        lockAtomic(&self.allocator_mutex);
        defer self.allocator_mutex.unlock();
        return self.live_bytes;
    }

    const LockedAllocationResult = struct { ptr: ?[*]u8, cause: ?@FieldType(AllocationFailure, "cause") };
    fn lockedAlloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
        return lockedAllocOutcome(ctx, len, alignment, ret_addr).ptr;
    }
    fn lockedAllocOutcome(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) LockedAllocationResult {
        const self: *BudgetedAllocator = @ptrCast(@alignCast(ctx));
        self.prepareAllocation(len);
        const attempt = block: {
            allocator_residency.Guard.enter(&self.allocator_mutex);
            defer allocator_residency.Guard.leave();
            lockAtomic(&self.allocator_mutex);
            defer self.allocator_mutex.unlock();
            const generation = self.denial_generation;
            const ptr = allocImpl(ctx, len, alignment, ret_addr, false);
            const result = LockedAllocationResult{ .ptr = ptr, .cause = if (ptr == null) self.last_allocation_failure.?.cause else null };
            const reclaim = ptr == null and self.reclaim_on_denial and self.denial_generation != generation;
            break :block .{ .result = result, .deficit = if (reclaim) self.reclaim_deficit else 0 };
        };
        if (attempt.deficit == 0 or !self.reclaimAllocation(attempt.deficit)) return attempt.result;
        allocator_residency.Guard.enter(&self.allocator_mutex);
        defer allocator_residency.Guard.leave();
        lockAtomic(&self.allocator_mutex);
        defer self.allocator_mutex.unlock();
        const retried = allocImpl(ctx, len, alignment, ret_addr, false);
        return .{ .ptr = retried, .cause = if (retried == null) self.last_allocation_failure.?.cause else null };
    }
    fn lockedResize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) bool {
        const self: *BudgetedAllocator = @ptrCast(@alignCast(ctx));
        self.prepareAllocation(new_len -| memory.len);
        const attempt = block: {
            allocator_residency.Guard.enter(&self.allocator_mutex);
            defer allocator_residency.Guard.leave();
            lockAtomic(&self.allocator_mutex);
            defer self.allocator_mutex.unlock();
            const generation = self.denial_generation;
            const result = resizeImpl(ctx, memory, alignment, new_len, ret_addr, false);
            const reclaim = !result and self.reclaim_on_denial and self.denial_generation != generation;
            break :block .{ .result = result, .deficit = if (reclaim) self.reclaim_deficit else 0 };
        };
        if (attempt.deficit == 0 or !self.reclaimAllocation(attempt.deficit)) return attempt.result;
        allocator_residency.Guard.enter(&self.allocator_mutex);
        defer allocator_residency.Guard.leave();
        lockAtomic(&self.allocator_mutex);
        defer self.allocator_mutex.unlock();
        return resizeImpl(ctx, memory, alignment, new_len, ret_addr, false);
    }
    fn lockedRemap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) ?[*]u8 {
        const self: *BudgetedAllocator = @ptrCast(@alignCast(ctx));
        self.prepareAllocation(new_len -| memory.len);
        const attempt = block: {
            allocator_residency.Guard.enter(&self.allocator_mutex);
            defer allocator_residency.Guard.leave();
            lockAtomic(&self.allocator_mutex);
            defer self.allocator_mutex.unlock();
            const generation = self.denial_generation;
            const result = remapImpl(ctx, memory, alignment, new_len, ret_addr, false);
            const reclaim = result == null and self.reclaim_on_denial and self.denial_generation != generation;
            break :block .{ .result = result, .deficit = if (reclaim) self.reclaim_deficit else 0 };
        };
        if (attempt.deficit == 0 or !self.reclaimAllocation(attempt.deficit)) return attempt.result;
        allocator_residency.Guard.enter(&self.allocator_mutex);
        defer allocator_residency.Guard.leave();
        lockAtomic(&self.allocator_mutex);
        defer self.allocator_mutex.unlock();
        return remapImpl(ctx, memory, alignment, new_len, ret_addr, false);
    }
    fn lockedFree(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
        const self: *BudgetedAllocator = @ptrCast(@alignCast(ctx));
        const reuse = allocator_residency.Guard.reuse(&self.allocator_mutex);
        allocator_residency.Guard.enter(&self.allocator_mutex);
        defer allocator_residency.Guard.leave();
        if (!reuse) lockAtomic(&self.allocator_mutex);
        defer if (!reuse) self.allocator_mutex.unlock();
        free(ctx, memory, alignment, ret_addr);
    }

    /// Operation-local raw allocation failure receipt, captured under the allocator lock.
    /// Resize/remap refusals are advisory; a failed fallback alloc records its cause.
    /// Shared owners' failures cannot misclassify this operation's backing OOM
    /// as admission pressure. Storage remains owned by the original allocator.
    pub const FailureTrackingAllocator = struct {
        owner: *BudgetedAllocator,
        last_failure: ?@FieldType(AllocationFailure, "cause") = null,

        pub fn allocator(self: *@This()) std.mem.Allocator {
            return .{ .ptr = self, .vtable = &.{ .alloc = trackedAlloc, .resize = trackedResize, .remap = trackedRemap, .free = trackedFree } };
        }

        fn trackedAlloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            const result = lockedAllocOutcome(self.owner, len, alignment, ra);
            self.last_failure = result.cause;
            return result.ptr;
        }
        fn trackedResize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) bool {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            return lockedResize(self.owner, memory, alignment, new_len, ra);
        }
        fn trackedRemap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            return lockedRemap(self.owner, memory, alignment, new_len, ra);
        }
        fn trackedFree(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            lockedFree(self.owner, memory, alignment, ra);
        }
    };

    pub fn denied(self: *const BudgetedAllocator) bool {
        return self.budget_denied;
    }

    /// True when the latest denial would also happen with this allocator as
    /// the slice's sole owner: its own live bytes plus the failed request
    /// exceed what a sole owner may reserve. False means other owners' usage
    /// filled the slice, which is transient contention rather than evidence
    /// that the operation itself is oversized.
    pub fn deniedByOwnDemand(self: *const BudgetedAllocator) bool {
        std.debug.assert(self.budget_denied);
        const failure = self.last_allocation_failure orelse return true;
        if (failure.cause != .admission) return true;
        const requested = std.math.cast(u64, failure.requested_bytes) orelse return true;
        const own_need = std.math.add(u64, failure.live_bytes, requested) catch return true;
        // A sole owner may exceed the slice limit by the allocator's multiple,
        // but never the node-wide memory limit.
        if (failure.aggregate_limit_bytes > 0 and own_need > failure.aggregate_limit_bytes) return true;
        const limit = failure.slice_limit_bytes;
        if (limit == 0) return failure.aggregate_limit_bytes == 0;
        const sole_owner_limit = if (self.max_hard_limit_multiple <= 1)
            limit
        else
            std.math.mul(u64, limit, self.max_hard_limit_multiple) catch std.math.maxInt(u64);
        return own_need > sole_owner_limit;
    }

    /// Distinguish a new admission failure from backing-allocator resize or
    /// remap refusal without clearing the operation's sticky denied flag.
    pub fn denialGeneration(self: *const BudgetedAllocator) u64 {
        return self.denial_generation;
    }

    fn unusedCredit(self: *const BudgetedAllocator) u64 {
        return self.reservation.bytes -| @max(self.live_bytes - self.borrowed_bytes, @max(self.pinned_bytes, self.reservation_floor));
    }

    /// Pressure reclamation must return amortized spare credit as well as
    /// freed buffers, without disturbing live bytes or an invocation's pin.
    pub fn releaseUnusedCredit(self: *BudgetedAllocator) u64 {
        const bytes = self.unusedCredit();
        self.reservation.shrink(bytes);
        return bytes;
    }

    pub fn releaseUnusedCreditThreadSafe(self: *BudgetedAllocator) u64 {
        lockAtomic(&self.allocator_mutex);
        defer self.allocator_mutex.unlock();
        return self.releaseUnusedCredit();
    }

    fn recordDenial(self: *BudgetedAllocator) void {
        self.budget_denied = true;
        self.denial_generation +%= 1;
    }

    pub fn adoptReservationCredit(self: *BudgetedAllocator, source: *Reservation, bytes: u64) !void {
        try source.transferCreditTo(&self.reservation, bytes);
    }

    /// Adopt operation-lifetime credit. Ordinary frees may return any growth
    /// above this floor, but cannot discard the next window's admission.
    pub fn adoptPinnedReservationCredit(self: *BudgetedAllocator, source: *Reservation, bytes: u64) !void {
        const pinned = std.math.add(u64, self.pinned_bytes, bytes) catch
            return error.ResourceBudgetExceeded;
        try source.transferCreditTo(&self.reservation, bytes);
        self.pinned_bytes = pinned;
    }

    fn reserveGrowth(self: *BudgetedAllocator, bytes: usize, allow_reclaim: bool) bool {
        self.reclaim_deficit = 0;
        const amount = std.math.cast(u64, bytes) orelse {
            self.recordDenial();
            return false;
        };
        const next_live = std.math.add(u64, self.live_bytes, amount) catch {
            self.recordDenial();
            return false;
        };
        const physical_live = next_live - self.borrowed_bytes;
        if (physical_live > self.reservation.bytes) {
            const minimum = physical_live - self.reservation.bytes;
            self.reclaim_deficit = minimum;
            _ = self.reservation.manager.growReservationAmortized(
                &self.reservation,
                minimum,
                @max(minimum, self.credit_quantum),
                self.max_hard_limit_multiple,
                self.borrowed_bytes,
            ) catch |err| {
                // growReservationAmortized has released the accounting lock.
                // Ask only for the actual deficit, not amortized spare credit.
                if (!allow_reclaim or !self.reclaim_on_denial or err != error.ResourceBudgetExceeded or
                    !self.reclaimAllocation(minimum))
                {
                    self.recordDenial();
                    return false;
                }
                return self.reserveGrowth(bytes, false);
            };
        }
        self.noteDemand(true, next_live - self.live_bytes);
        self.live_bytes = next_live;
        return true;
    }

    // Observe live demand separately from amortized reservation credit.
    // This is a subset of resource-managed bytes and can also overlap
    // allocations made through an instrumented upstream owner.
    fn noteDemand(self: *BudgetedAllocator, add: bool, amount: u64) void {
        const m = self.reservation.manager;
        if (!m.trace_budgeted or amount == 0) return;
        const counter = &m.requested[sliceIndex(self.reservation.slice)];
        if (add) {
            _ = counter.fetchAdd(amount, .monotonic);
        } else {
            const prior = counter.fetchSub(amount, .monotonic);
            std.debug.assert(prior >= amount);
        }
    }

    fn releaseBytes(self: *BudgetedAllocator, bytes: usize) void {
        const amount = std.math.cast(u64, bytes) orelse std.math.maxInt(u64);
        self.noteDemand(false, @min(self.live_bytes, amount));
        self.live_bytes -|= amount;
        const physical_live = self.live_bytes - self.borrowed_bytes;
        if (physical_live == 0) {
            self.reservation.shrink(self.reservation.bytes -| @max(self.pinned_bytes, self.reservation_floor));
            return;
        }
        const spare = self.reservation.bytes -| physical_live;
        if (spare < self.credit_quantum *| 2) return;
        const retained_spare = @min(self.credit_quantum, self.reservation.bytes);
        const target = @max(@max(self.pinned_bytes, self.reservation_floor), physical_live +| retained_spare);
        if (self.reservation.bytes > target)
            self.reservation.shrink(self.reservation.bytes - target);
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
        return allocImpl(ctx, len, alignment, ret_addr, true);
    }

    fn allocImpl(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize, allow_reclaim: bool) ?[*]u8 {
        const self: *BudgetedAllocator = @ptrCast(@alignCast(ctx));
        if (!self.reserveGrowth(len, allow_reclaim)) {
            self.recordAllocationFailure(.admission, len, ret_addr);
            return null;
        }
        return self.backing.rawAlloc(len, alignment, ret_addr) orelse {
            self.releaseBytes(len);
            self.recordAllocationFailure(.backing, len, ret_addr);
            return null;
        };
    }

    fn resize(
        ctx: *anyopaque,
        memory: []u8,
        alignment: std.mem.Alignment,
        new_len: usize,
        ret_addr: usize,
    ) bool {
        return resizeImpl(ctx, memory, alignment, new_len, ret_addr, true);
    }

    fn resizeImpl(
        ctx: *anyopaque,
        memory: []u8,
        alignment: std.mem.Alignment,
        new_len: usize,
        ret_addr: usize,
        allow_reclaim: bool,
    ) bool {
        const self: *BudgetedAllocator = @ptrCast(@alignCast(ctx));
        const growth = new_len -| memory.len;
        if (growth > 0 and !self.reserveGrowth(growth, allow_reclaim)) {
            self.recordAllocationFailure(.admission, growth, ret_addr);
            return false;
        }
        if (!self.backing.rawResize(memory, alignment, new_len, ret_addr)) {
            if (growth > 0) self.releaseBytes(growth);
            return false;
        }
        if (new_len < memory.len) self.releaseBytes(memory.len - new_len);
        return true;
    }

    fn remap(
        ctx: *anyopaque,
        memory: []u8,
        alignment: std.mem.Alignment,
        new_len: usize,
        ret_addr: usize,
    ) ?[*]u8 {
        return remapImpl(ctx, memory, alignment, new_len, ret_addr, true);
    }

    fn remapImpl(
        ctx: *anyopaque,
        memory: []u8,
        alignment: std.mem.Alignment,
        new_len: usize,
        ret_addr: usize,
        allow_reclaim: bool,
    ) ?[*]u8 {
        const self: *BudgetedAllocator = @ptrCast(@alignCast(ctx));
        const growth = new_len -| memory.len;
        if (growth > 0 and !self.reserveGrowth(growth, allow_reclaim)) {
            self.recordAllocationFailure(.admission, growth, ret_addr);
            return null;
        }
        const ptr = self.backing.rawRemap(memory, alignment, new_len, ret_addr) orelse {
            if (growth > 0) self.releaseBytes(growth);
            return null;
        };
        if (new_len < memory.len) self.releaseBytes(memory.len - new_len);
        return ptr;
    }

    fn free(
        ctx: *anyopaque,
        memory: []u8,
        alignment: std.mem.Alignment,
        ret_addr: usize,
    ) void {
        const self: *BudgetedAllocator = @ptrCast(@alignCast(ctx));
        self.backing.rawFree(memory, alignment, ret_addr);
        self.releaseBytes(memory.len);
    }
};

test "durable admission capacity honors both node and slice limits" {
    for ([_][3]u64{ .{ 0, 0, 0 }, .{ 1024, 0, 1024 }, .{ 0, 2048, 2048 }, .{ 1024, 2048, 1024 }, .{ 4096, 2048, 2048 } }) |limits| {
        var options = Options{ .identity_allocator = std.testing.allocator, .memory_budget = .{ .hard_limit_bytes = limits[0] } };
        options.budgets[sliceIndex(.relational_preparation_working_set)] = .{ .hard_limit_bytes = limits[1] };
        var manager = ResourceManager.init(options);
        defer manager.deinit(std.testing.allocator);
        try std.testing.expectEqual(limits[2], manager.memoryHardLimitForSlice(.relational_preparation_working_set));
    }
}

test "source vector payloads scratch admission accounts credits and records denial cause" {
    const alloc = std.testing.allocator;
    var budgets = Options.defaultBudgets();
    budgets[@backingInt(Slice.dense_source_payload_state)] = .{ .hard_limit_bytes = 4096 };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(alloc);
    var budget = BudgetedAllocator.init(&manager, .dense_source_payload_state, alloc, 1);
    defer budget.deinit();
    {
        const scratch = try budget.reserveScratch(1024);
        defer scratch.release();
        const buffer = try budget.threadSafeAllocator().alloc(u8, 512);
        budget.threadSafeAllocator().free(buffer);
        try std.testing.expect(budget.reservation.bytes >= 1024);
        try std.testing.expectError(error.ResourceBudgetExceeded, budget.reserveScratch(4097));
        try std.testing.expectEqual(@as(usize, 4097), budget.allocationFailureThreadSafe().?.requested_bytes);
        try std.testing.expect(budget.allocationFailureThreadSafe().?.cause == .admission);
    }
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.dense_source_payload_state).used_bytes);
    var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
    var denied_backing = BudgetedAllocator.init(&manager, .dense_source_payload_state, failing.allocator(), 1);
    defer denied_backing.deinit();
    try std.testing.expectError(error.OutOfMemory, denied_backing.threadSafeAllocator().alloc(u8, 1));
    try std.testing.expect(denied_backing.allocationFailureThreadSafe().?.cause == .backing);
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.dense_source_payload_state).used_bytes);
}

test "budgeted allocator denial separates slice contention from own oversize demand" {
    const alloc = std.testing.allocator;
    var budgets = Options.defaultBudgets();
    budgets[@backingInt(Slice.document_extraction_working_set)] = .{ .hard_limit_bytes = 4096 };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(alloc);

    var other = try manager.reserve(.document_extraction_working_set, 3900);
    var contended = BudgetedAllocator.init(&manager, .document_extraction_working_set, alloc, 1);
    defer contended.deinit();
    try std.testing.expectError(error.OutOfMemory, contended.threadSafeAllocator().alloc(u8, 512));
    try std.testing.expect(contended.denied());
    try std.testing.expect(!contended.deniedByOwnDemand());
    other.release();

    var oversized = BudgetedAllocator.init(&manager, .document_extraction_working_set, alloc, 1);
    defer oversized.deinit();
    try std.testing.expectError(error.OutOfMemory, oversized.threadSafeAllocator().alloc(u8, 4097));
    try std.testing.expect(oversized.denied());
    try std.testing.expect(oversized.deniedByOwnDemand());
}

test "budgeted allocator denial over the node memory limit is own demand" {
    const alloc = std.testing.allocator;
    var budgets = Options.defaultBudgets();
    budgets[@backingInt(Slice.document_extraction_working_set)] = .{ .hard_limit_bytes = 200 };
    var manager = ResourceManager.init(.{ .budgets = budgets, .memory_budget = .{ .hard_limit_bytes = 100 } });
    defer manager.deinit(alloc);

    var budgeted = BudgetedAllocator.init(&manager, .document_extraction_working_set, alloc, 1);
    defer budgeted.deinit();
    try std.testing.expectError(error.OutOfMemory, budgeted.threadSafeAllocator().alloc(u8, 150));
    try std.testing.expect(budgeted.denied());
    try std.testing.expect(budgeted.deniedByOwnDemand());
}

test "default tokenizer cache budget is aligned with its resource slice" {
    const budgets = Options.defaultBudgets();
    const policies = Options.defaultPolicies();
    const tokenizer_idx = @backingInt(Slice.inference_tokenizer_cache);
    try std.testing.expectEqual(
        @as(u64, 64 * 1024 * 1024),
        budgets[tokenizer_idx].soft_limit_bytes,
    );
    try std.testing.expectEqual(
        @as(u64, 128 * 1024 * 1024),
        budgets[tokenizer_idx].hard_limit_bytes,
    );
    try std.testing.expectEqual(
        PressureAction.shrink_cache,
        policies[tokenizer_idx].soft_action,
    );
    try std.testing.expectEqual(
        PressureAction.shrink_cache,
        policies[tokenizer_idx].hard_action,
    );
}

test "default lake range cache queue budget keeps its stable resource identity" {
    const budgets = Options.defaultBudgets();
    const policies = Options.defaultPolicies();
    const index = @backingInt(Slice.lake_range_cache_queue);
    try std.testing.expectEqual(@as(usize, 33), index);
    try std.testing.expectEqual(@as(u64, 384 * 1024 * 1024), budgets[index].soft_limit_bytes);
    try std.testing.expectEqual(@as(u64, 512 * 1024 * 1024), budgets[index].hard_limit_bytes);
    try std.testing.expectEqual(PressureAction.report, policies[index].soft_action);
    try std.testing.expectEqual(PressureAction.reject_work, policies[index].hard_action);
}

test "identity allocation failure rolls back every memory ledger" {
    var identity_storage: [1]u8 = undefined;
    var identity_fba = std.heap.FixedBufferAllocator.init(&identity_storage);
    var manager = ResourceManager.init(.{
        .identity_allocator = identity_fba.allocator(),
    });
    defer manager.deinit(std.testing.allocator);

    try std.testing.expectError(
        error.OutOfMemory,
        manager.reserve(.inference_tokenizer_cache, 10),
    );
    try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.used_bytes);
    try std.testing.expectError(
        error.ResourceTemporarilyUnavailable,
        manager.reserveBatchClassified(&.{.{
            .slice = .inference_model_residency,
            .bytes = 10,
        }}),
    );
    try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.used_bytes);

    var observed: u64 = 0;
    try std.testing.expectError(
        error.OutOfMemory,
        manager.adjustUsage(.inference_prompt_cache, &observed, 10),
    );
    try std.testing.expectEqual(@as(u64, 0), observed);
    try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.used_bytes);
}

test "manager teardown retires live observer snapshots" {
    var manager = ResourceManager.init(.{
        .identity_allocator = std.testing.allocator,
    });
    var observed: u64 = 0;
    try std.testing.expect(manager.tryObserveUsage(
        .inference_prompt_cache,
        &observed,
        4096,
    ));
    try std.testing.expectEqual(@as(u64, 4096), manager.snapshot().memory.used_bytes);

    // The observed allocation and manager share this shutdown boundary. The
    // manager owns and frees the identity registry even when no final zero
    // observation is useful to a caller.
    manager.deinit(std.testing.allocator);
}

fn sliceIndex(slice: Slice) usize {
    return @backingInt(slice);
}

pub fn pressureFor(budget: Budget, used_bytes: u64) Pressure {
    if (budget.hard_limit_bytes > 0 and used_bytes > budget.hard_limit_bytes) return .hard;
    if (budget.soft_limit_bytes > 0 and used_bytes > budget.soft_limit_bytes) return .soft;
    return .normal;
}

fn sliceStatsFromState(slice: Slice, state: MutableSlice) SliceStats {
    return .{
        .name = slice.name(),
        .used_bytes = state.used_bytes,
        .peak_bytes = state.peak_bytes,
        .soft_limit_bytes = state.budget.soft_limit_bytes,
        .hard_limit_bytes = state.budget.hard_limit_bytes,
        .soft_limit_events = state.soft_limit_events,
        .hard_limit_rejections = state.hard_limit_rejections,
        .oversized_single_grants = state.oversized_single_grants,
        .pressure = pressureFor(state.budget, state.used_bytes),
        .soft_action = state.policy.soft_action,
        .hard_action = state.policy.hard_action,
    };
}

fn clampU64(value: u64, min_value: u64, max_value: u64) u64 {
    if (max_value <= min_value) return min_value;
    return @min(@max(value, min_value), max_value);
}

fn mulDivSaturating(value: u64, numerator: u64, denominator: u64) u64 {
    if (value == 0 or numerator == 0 or denominator == 0) return 0;
    const product = @as(u128, value) * @as(u128, numerator);
    return @intCast(@min(@as(u128, std.math.maxInt(u64)), product / denominator));
}

fn cacheBenefitPerByte(sample: HbcCacheBenefitSample, miss_service_ns_per_miss: u64) u64 {
    if (sample.hits == 0 or miss_service_ns_per_miss == 0 or sample.resident_bytes == 0) return 0;
    const avoided_ns = @as(u128, sample.hits) * @as(u128, miss_service_ns_per_miss);
    const resident_kib = @max(@as(u64, 1), sample.resident_bytes / 1024);
    return @intCast(@min(@as(u128, std.math.maxInt(u64)), avoided_ns / resident_kib));
}

fn lockAtomic(mutex: *std.atomic.Mutex) void {
    @import("antfly_platform").sync.lockYielding(mutex);
}

test "resource manager tracks reservations and releases" {
    var manager = ResourceManager.init(.{});

    var reservation = try manager.reserve(.full_text_pending_segments, 4096);
    var stats = manager.snapshot();
    try std.testing.expectEqual(@as(u64, 4096), stats.slices[sliceIndex(.full_text_pending_segments)].used_bytes);
    try std.testing.expectEqual(@as(u64, 4096), stats.slices[sliceIndex(.full_text_pending_segments)].peak_bytes);

    reservation.release();
    stats = manager.snapshot();
    try std.testing.expectEqual(@as(u64, 0), stats.slices[sliceIndex(.full_text_pending_segments)].used_bytes);
}

test "resource manager grows optional cache reservations without waiting or crossing soft limits" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.hbc_node_metadata_cache)] = .{ .soft_limit_bytes = 64 };
    var manager = ResourceManager.init(.{ .budgets = budgets, .memory_budget = .{ .soft_limit_bytes = 80 } });
    defer manager.deinit(std.testing.allocator);
    var cache = manager.tryReserveOptional(.hbc_node_metadata_cache, 32).?;
    defer cache.release();
    const identity = cache.identity;
    {
        try std.testing.expect(manager.mutex.tryLock());
        defer manager.mutex.unlock();
        try std.testing.expect(!cache.tryGrowOptional(1));
    }
    var workspace = try manager.reserve(.dense_search_working_set, 32);
    defer workspace.release();
    try std.testing.expect(!cache.tryGrowOptional(17));
    try std.testing.expect(cache.tryGrowOptional(16));
    workspace.release();
    try std.testing.expect(!cache.tryGrowOptional(17));
    try std.testing.expect(cache.tryGrowOptional(16));
    try std.testing.expectEqual(identity, cache.identity);
    try std.testing.expectEqual(64, cache.bytes);
    try std.testing.expectEqual(64, manager.snapshot().memory.used_bytes);
    cache.release();
    try std.testing.expect(!cache.tryGrowOptional(1));
    try std.testing.expectEqual(0, manager.snapshot().memory.used_bytes);
    try std.testing.expectEqual(0, manager.snapshot().memory.accounting_errors);
}

test "batch reservation is atomic across inference resource slices" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.inference_model_residency)] = .{ .hard_limit_bytes = 100 };
    budgets[sliceIndex(.inference_kv_working_set)] = .{ .hard_limit_bytes = 20 };
    var manager = ResourceManager.init(.{ .budgets = budgets });

    try std.testing.expectError(
        error.ResourceBudgetExceeded,
        manager.reserveBatch(&.{
            .{ .slice = .inference_model_residency, .bytes = 80 },
            .{ .slice = .inference_kv_working_set, .bytes = 21 },
        }),
    );
    try std.testing.expectEqual(
        @as(u64, 0),
        manager.sliceStats(.inference_model_residency).used_bytes,
    );

    const admitted = [_]SliceAmount{
        .{ .slice = .inference_model_residency, .bytes = 80 },
        .{ .slice = .inference_kv_working_set, .bytes = 20 },
    };
    var reservation = try manager.reserveBatch(&admitted);
    try std.testing.expectEqual(
        @as(u64, 80),
        manager.sliceStats(.inference_model_residency).used_bytes,
    );
    reservation.release();
    try std.testing.expectEqual(
        @as(u64, 0),
        manager.sliceStats(.inference_model_residency).used_bytes,
    );
}

test "classified batch reservation distinguishes size from contention" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.inference_model_residency)] = .{ .hard_limit_bytes = 100 };
    var manager = ResourceManager.init(.{ .budgets = budgets });

    try std.testing.expectError(
        error.ResourceRequestTooLarge,
        manager.reserveBatchClassified(&.{
            .{ .slice = .inference_model_residency, .bytes = 101 },
        }),
    );

    const admitted = [_]SliceAmount{
        .{ .slice = .inference_model_residency, .bytes = 80 },
    };
    var reservation = try manager.reserveBatchClassified(&admitted);
    try std.testing.expectError(
        error.ResourceTemporarilyUnavailable,
        manager.reserveBatchClassified(&.{
            .{ .slice = .inference_model_residency, .bytes = 21 },
        }),
    );
    try std.testing.expectEqual(
        @as(u64, 80),
        manager.sliceStats(.inference_model_residency).used_bytes,
    );

    reservation.release();
    const after_release = [_]SliceAmount{
        .{ .slice = .inference_model_residency, .bytes = 21 },
    };
    var after_release_reservation = try manager.reserveBatchClassified(&after_release);
    after_release_reservation.release();
}

test "aggregate host memory admission is atomic across slices" {
    var manager = ResourceManager.init(.{
        .memory_budget = .{ .soft_limit_bytes = 75, .hard_limit_bytes = 100 },
    });

    var first = try manager.reserve(.full_text_build_working_set, 70);
    defer first.release();
    try std.testing.expectError(
        error.ResourceTemporarilyUnavailable,
        manager.reserveBatchClassified(&.{
            .{ .slice = .lsm_compaction_work, .bytes = 20 },
            .{ .slice = .dense_apply_working_set, .bytes = 11 },
        }),
    );
    const stats = manager.snapshot();
    try std.testing.expectEqual(@as(u64, 70), stats.memory.used_bytes);
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.lsm_compaction_work).used_bytes);
    try std.testing.expectEqual(@as(u64, 1), stats.memory.hard_limit_rejections);
}

test "logical inference slices can charge only physical host memory" {
    var manager = ResourceManager.init(.{
        .memory_budget = .{ .hard_limit_bytes = 100 },
    });
    const logical = [_]SliceAmount{
        .{ .slice = .inference_model_residency, .bytes = 240 },
        .{ .slice = .inference_kv_working_set, .bytes = 60 },
    };
    var reservation = try manager.reserveBatchClassifiedWithHostCharge(&logical, 80);
    try std.testing.expectEqual(@as(u64, 300), manager.sliceStats(.inference_model_residency).used_bytes +
        manager.sliceStats(.inference_kv_working_set).used_bytes);
    try std.testing.expectEqual(@as(u64, 80), manager.snapshot().memory.used_bytes);
    reservation.release();
    try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.used_bytes);
}

test "batch release accounting errors fail closed" {
    var manager = ResourceManager.init(.{});
    const admitted = [_]SliceAmount{
        .{ .slice = .inference_model_residency, .bytes = 20 },
        .{ .slice = .inference_kv_working_set, .bytes = 10 },
    };
    var first = try manager.reserveBatchClassifiedWithHostCharge(&admitted, 15);
    var second = try manager.reserveBatchClassifiedWithHostCharge(&admitted, 15);
    var first_copy = first;

    first.release();
    first.release();
    first_copy.release();
    var stats = manager.snapshot();
    try std.testing.expectEqual(@as(u64, 15), stats.memory.used_bytes);
    try std.testing.expectEqual(@as(u64, 20), manager.sliceStats(.inference_model_residency).used_bytes);
    try std.testing.expectEqual(@as(u64, 1), stats.memory.accounting_errors);

    try std.testing.expectError(
        error.InvalidReservationReduction,
        second.retain(&.{.{ .slice = .inference_model_residency, .bytes = 21 }}, 15),
    );
    try std.testing.expectError(
        error.DuplicateResourceSlice,
        second.retain(&.{
            .{ .slice = .inference_model_residency, .bytes = 10 },
            .{ .slice = .inference_model_residency, .bytes = 10 },
        }, 15),
    );
    try std.testing.expectEqual(@as(u64, 15), manager.snapshot().memory.used_bytes);

    // Simulate a damaged aggregate ledger. Release must retain every slice
    // reservation and make the mismatch observable rather than saturating.
    manager.memory.used_bytes = 14;
    second.release();
    stats = manager.snapshot();
    try std.testing.expectEqual(@as(u64, 14), stats.memory.used_bytes);
    try std.testing.expectEqual(@as(u64, 20), manager.sliceStats(.inference_model_residency).used_bytes);
    try std.testing.expectEqual(@as(u64, 4), stats.memory.accounting_errors);
}

test "resource identity ledgers bound tombstones across churn and reject stale owners" {
    var manager = ResourceManager.init(.{ .identity_allocator = std.testing.allocator });
    defer manager.deinit(std.testing.allocator);
    var pinned = try manager.reserve(.dense_apply_working_set, 7);
    defer pinned.release();
    var stale: ?Reservation = null;
    var stale_batch: ?BatchReservation = null;
    for (0..8192) |i| {
        var reservation = try manager.reserve(.dense_apply_working_set, 3);
        var batch = try manager.reserveBatch(&.{.{ .slice = .dense_apply_working_set, .bytes = 5 }});
        if (i == 0) {
            stale = reservation;
            stale_batch = batch;
        }
        const key = i + 1;
        try std.testing.expect(manager.tryObserveUsageIdentity(.dense_apply_working_set, key, 0, 11));
        try std.testing.expect(manager.tryObserveUsageIdentity(.dense_apply_working_set, key, 11, 0));
        reservation.release();
        batch.release();
        try std.testing.expectEqual(@as(u64, 7), manager.snapshot().memory.used_bytes);
        try std.testing.expect(manager.reservation_identities.removals < @max(1, manager.reservation_identities.map.capacity() / 8));
        try std.testing.expect(manager.batch_reservation_identities.removals < @max(1, manager.batch_reservation_identities.map.capacity() / 8));
        try std.testing.expect(manager.observer_identities.removals < @max(1, manager.observer_identities.map.capacity() / 8));
    }
    stale.?.release();
    stale_batch.?.release();
    try std.testing.expectEqual(@as(u64, 7), manager.snapshot().memory.used_bytes);
    try std.testing.expectEqual(@as(u64, 2), manager.snapshot().memory.accounting_errors);
    try std.testing.expect(manager.reservation_identities.rehashes > 0);
    try std.testing.expect(manager.batch_reservation_identities.rehashes > 0);
    try std.testing.expect(manager.observer_identities.rehashes > 0);
}

test "single release and observer mismatch cannot debit unrelated memory" {
    var manager = ResourceManager.init(.{});
    var first = try manager.reserve(.inference_tokenizer_cache, 10);
    var unrelated = try manager.reserve(.inference_model_residency, 20);

    var corrupt_copy = first;
    corrupt_copy.bytes = 11;
    corrupt_copy.release();
    var stats = manager.snapshot();
    try std.testing.expectEqual(@as(u64, 30), stats.memory.used_bytes);
    try std.testing.expectEqual(@as(u64, 10), manager.sliceStats(.inference_tokenizer_cache).used_bytes);

    var stale_observation: u64 = 11;
    try std.testing.expect(!manager.tryObserveUsage(
        .inference_tokenizer_cache,
        &stale_observation,
        0,
    ));
    stats = manager.snapshot();
    try std.testing.expectEqual(@as(u64, 30), stats.memory.used_bytes);
    try std.testing.expectEqual(@as(u64, 11), stale_observation);
    try std.testing.expectEqual(@as(u64, 2), stats.memory.accounting_errors);

    var observed_first: u64 = 0;
    var observed_second: u64 = 0;
    try std.testing.expect(manager.tryObserveUsage(
        .inference_prompt_cache,
        &observed_first,
        10,
    ));
    try std.testing.expect(manager.tryObserveUsage(
        .inference_prompt_cache,
        &observed_second,
        20,
    ));
    observed_first = 0;
    try std.testing.expect(!manager.tryObserveUsage(
        .inference_prompt_cache,
        &observed_first,
        0,
    ));
    try std.testing.expectEqual(
        @as(u64, 30),
        manager.sliceStats(.inference_prompt_cache).used_bytes,
    );
    observed_first = 10;
    try std.testing.expect(manager.tryObserveUsage(.inference_prompt_cache, &observed_first, 0));
    try std.testing.expect(manager.tryObserveUsage(.inference_prompt_cache, &observed_second, 0));

    first.release();
    unrelated.release();
    try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.used_bytes);
}

test "bounded oversized progress cannot bypass aggregate host memory" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.text_merge_buffers)] = .{ .hard_limit_bytes = 10 };
    var manager = ResourceManager.init(.{
        .memory_budget = .{ .hard_limit_bytes = 15 },
        .budgets = budgets,
    });
    try std.testing.expectError(
        error.ResourceBudgetExceeded,
        manager.reserveBoundedOversizedSingle(.text_merge_buffers, 18, 2),
    );
    try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.used_bytes);
}

test "dense search bandwidth admission is FIFO and work weighted" {
    var manager = ResourceManager.init(.{ .dense_search_bandwidth_capacity_bytes = 10 });
    defer manager.deinit(std.testing.allocator);
    var first = try manager.acquireDenseSearchBandwidth(7, null, null);
    try std.testing.expectEqual(@as(u64, 0), first.queue_ns);

    const State = struct {
        manager: *ResourceManager,
        bytes: u64,
        order_counter: *std.atomic.Value(u32),
        queue_ns: u64 = 0,
        order: std.atomic.Value(u32) = .init(0),
        release: std.atomic.Value(bool) = .init(false),

        fn run(self: *@This()) void {
            var lease = self.manager.acquireDenseSearchBandwidth(self.bytes, null, null) catch unreachable;
            self.queue_ns = lease.queue_ns;
            const order = self.order_counter.fetchAdd(1, .acq_rel) + 1;
            self.order.store(order, .release);
            while (!self.release.load(.acquire)) platform_time.yieldBriefly();
            lease.release();
        }
    };
    var order_counter = std.atomic.Value(u32).init(0);
    var heavy = State{ .manager = &manager, .bytes = 8, .order_counter = &order_counter };
    const heavy_thread = try std.Thread.spawn(.{}, State.run, .{&heavy});
    while (manager.denseSearchAdmissionStats().queued_queries != 1) platform_time.yieldBriefly();
    var light = State{ .manager = &manager, .bytes = 3, .order_counter = &order_counter };
    const light_thread = try std.Thread.spawn(.{}, State.run, .{&light});
    while (manager.denseSearchAdmissionStats().queued_queries != 2) platform_time.yieldBriefly();

    // The light request would fit beside the active request, but cannot barge
    // ahead of the older heavy request.
    try std.testing.expectEqual(@as(u32, 0), light.order.load(.acquire));
    first.release();
    while (heavy.order.load(.acquire) == 0) platform_time.yieldBriefly();
    try std.testing.expectEqual(@as(u32, 1), heavy.order.load(.acquire));
    try std.testing.expectEqual(@as(u32, 0), light.order.load(.acquire));
    heavy.release.store(true, .release);
    while (light.order.load(.acquire) == 0) platform_time.yieldBriefly();
    try std.testing.expectEqual(@as(u32, 2), light.order.load(.acquire));
    light.release.store(true, .release);
    heavy_thread.join();
    light_thread.join();

    const stats = manager.denseSearchAdmissionStats();
    try std.testing.expectEqual(@as(u64, 8), stats.peak_active_bytes);
    try std.testing.expectEqual(@as(u64, 1), stats.peak_active_queries);
    try std.testing.expectEqual(@as(u64, 2), stats.waits);
    try std.testing.expect(heavy.queue_ns > 0 and light.queue_ns > 0);
    try std.testing.expectEqual(stats.wait_ns, heavy.queue_ns + light.queue_ns);
}

test "dense search bandwidth admission removes cancelled waiters" {
    var manager = ResourceManager.init(.{ .dense_search_bandwidth_capacity_bytes = 1 });
    defer manager.deinit(std.testing.allocator);
    var first = try manager.acquireDenseSearchBandwidth(1, null, null);

    const State = struct {
        manager: *ResourceManager,
        cancelled: std.atomic.Value(bool) = .init(false),
        saw_cancelled: std.atomic.Value(bool) = .init(false),

        fn isCancelled(raw: *const anyopaque) bool {
            const signal: *const std.atomic.Value(bool) = @ptrCast(@alignCast(raw));
            return signal.load(.acquire);
        }

        fn run(self: *@This()) void {
            var lease = self.manager.acquireDenseSearchBandwidth(1, .{
                .ptr = &self.cancelled,
                .is_cancelled = isCancelled,
            }, std.Io.Threaded.global_single_threaded.io()) catch |err| {
                std.debug.assert(err == error.Cancelled);
                self.saw_cancelled.store(true, .release);
                return;
            };
            lease.release();
        }
    };
    var state = State{ .manager = &manager };
    const thread = try std.Thread.spawn(.{}, State.run, .{&state});
    while (manager.denseSearchAdmissionStats().queued_queries != 1) platform_time.yieldBriefly();
    state.cancelled.store(true, .release);
    thread.join();
    try std.testing.expect(state.saw_cancelled.load(.acquire));
    const stats = manager.denseSearchAdmissionStats();
    try std.testing.expectEqual(@as(u64, 0), stats.queued_queries);
    try std.testing.expectEqual(@as(u64, 1), stats.cancellations);
    first.release();
}

test "dense search bandwidth cancellation racing a grant returns its full charge" {
    var manager = ResourceManager.init(.{ .dense_search_bandwidth_capacity_bytes = 10 });
    defer manager.deinit(std.testing.allocator);
    var blocker = try manager.acquireDenseSearchBandwidth(10, null, null);
    defer blocker.release();
    const Cancel = struct {
        blocker: *DenseSearchAdmissionLease,
        calls: usize = 0,
        fn check(ptr: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(ptr)));
            self.calls += 1;
            if (self.calls == 1) return false;
            self.blocker.release(); // synchronous grant between observing cancellation and removing
            return true;
        }
    };
    var cancel = Cancel{ .blocker = &blocker };
    try std.testing.expectError(error.Cancelled, manager.acquireDenseSearchBandwidth(7, .{ .ptr = &cancel, .is_cancelled = Cancel.check }, null));
    try std.testing.expectEqual(@as(usize, 2), cancel.calls);
    const stats = manager.denseSearchAdmissionStats();
    try std.testing.expectEqual(@as(u64, 0), stats.active_bytes);
    try std.testing.expectEqual(@as(u64, 0), stats.active_queries);
    try std.testing.expectEqual(@as(u64, 0), stats.queued_queries);
    try std.testing.expectEqual(@as(u64, 1), stats.cancellations);
    var next = try manager.acquireDenseSearchBandwidth(10, null, null);
    next.release();
    next.release();
    try std.testing.expectEqual(@as(u64, 0), manager.denseSearchAdmissionStats().active_bytes);
}

test "resource manager coordinates growable capacity by physical domain" {
    var manager = ResourceManager.init(.{
        .disk_safety_floor_bytes = 10,
        .disk_safety_floor_divisor = 0,
    });
    defer manager.deinit(std.testing.allocator);
    const observation = CapacityObservation{
        .available_bytes = 100,
        .capacity_bytes = 100,
        .observed_at_ns = 100,
        .valid_for_ns = 50,
    };

    var first = try manager.reserveCapacity(std.testing.allocator, 7, 60, observation, 100);
    defer first.release();
    try std.testing.expectError(error.CapacityUnavailable, manager.reserveCapacity(std.testing.allocator, 7, 31, observation, 100));
    var independent = try manager.reserveCapacity(std.testing.allocator, 8, 80, observation, 100);
    independent.release();

    try first.grow(20, observation, 100);
    try std.testing.expectError(error.CapacityUnavailable, first.grow(11, observation, 100));
    try first.resize(50, observation, 100);
    const stats = manager.capacityStats();
    try std.testing.expectEqual(@as(u64, 50), stats.reserved_bytes);
    try std.testing.expectEqual(@as(u64, 2), stats.denials);
    try std.testing.expectEqual(@as(u64, 1), stats.growth_denials);
    try std.testing.expectEqual(@as(usize, 2), stats.domain_count);
}

test "capacity percentage safety floor is capped on large volumes" {
    var manager = ResourceManager.init(.{
        .disk_safety_floor_bytes = 10,
        .disk_safety_floor_divisor = 20,
        .disk_safety_floor_max_bytes = 30,
    });
    defer manager.deinit(std.testing.allocator);
    const observation = CapacityObservation{
        .available_bytes = 100,
        .capacity_bytes = 1000,
    };

    // Five percent would reserve 50 bytes. The independent 30-byte emergency
    // cap leaves room for 70 bytes of explicitly accounted maintenance.
    var admitted = try manager.reserveCapacity(std.testing.allocator, 7, 70, observation, 0);
    defer admitted.release();
    try std.testing.expectError(
        error.CapacityUnavailable,
        manager.reserveCapacity(std.testing.allocator, 7, 1, observation, 0),
    );
    const domains = try manager.capacityDomainStats(std.testing.allocator);
    defer std.testing.allocator.free(domains);
    try std.testing.expectEqual(@as(usize, 1), domains.len);
    try std.testing.expectEqual(@as(u64, 30), domains[0].last_safety_floor_bytes);
    try std.testing.expectEqual(@as(?u64, 0), domains[0].floor_shortfall_bytes);
    try std.testing.expectError(error.CapacityUnavailable, admitted.revalidate(.{ .available_bytes = 80, .capacity_bytes = 1000 }, 0));
    const under = try manager.capacityDomainStats(std.testing.allocator);
    defer std.testing.allocator.free(under);
    try std.testing.expectEqual(@as(?u64, 20), under[0].floor_shortfall_bytes);
}

test "resource manager owns capacity domains independently of consumer allocator" {
    var manager = ResourceManager.init(.{
        .identity_allocator = std.testing.allocator,
        .disk_safety_floor_bytes = 0,
        .disk_safety_floor_divisor = 0,
    });
    defer manager.deinit(std.testing.allocator);

    var reservation = try manager.reserveCapacity(std.heap.page_allocator, 7, 1, .{}, 0);
    reservation.release();
    try std.testing.expectEqual(@as(usize, 1), manager.capacityStats().domain_count);
}

test "capacity reservation revalidation fails closed when available space falls" {
    var manager = ResourceManager.init(.{
        .disk_safety_floor_bytes = 10,
        .disk_safety_floor_divisor = 0,
    });
    defer manager.deinit(std.testing.allocator);

    var reservation = try manager.reserveCapacity(std.testing.allocator, 7, 60, .{
        .available_bytes = 100,
        .capacity_bytes = 100,
        .observed_at_ns = 100,
        .valid_for_ns = 100,
    }, 100);
    defer reservation.release();

    try reservation.revalidate(.{
        .available_bytes = 75,
        .capacity_bytes = 100,
        .observed_at_ns = 110,
        .valid_for_ns = 100,
    }, 110);
    try std.testing.expect(!try reservation.fits(.{
        .available_bytes = 65,
        .capacity_bytes = 100,
        .observed_at_ns = 120,
        .valid_for_ns = 100,
    }, 120));
    try std.testing.expectEqual(@as(u64, 0), manager.capacityStats().denials);
    try std.testing.expectError(error.CapacityUnavailable, reservation.revalidate(.{
        .available_bytes = 65,
        .capacity_bytes = 100,
        .observed_at_ns = 120,
        .valid_for_ns = 100,
    }, 120));

    const stats = manager.capacityStats();
    try std.testing.expectEqual(@as(u64, 60), stats.reserved_bytes);
    try std.testing.expectEqual(@as(u64, 1), stats.denials);
    try std.testing.expectEqual(@as(u64, 1), stats.growth_denials);
}

test "resource manager rejects stale known capacity but accounts unknown capacity" {
    var manager = ResourceManager.init(.{ .disk_safety_floor_bytes = 0 });
    defer manager.deinit(std.testing.allocator);
    try std.testing.expectError(error.CapacityObservationStale, manager.reserveCapacity(
        std.testing.allocator,
        1,
        1,
        .{ .available_bytes = 100, .observed_at_ns = 10, .valid_for_ns = 5 },
        16,
    ));
    var accounting_only = try manager.reserveCapacity(std.testing.allocator, 1, 1000, .{}, 16);
    accounting_only.release();
    try std.testing.expectEqual(@as(u64, 1), manager.capacityStats().stale_observations);
}

test "resource manager capacity source is immutable after composition" {
    const Source = struct {
        fn observe(_: *anyopaque) anyerror!CapacityObservation {
            return .{};
        }
    };
    var first_context: u8 = 0;
    var second_context: u8 = 0;
    const first = CapacitySource{ .ptr = &first_context, .domain_id = 7, .observe = Source.observe };
    const second = CapacitySource{ .ptr = &second_context, .domain_id = 8, .observe = Source.observe };

    var manager = ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    try manager.installCapacitySource(first);
    try manager.installCapacitySource(first);
    try std.testing.expectError(error.CapacitySourceAlreadyInstalled, manager.installCapacitySource(second));

    var admitted = ResourceManager.init(.{ .disk_safety_floor_bytes = 0 });
    defer admitted.deinit(std.testing.allocator);
    var reservation = try admitted.reserveCapacity(std.testing.allocator, 1, 1, .{}, 0);
    reservation.release();
    try std.testing.expectError(error.CapacitySourceInstalledAfterAdmission, admitted.installCapacitySource(first));
}

test "resource manager tracks full text build working set independently" {
    var manager = ResourceManager.init(.{});
    var current: u64 = 0;

    try manager.adjustUsage(.full_text_build_working_set, &current, 8192);
    try std.testing.expectEqual(@as(u64, 8192), current);

    const build_stats = manager.sliceStats(.full_text_build_working_set);
    const pending_stats = manager.sliceStats(.full_text_pending_segments);
    try std.testing.expectEqual(@as(u64, 8192), build_stats.used_bytes);
    try std.testing.expectEqual(@as(u64, 0), pending_stats.used_bytes);

    try manager.adjustUsage(.full_text_build_working_set, &current, 0);
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.full_text_build_working_set).used_bytes);
}

test "bounded observer growth grants aggregate slice and host capacity atomically" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.document_extraction_working_set)] = .{ .hard_limit_bytes = 100 };
    var manager = ResourceManager.init(.{
        .budgets = budgets,
        .memory_budget = .{ .hard_limit_bytes = 80 },
    });
    var requester: u64 = 0;
    var competing_slice_owner: u64 = 0;
    var other_slice_owner: u64 = 0;
    defer manager.observeUsage(.document_extraction_working_set, &requester, 0);
    defer manager.observeUsage(.document_extraction_working_set, &competing_slice_owner, 0);
    defer manager.observeUsage(.full_text_build_working_set, &other_slice_owner, 0);

    try manager.adjustUsage(.document_extraction_working_set, &requester, 10);
    try manager.adjustUsage(.document_extraction_working_set, &competing_slice_owner, 30);
    try manager.adjustUsage(.full_text_build_working_set, &other_slice_owner, 20);
    try std.testing.expectEqual(
        @as(u64, 20),
        try manager.adjustUsageAtMost(.document_extraction_working_set, &requester, 100),
    );
    try std.testing.expectEqual(@as(u64, 30), requester);
    try std.testing.expectEqual(@as(u64, 60), manager.sliceStats(.document_extraction_working_set).used_bytes);
    try std.testing.expectEqual(@as(u64, 80), manager.snapshot().memory.used_bytes);
    try std.testing.expectError(
        error.ResourceBudgetExceeded,
        manager.adjustUsageAtMost(.document_extraction_working_set, &requester, 1),
    );
}

test "owned split reservations prevent concurrent headroom theft" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.document_extraction_working_set)] = .{ .hard_limit_bytes = 100 };
    var manager = ResourceManager.init(.{
        .budgets = budgets,
        .memory_budget = .{ .hard_limit_bytes = 90 },
    });

    var reservation = try manager.reserveOwnedSplitAtMost(.document_extraction_working_set, 100, 30);
    defer reservation.release();
    try std.testing.expectEqual(@as(u64, 60), reservation.primary_bytes);
    try std.testing.expectEqual(@as(u64, 30), reservation.secondary_bytes);
    try std.testing.expectEqual(@as(u64, 90), reservation.reservation.reservedBytes());
    try std.testing.expectEqual(@as(u64, 90), manager.sliceStats(.document_extraction_working_set).used_bytes);
    try std.testing.expectEqual(@as(u64, 90), manager.snapshot().memory.used_bytes);
    try std.testing.expectError(error.ResourceBudgetExceeded, manager.reserve(.document_extraction_working_set, 1));
    if (!builtin.single_threaded and builtin.os.tag != .freestanding) {
        const Concurrent = struct {
            manager: *ResourceManager,
            acquired: std.atomic.Value(bool) = .init(false),

            fn run(self: *@This()) void {
                var competing = self.manager.reserve(.document_extraction_working_set, 1) catch return;
                self.acquired.store(true, .release);
                competing.release();
            }
        };
        var concurrent = Concurrent{ .manager = &manager };
        const thread = try std.Thread.spawn(.{}, Concurrent.run, .{&concurrent});
        thread.join();
        try std.testing.expect(!concurrent.acquired.load(.acquire));
    }
}

test "nonreclaiming partial reservations atomically respect slice and host headroom" {
    const Probe = struct {
        calls: usize = 0,
        fn reclaim(raw: *anyopaque, _: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return 0;
        }
    };
    for ([_]u64{ 90, 200 }) |host_limit| {
        var budgets = Options.defaultBudgets();
        budgets[sliceIndex(.document_extraction_working_set)] = .{ .hard_limit_bytes = 100 };
        var manager = ResourceManager.init(.{ .budgets = budgets, .memory_budget = .{ .hard_limit_bytes = host_limit } });
        defer manager.deinit(std.testing.allocator);
        var probe = Probe{};
        const id = try manager.registerReclaimer(.document_extraction_working_set, &probe, Probe.reclaim);
        defer manager.unregisterReclaimer(id);
        var held = try manager.reserveWithoutReclaim(.document_extraction_working_set, 40);
        defer held.release();
        var other = try manager.reserveWithoutReclaim(.hbc_node_metadata_cache, 10);
        defer other.release();
        var growth = try manager.reserveAtMostWithoutReclaim(.document_extraction_working_set, 100);
        try std.testing.expectEqual(@as(u64, if (host_limit == 90) 40 else 60), growth.bytes);
        try std.testing.expectError(error.ResourceBudgetExceeded, manager.reserveAtMostWithoutReclaim(.document_extraction_working_set, 1));
        try std.testing.expectEqual(@as(usize, 0), probe.calls);
        growth.release();
        try std.testing.expectEqual(@as(u64, 40), manager.sliceStats(.document_extraction_working_set).used_bytes);
        var zero = try manager.reserveAtMostWithoutReclaim(.document_extraction_working_set, 0);
        zero.release();
    }
}

test "owned split reservations reclaim before partial fallback for slice pressure" {
    const Context = struct {
        manager: *ResourceManager,
        slice: Slice,
        accounted: u64 = 0,
        pinned: bool = false,
        calls: usize = 0,

        fn reclaim(raw: *anyopaque, target: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (self.pinned) return 0;
            const released = @min(target, self.accounted);
            self.manager.observeUsage(self.slice, &self.accounted, self.accounted - released);
            return released;
        }
    };
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.document_extraction_working_set)] = .{ .hard_limit_bytes = 100 };
    var manager = ResourceManager.init(.{ .budgets = budgets, .memory_budget = .{ .hard_limit_bytes = 200 } });
    defer manager.deinit(std.testing.allocator);
    var unrelated = Context{ .manager = &manager, .slice = .hbc_node_metadata_cache };
    manager.observeUsage(unrelated.slice, &unrelated.accounted, 40);
    const unrelated_id = try manager.registerReclaimer(unrelated.slice, &unrelated, Context.reclaim);
    defer manager.unregisterReclaimer(unrelated_id);
    var document = Context{ .manager = &manager, .slice = .document_extraction_working_set, .pinned = true };
    manager.observeUsage(document.slice, &document.accounted, 60);
    const document_id = try manager.registerReclaimer(document.slice, &document, Context.reclaim);
    defer manager.unregisterReclaimer(document_id);

    try std.testing.expectError(error.ResourceBudgetExceeded, manager.reserveOwnedSplitAtMost(document.slice, 1, 70));
    try std.testing.expectEqual(@as(usize, 0), unrelated.calls);
    document.pinned = false;
    var reservation = try manager.reserveOwnedSplitAtMost(document.slice, 1, 70);
    defer reservation.release();
    try std.testing.expectEqual(@as(u64, 29), document.accounted);
    try std.testing.expectEqual(@as(u64, 40), unrelated.accounted);
    try std.testing.expectEqual(@as(usize, 0), unrelated.calls);
    try std.testing.expectEqual(@as(u64, 1), reservation.primary_bytes);
    try std.testing.expectEqual(@as(u64, 70), reservation.secondary_bytes);
}

test "owned split reservations reclaim before partial fallback" {
    const ReclaimContext = struct {
        manager: *ResourceManager,
        accounted: u64 = 0,

        fn reclaim(raw: *anyopaque, target: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const released = @min(target, self.accounted);
            self.manager.observeUsage(.hbc_node_metadata_cache, &self.accounted, self.accounted - released);
            return released;
        }
    };

    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.document_extraction_working_set)] = .{ .hard_limit_bytes = 200 };
    var manager = ResourceManager.init(.{
        .budgets = budgets,
        .memory_budget = .{ .hard_limit_bytes = 100 },
    });
    defer manager.deinit(std.testing.allocator);
    var reclaimable = ReclaimContext{ .manager = &manager };
    manager.observeUsage(.hbc_node_metadata_cache, &reclaimable.accounted, 40);
    const reclaimer_id = try manager.registerReclaimer(.hbc_node_metadata_cache, &reclaimable, ReclaimContext.reclaim);
    defer manager.unregisterReclaimer(reclaimer_id);

    var reservation = try manager.reserveOwnedSplitAtMost(.document_extraction_working_set, 70, 30);
    defer reservation.release();
    try std.testing.expectEqual(@as(u64, 70), reservation.primary_bytes);
    try std.testing.expectEqual(@as(u64, 30), reservation.secondary_bytes);
    try std.testing.expectEqual(@as(u64, 0), reclaimable.accounted);
    try std.testing.expectEqual(@as(u64, 100), manager.snapshot().memory.used_bytes);
}

test "owned split secondary credit transfers into a budgeted allocator" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.document_extraction_working_set)] = .{ .hard_limit_bytes = 100 };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(std.testing.allocator);

    var split = try manager.reserveOwnedSplitAtMost(.document_extraction_working_set, 70, 30);
    defer split.release();
    var retained = BudgetedAllocator.init(
        &manager,
        .document_extraction_working_set,
        std.testing.allocator,
        1,
    );
    defer retained.deinit();

    var aliased_source = split.reservation;
    try std.testing.expectError(
        error.ResourceAccountingMismatch,
        split.reservation.transferCreditTo(&aliased_source, 1),
    );
    try split.transferSecondaryTo(&retained);
    try std.testing.expectEqual(@as(u64, 0), split.secondary_bytes);
    try std.testing.expectEqual(@as(u64, 70), split.reservation.bytes);
    try std.testing.expectEqual(@as(u64, 30), retained.reservation.bytes);
    try std.testing.expectEqual(@as(u64, 100), manager.sliceStats(.document_extraction_working_set).used_bytes);

    const retained_alloc = retained.allocator();
    const value = try retained_alloc.alloc(u8, 30);
    split.release();
    try std.testing.expectEqual(@as(u64, 30), manager.sliceStats(.document_extraction_working_set).used_bytes);
    retained_alloc.free(value);
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.document_extraction_working_set).used_bytes);
}

test "pinned split credit survives idle allocation windows" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.document_extraction_working_set)] = .{ .hard_limit_bytes = 100 };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(std.testing.allocator);

    var split = try manager.reserveOwnedSplitAtMost(.document_extraction_working_set, 70, 30);
    defer split.release();
    var invocation = BudgetedAllocator.init(
        &manager,
        .document_extraction_working_set,
        std.testing.allocator,
        1,
    );
    try split.transferSecondaryToPinned(&invocation);
    const invocation_alloc = invocation.allocator();
    const first_window = try invocation_alloc.alloc(u8, 30);
    invocation_alloc.free(first_window);
    try std.testing.expectEqual(@as(u64, 100), manager.sliceStats(.document_extraction_working_set).used_bytes);
    const second_window = try invocation_alloc.alloc(u8, 30);
    invocation_alloc.free(second_window);
    split.release();
    try std.testing.expectEqual(@as(u64, 30), manager.sliceStats(.document_extraction_working_set).used_bytes);
    invocation.deinit();
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.document_extraction_working_set).used_bytes);
}

test "resource manager tracks inference prompt cache usage" {
    var manager = ResourceManager.init(.{});
    var current: u64 = 0;

    manager.observeUsage(.inference_prompt_cache, &current, 8192);
    try std.testing.expectEqual(@as(u64, 8192), manager.sliceStats(.inference_prompt_cache).used_bytes);

    manager.observeUsage(.inference_prompt_cache, &current, 0);
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.inference_prompt_cache).used_bytes);
}

test "resource manager records soft and hard budget pressure" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.derived_backlog)] = .{
        .soft_limit_bytes = 10,
        .hard_limit_bytes = 20,
    };
    var manager = ResourceManager.init(.{ .budgets = budgets });

    var first = try manager.reserve(.derived_backlog, 12);
    defer first.release();
    var stats = manager.snapshot();
    try std.testing.expectEqual(@as(u64, 1), stats.slices[sliceIndex(.derived_backlog)].soft_limit_events);

    try std.testing.expectError(error.ResourceBudgetExceeded, manager.reserve(.derived_backlog, 9));
    stats = manager.snapshot();
    try std.testing.expectEqual(@as(u64, 1), stats.slices[sliceIndex(.derived_backlog)].hard_limit_rejections);
}

test "latency-sensitive derived replay defers only optional background work" {
    var manager = ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);

    try std.testing.expect(!manager.shouldDeferSoftCompactionForDerivedReplay());
    manager.beginLatencySensitiveDerivedReplay();
    manager.beginLatencySensitiveDerivedReplay();
    try std.testing.expect(manager.shouldDeferSoftCompactionForDerivedReplay());
    manager.finishLatencySensitiveDerivedReplay();
    try std.testing.expect(manager.shouldDeferSoftCompactionForDerivedReplay());
    manager.finishLatencySensitiveDerivedReplay();
    try std.testing.expect(manager.shouldDeferSoftCompactionForDerivedReplay());
    manager.latency_sensitive_derived_replay_quiet_until_ns.store(0, .release);
    try std.testing.expect(!manager.shouldDeferSoftCompactionForDerivedReplay());
}

test "foreground traffic defers optional maintenance through bounded quiet windows" {
    var manager = ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);

    try std.testing.expect(!manager.shouldDeferOptionalMaintenanceForForegroundTraffic());
    manager.beginForegroundQuery();
    manager.beginForegroundQuery();
    try std.testing.expect(manager.shouldDeferOptionalMaintenanceForForegroundTraffic());
    manager.finishForegroundQuery();
    try std.testing.expect(manager.shouldDeferOptionalMaintenanceForForegroundTraffic());
    manager.finishForegroundQuery();
    try std.testing.expect(manager.shouldDeferOptionalMaintenanceForForegroundTraffic());
    manager.foreground_query_quiet_until_ns.store(0, .release);
    try std.testing.expect(!manager.shouldDeferOptionalMaintenanceForForegroundTraffic());

    var write = manager.beginForegroundWrite();
    try std.testing.expect(manager.shouldDeferOptionalMaintenanceForForegroundTraffic());
    write.release();
    try std.testing.expect(manager.shouldDeferOptionalMaintenanceForForegroundTraffic());
    manager.foreground_write_quiet_until_ns.store(0, .release);
    try std.testing.expect(!manager.shouldDeferOptionalMaintenanceForForegroundTraffic());
}

test "resource manager quiet deadlines follow the supplied awake clock" {
    if (comptime builtin.os.tag == .freestanding) return error.SkipZigTest;
    const Clock = struct {
        fn now(context: ?*anyopaque, clock: std.Io.Clock) std.Io.Timestamp {
            std.debug.assert(clock == .awake);
            const ns: *const u64 = @ptrCast(@alignCast(context.?));
            return .fromNanoseconds(ns.*);
        }
    };
    var now_ns: u64 = 1;
    var vtable = std.testing.io.vtable.*;
    vtable.now = Clock.now;
    var manager = ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    manager.quiet_window_io = .{ .vtable = &vtable, .userdata = &now_ns };

    manager.beginForegroundQuery();
    manager.beginLatencySensitiveDerivedReplay();
    var write = manager.beginForegroundWrite();
    write.release();
    manager.finishForegroundQuery();
    manager.finishLatencySensitiveDerivedReplay();
    now_ns = foreground_write_maintenance_quiet_ns;
    try std.testing.expect(manager.shouldDeferPostingRefreshForForegroundWrites());
    now_ns += 1;
    try std.testing.expect(!manager.shouldDeferPostingRefreshForForegroundWrites());
    try std.testing.expect(manager.shouldDeferOptionalMaintenanceForForegroundTraffic());
    try std.testing.expectEqual(ResourceManager.MaintenancePressure.query_quiet, manager.maintenancePressure());
    now_ns = 1 + foreground_query_maintenance_quiet_ns;
    try std.testing.expect(!manager.shouldDeferOptionalMaintenanceForForegroundTraffic());
    try std.testing.expect(manager.shouldDeferSoftCompactionForDerivedReplay());
    manager.post_ingest_reclaim = true;
    try std.testing.expectEqual(0, manager.trimAfterIngest());
    try std.testing.expect(manager.nextTrimDelayNs().? > 0);
    now_ns = 1 + dense_replay_soft_compaction_quiet_ns;
    try std.testing.expect(!manager.shouldDeferSoftCompactionForDerivedReplay());
    now_ns = 1 + foreground_write_maintenance_quiet_ns + ResourceManager.trim_idle_ns;
    try std.testing.expectEqual(0, manager.nextTrimDelayNs().?);
    _ = manager.trimAfterIngest();
    try std.testing.expectEqual(null, manager.nextTrimDelayNs());
}

test "resource manager background deferral follows slice policy" {
    var budgets = Options.defaultBudgets();
    var policies = Options.defaultPolicies();
    budgets[sliceIndex(.lsm_compaction_work)] = .{
        .soft_limit_bytes = 10,
        .hard_limit_bytes = 20,
    };
    policies[sliceIndex(.lsm_compaction_work)] = .{
        .soft_action = .defer_background_work,
        .hard_action = .reject_work,
    };
    var manager = ResourceManager.init(.{ .budgets = budgets, .policies = policies });

    var observed: u64 = 0;
    try std.testing.expect(!manager.shouldDeferBackgroundWork(.lsm_compaction_work));
    manager.observeUsage(.lsm_compaction_work, &observed, 11);
    try std.testing.expect(manager.shouldDeferBackgroundWork(.lsm_compaction_work));
    manager.observeUsage(.lsm_compaction_work, &observed, 21);
    try std.testing.expect(manager.shouldDeferBackgroundWork(.lsm_compaction_work));
    manager.observeUsage(.lsm_compaction_work, &observed, 0);
    try std.testing.expect(!manager.shouldDeferBackgroundWork(.lsm_compaction_work));
}

test "resource manager bounds and serializes oversized minimum progress" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.text_merge_buffers)] = .{
        .soft_limit_bytes = 8,
        .hard_limit_bytes = 10,
    };
    var manager = ResourceManager.init(.{ .budgets = budgets });

    try std.testing.expectError(
        error.ResourceBudgetExceeded,
        manager.reserve(.text_merge_buffers, 18),
    );

    var oversized = try manager.reserveBoundedOversizedSingle(.text_merge_buffers, 18, 2);
    var stats = manager.sliceStats(.text_merge_buffers);
    try std.testing.expectEqual(@as(u64, 18), stats.used_bytes);
    try std.testing.expectEqual(@as(u64, 18), stats.peak_bytes);
    try std.testing.expectEqual(@as(u64, 1), stats.oversized_single_grants);
    try std.testing.expectEqual(Pressure.hard, stats.pressure);

    // A second job cannot join the slice while its oversized grant is active.
    try std.testing.expectError(
        error.ResourceBudgetExceeded,
        manager.reserveBoundedOversizedSingle(.text_merge_buffers, 1, 2),
    );
    oversized.release();
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.text_merge_buffers).used_bytes);

    // The exception is bounded; it cannot silently turn the slice unlimited.
    try std.testing.expectError(
        error.ResourceBudgetExceeded,
        manager.reserveBoundedOversizedSingle(.text_merge_buffers, 21, 2),
    );
    stats = manager.sliceStats(.text_merge_buffers);
    try std.testing.expectEqual(@as(u64, 1), stats.oversized_single_grants);
    try std.testing.expectEqual(@as(u64, 3), stats.hard_limit_rejections);
}

test "resource manager owns dense repair replay pressure policy" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.lsm_wal_retention)] = .{ .hard_limit_bytes = 10 };
    budgets[sliceIndex(.derived_backlog)] = .{ .hard_limit_bytes = 20 };
    var manager = ResourceManager.init(.{ .budgets = budgets });

    var wal_bytes: u64 = 0;
    var backlog_bytes: u64 = 0;
    manager.observeUsage(.lsm_wal_retention, &wal_bytes, 10);
    manager.observeUsage(.derived_backlog, &backlog_bytes, 20);
    try std.testing.expect(!manager.denseRepairReplayPressureIsHard());

    manager.observeUsage(.derived_backlog, &backlog_bytes, 21);
    try std.testing.expect(manager.denseRepairReplayPressureIsHard());
    manager.observeUsage(.derived_backlog, &backlog_bytes, 0);
    manager.observeUsage(.lsm_wal_retention, &wal_bytes, 11);
    try std.testing.expect(manager.denseRepairReplayPressureIsHard());
}

test "resource manager owns HBC cache ceilings" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.hbc_node_metadata_cache)] = .{
        .soft_limit_bytes = 2048,
        .hard_limit_bytes = 4096,
    };
    var manager = ResourceManager.init(.{ .budgets = budgets });

    const local = manager.hbcCacheLimits(128, false);
    try std.testing.expectEqual(@as(usize, 4), local.max_cached_nodes);
    try std.testing.expectEqual(@as(usize, 7), local.max_cached_vectors);
    try std.testing.expectEqual(@as(usize, 16), local.max_cached_metadata);

    const shared = manager.hbcCacheLimits(128, true);
    try std.testing.expectEqual(@as(usize, 1), shared.max_cached_nodes);
    try std.testing.expectEqual(@as(usize, 1), shared.max_cached_vectors);
    try std.testing.expectEqual(@as(usize, 1), shared.max_cached_metadata);
}

test "resource manager derives elastic HBC cache-class policy from pressure" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.hbc_node_metadata_cache)] = .{
        .soft_limit_bytes = 800,
        .hard_limit_bytes = 1000,
    };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(std.testing.allocator);

    var policy = manager.hbcCachePolicy();
    try std.testing.expectEqual(@as(u64, 800), policy.target_bytes);
    try std.testing.expectEqual(@as(u64, 100), policy.protectedBytes(.node));
    try std.testing.expectEqual(@as(u64, 200), policy.protectedBytes(.quantized));
    try std.testing.expectEqual(@as(u64, 25), policy.protectedBytes(.metadata));
    try std.testing.expectEqual(@as(u64, 0), policy.protectedBytes(.vector));
    try std.testing.expectEqual(@as(u32, 1), policy.concurrent_vector_admission_stride);

    var observed: u64 = 0;
    manager.observeUsage(.hbc_node_metadata_cache, &observed, 900);
    policy = manager.hbcCachePolicy();
    try std.testing.expectEqual(@as(u32, 8), policy.concurrent_vector_admission_stride);

    manager.observeUsage(.hbc_node_metadata_cache, &observed, 1001);
    policy = manager.hbcCachePolicy();
    try std.testing.expectEqual(@as(u32, 0), policy.concurrent_vector_admission_stride);
    manager.observeUsage(.hbc_node_metadata_cache, &observed, 0);
}

test "resource manager bounds adaptive HBC benefit-per-byte targets" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.hbc_node_metadata_cache)] = .{
        .soft_limit_bytes = 8000,
        .hard_limit_bytes = 10_000,
    };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(std.testing.allocator);

    manager.observeHbcCacheBenefit(.{
        .{ .hits = 100, .misses = 10, .miss_service_ns = 100_000, .resident_bytes = 1024 },
        .{ .hits = 25, .misses = 5, .miss_service_ns = 25_000, .resident_bytes = 1024 },
        .{ .hits = 200, .misses = 20, .miss_service_ns = 400_000, .resident_bytes = 4096 },
        .{},
    });
    const policy = manager.hbcCachePolicy();
    try std.testing.expect(policy.adaptive);
    try std.testing.expect(policy.protectedBytes(.node) > 8000 / 8);
    try std.testing.expect(policy.protectedBytes(.vector) > 0);
    try std.testing.expect(policy.protectedBytes(.node) <= 8000 / 3);
    try std.testing.expect(policy.protectedBytes(.quantized) <= 8000 / 2);
    try std.testing.expect(policy.protectedBytes(.vector) <= 8000 / 2);
    try std.testing.expect(policy.protectedBytes(.metadata) <= 8000 / 8);
}

test "adaptive HBC benefit retains miss cost through all-hit samples" {
    var manager = ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    manager.observeHbcCacheBenefitSampled(.{
        .{},
        .{},
        .{ .hits = 8, .misses = 8, .miss_service_ns = 80_000, .resident_bytes = 4096 },
        .{},
    });
    const before = manager.hbc_cache_benefit[@backingInt(HbcCacheClass.vector)].score;
    try std.testing.expect(before > 0);

    manager.observeHbcCacheBenefitSampled(.{
        .{},
        .{},
        .{ .hits = 16, .resident_bytes = 4096 },
        .{},
    });
    const after = manager.hbc_cache_benefit[@backingInt(HbcCacheClass.vector)].score;
    try std.testing.expect(after >= before);
}

test "ordinal map budget keeps snapshot windows within the existing cache and respects overrides" {
    var manager = ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    const windows = dense_perf.enabledOverride("ANTFLY_EXPERIMENT_SNAPSHOT_ORDINAL_WINDOWS") orelse (builtin.os.tag == .linux);
    try std.testing.expectEqual(windows, manager.dense_snapshot_ordinal_windows);
    try std.testing.expectEqual(dense_perf.enabledOverride("ANTFLY_EXPERIMENT_ORDINAL_FIRST_FILL") orelse (builtin.os.tag == .linux), manager.ordinal_first_fill);
    try std.testing.expectEqual(dense_perf.enabledOverride("ANTFLY_EXPERIMENT_ORDINAL_EXPAND") orelse (builtin.os.tag == .linux), manager.ordinal_expand);
    try std.testing.expectEqual(dense_perf.enabledOverride("ANTFLY_EXPERIMENT_ORDINAL_INTERLEAVED") orelse false, manager.ordinal_interleaved);
    try std.testing.expectEqual(dense_perf.enabledOverride("ANTFLY_EXPERIMENT_ORDINAL_ADAPTIVE") orelse dense_perf.linuxStorageDefaults(), manager.ordinal_adaptive);
    try std.testing.expectEqual(dense_perf.enabledOverride("ANTFLY_EXPERIMENT_STRUCTURED_ORDINAL_BITMAP") orelse dense_perf.linuxStorageDefaults(), manager.structured_ordinal_bitmap);
    try std.testing.expectEqual(dense_perf.enabledOverride("ANTFLY_EXPERIMENT_ORDINAL_WINDOW_PREFIX") orelse false, manager.ordinal_window_prefix);
    if (@import("antfly_platform").env.getenvU64("ANTFLY_EXPERIMENT_ORDINAL_MIB") == null) {
        try std.testing.expectEqual(32, manager.ordinal_mib);
    }
    // A full selection spanning three windows at 1/16 density. The
    // density override and the empty-slot override must act independently.
    if (windows and manager.dense_snapshot_ordinal_ranges and std.heap.pageSize() <= ProjectionPageCache.page_size) {
        const cache = manager.snapshotOrdinalCache() orelse return error.MissingOrdinalCache;
        const n = ProjectionPageCache.Cache.Mapping.width / 16;
        var ordinals: [3 * n]u32 = undefined;
        for (&ordinals, 0..) |*ordinal, i| ordinal.* = @intCast(i * 16);
        var scan = cache.windowScan("snapshot", &ordinals);
        defer scan.finish();
        try std.testing.expectEqual(manager.ordinal_expand, scan.windows);
        if (scan.windows) {
            var ids: [n]u64 = undefined;
            const request = scan.copy(0, ordinals[0..n], &ids);
            if (manager.ordinal_first_fill) {
                try std.testing.expect(request == .admit and request.admit.empty_only);
            } else {
                try std.testing.expect(request == .miss);
            }
        }
        ordinals[ordinals.len - 1] = 16 * ordinals.len;
        try std.testing.expect(!cache.windowScan("snapshot", &ordinals).windows);
    }
    manager.dense_snapshot_ordinal_ranges = false;
    try std.testing.expect(manager.snapshotOrdinalCache() == null);
}

test "post-ingest trimming and snapshot ranges default on with independent overrides" {
    var manager = ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    try std.testing.expectEqual(dense_perf.enabledOverride("ANTFLY_EXPERIMENT_POST_INGEST_RECLAIM") orelse true, manager.post_ingest_reclaim);
    try std.testing.expectEqual(dense_perf.enabledOverride("ANTFLY_EXPERIMENT_SNAPSHOT_ORDINAL_RANGES") orelse true, manager.dense_snapshot_ordinal_ranges);
}

test "post-ingest trim honors a write completed during the last clock sample" {
    if (comptime builtin.os.tag == .freestanding) return error.SkipZigTest;
    const Clock = struct {
        manager: *ResourceManager,
        now_ns: u64 = 1,
        overlap: bool = true,

        fn now(context: ?*anyopaque, clock: std.Io.Clock) std.Io.Timestamp {
            std.debug.assert(clock == .awake);
            const self: *@This() = @ptrCast(@alignCast(context.?));
            const sample = self.now_ns;
            if (self.overlap) {
                self.overlap = false;
                self.now_ns += 3 * std.time.ns_per_s;
                var later = self.manager.beginForegroundWrite();
                later.release();
            }
            return .fromNanoseconds(sample);
        }
    };
    var manager = ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    var vtable = std.testing.io.vtable.*;
    vtable.now = Clock.now;
    var clock: Clock = .{ .manager = &manager };
    manager.quiet_window_io = .{ .vtable = &vtable, .userdata = &clock };
    manager.post_ingest_reclaim = true;
    var first = manager.beginForegroundWrite();
    first.release();
    try std.testing.expectEqual(ResourceManager.trim_idle_ns + foreground_write_maintenance_quiet_ns, manager.nextTrimDelayNs().?);
    manager.post_ingest_read_trim = true;
    manager.beginForegroundQuery();
    defer manager.finishForegroundQuery();
    _ = manager.trimDuringQueries();
    try std.testing.expectEqual(0, manager.read_trim_epoch);
    clock.now_ns += ResourceManager.trim_idle_ns + foreground_write_maintenance_quiet_ns;
    _ = manager.trimDuringQueries();
    try std.testing.expectEqual(manager.foreground_write_quiet_until_ns.load(.acquire), manager.read_trim_epoch);

    // A dense catch-up can rearm this same deadline. A host timestamp
    // would leave the supplied clock unable to reach the new epoch.
    manager.post_replay_reclaim = true;
    manager.noteDenseReplayAdvance(7, 7);
    try std.testing.expectEqual(clock.now_ns, manager.trimEpoch());
    try std.testing.expectEqual(ResourceManager.trim_idle_ns, manager.nextTrimDelayNs().?);
    clock.now_ns += ResourceManager.trim_idle_ns;
    _ = manager.trimDuringQueries();
    try std.testing.expectEqual(manager.trimEpoch(), manager.read_trim_epoch);
}

test "post-ingest trim stays deferred until the last foreground deadline is visible" {
    if (comptime builtin.os.tag == .freestanding) return error.SkipZigTest;
    const Clock = struct {
        manager: *ResourceManager,
        sample: bool = true,

        fn now(context: ?*anyopaque, clock: std.Io.Clock) std.Io.Timestamp {
            std.debug.assert(clock == .awake);
            const self: *@This() = @ptrCast(@alignCast(context.?));
            const ns = 4 * std.time.ns_per_s;
            // Schedule an idle poll as the last lease samples the clock.
            // The prior write is old enough that this would complete its
            // trim if the session count had already fallen to zero.
            if (self.sample) {
                self.sample = false;
                _ = self.manager.trimAfterIngestAt(ns);
            }
            return .fromNanoseconds(ns);
        }
    };
    var manager = ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    var vtable = std.testing.io.vtable.*;
    vtable.now = Clock.now;
    var clock: Clock = .{ .manager = &manager };
    manager.quiet_window_io = .{ .vtable = &vtable, .userdata = &clock };
    manager.post_ingest_reclaim = true;
    manager.foreground_write_quiet_until_ns.store(1, .release);

    manager.beginForegroundQuery();
    manager.beginForegroundQuery();
    manager.finishForegroundQuery();
    try std.testing.expect(clock.sample);
    manager.finishForegroundQuery();
    try std.testing.expect(!clock.sample);
    try std.testing.expectEqual(0, manager.trimmed_write_epoch.load(.acquire));

    manager.foreground_query_quiet_until_ns.store(0, .release);
    clock.sample = true;
    var first = manager.beginForegroundWrite();
    var second = manager.beginForegroundWrite();
    first.release();
    try std.testing.expect(clock.sample);
    second.release();
    try std.testing.expect(!clock.sample);
    try std.testing.expectEqual(0, manager.trimmed_write_epoch.load(.acquire));
    try std.testing.expectEqual(ResourceManager.trim_idle_ns + foreground_write_maintenance_quiet_ns, manager.nextTrimDelayNs().?);
}

test "post-ingest trim respects active leases and aggregate soft limits across owners" {
    const Owner = struct {
        manager: *ResourceManager,
        bytes: u64 = 0,
        pinned: bool = false,
        fn trim(raw: *anyopaque, target: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.pinned) return 0;
            const amount = @min(target, self.bytes);
            self.manager.observeUsage(.hbc_node_metadata_cache, &self.bytes, self.bytes - amount);
            return amount;
        }
    };
    var budgets = Options.defaultBudgets();
    const step = ResourceManager.trim_step_bytes;
    budgets[sliceIndex(.hbc_node_metadata_cache)] = .{ .soft_limit_bytes = step, .hard_limit_bytes = 4 * step };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(std.testing.allocator);
    var a = Owner{ .manager = &manager, .pinned = true };
    var b = Owner{ .manager = &manager };
    const key_a = try manager.registerReclaimer(.hbc_node_metadata_cache, &a, Owner.trim);
    defer manager.unregisterReclaimer(key_a);
    const key_b = try manager.registerReclaimer(.hbc_node_metadata_cache, &b, Owner.trim);
    defer manager.unregisterReclaimer(key_b);
    manager.observeUsage(.hbc_node_metadata_cache, &a.bytes, step);
    manager.observeUsage(.hbc_node_metadata_cache, &b.bytes, step + 11);
    try std.testing.expectEqual(0, manager.trimAfterIngestAt(std.math.maxInt(u64)));
    var writer = manager.beginForegroundWrite();
    var overlapping = manager.beginForegroundWrite();
    overlapping.release();
    try std.testing.expectEqual(ResourceManager.foreground_overlap | 1, manager.foreground_write_sessions.load(.acquire));
    try std.testing.expectEqual(0, manager.foreground_write_quiet_until_ns.load(.acquire));
    writer.release();
    const epoch = manager.foreground_write_quiet_until_ns.load(.acquire);
    var later = epoch + 3 * std.time.ns_per_s;
    manager.foreground_write_quiet_until_ns.store(1, .release);
    try std.testing.expectEqual(0, manager.trimAfterIngestAt(2));
    writer = manager.beginForegroundWrite();
    try std.testing.expectEqual(0, manager.trimAfterIngestAt(later));
    writer.release();
    manager.foreground_write_quiet_until_ns.store(1, .release);
    try std.testing.expectEqual(step, manager.trimAfterIngestAt(later));
    try std.testing.expectEqual(0, manager.trimAfterIngestAt(later));
    later += ResourceManager.trim_retry_ns;
    try std.testing.expectEqual(11, manager.trimAfterIngestAt(later));
    later += ResourceManager.trim_retry_ns;
    try std.testing.expectEqual(step, a.bytes);
    try std.testing.expectEqual(0, b.bytes);
    manager.observeUsage(.hbc_node_metadata_cache, &b.bytes, 17);
    try std.testing.expectEqual(0, manager.trimAfterIngestAt(later));
    manager.foreground_write_quiet_until_ns.store(2, .release);
    try std.testing.expectEqual(17, manager.trimAfterIngestAt(later));
    manager.observeUsage(.hbc_node_metadata_cache, &a.bytes, 0);
}

test "lifetime pressure monitoring runs with only leveled table retention enabled" {
    var manager = ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    manager.file_pressure = false;
    manager.lifetimes = .{};
    try std.testing.expect(!manager.monitorFilePressure());
    manager.lifetimes.retain_leveled_tables = true;
    try std.testing.expect(manager.monitorFilePressure());
}

test "post-ingest trim makes bounded progress through a steady stream of readers" {
    const Owner = struct {
        manager: *ResourceManager,
        bytes: u64 = 0,
        calls: usize = 0,
        refill: bool = false,
        fn unsafe(_: *anyopaque, _: u64) u64 {
            @panic("ordinary pressure callback during foreground queries");
        }
        fn cold(raw: *anyopaque, target: u64, _: ReadTrimPass) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            const amount = @min(target, self.bytes);
            self.manager.observeUsage(.lsm_block_table_cache, &self.bytes, self.bytes - amount);
            if (self.refill) self.manager.observeUsage(.lsm_block_table_cache, &self.bytes, self.bytes + amount);
            return amount;
        }
    };
    const step = ResourceManager.read_trim_step;
    const floor = step - step / 8;
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.lsm_block_table_cache)] = .{ .soft_limit_bytes = step, .hard_limit_bytes = 4 * step };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(std.testing.allocator);
    var owner = Owner{ .manager = &manager };
    const key = try manager.registerReclaimerWithOptions(.lsm_block_table_cache, &owner, Owner.unsafe, .{ .trim_during_reads = Owner.cold });
    defer manager.unregisterReclaimer(key);
    const unrelated = try manager.registerReclaimer(.lsm_block_table_cache, &owner, Owner.unsafe);
    defer manager.unregisterReclaimer(unrelated);
    manager.observeUsage(.lsm_block_table_cache, &owner.bytes, floor + step + 17);
    defer manager.observeUsage(.lsm_block_table_cache, &owner.bytes, 0);
    manager.post_ingest_reclaim = true;
    manager.post_ingest_read_trim = false;
    manager.beginForegroundQuery();
    defer manager.finishForegroundQuery();
    manager.foreground_write_quiet_until_ns.store(1, .release);
    try std.testing.expectEqual(0, manager.trimAfterIngestAt(std.math.maxInt(u64)));
    try std.testing.expectEqual(0, manager.trimDuringQueries());
    manager.post_ingest_read_trim = true;
    try std.testing.expectEqual(0, manager.trimDuringQueriesAt(2));
    var writer = manager.beginForegroundWrite();
    try std.testing.expectEqual(0, manager.trimDuringQueriesAt(std.math.maxInt(u64)));
    writer.release();
    manager.foreground_write_quiet_until_ns.store(2, .release);
    manager.beginLatencySensitiveDerivedReplay();
    try std.testing.expectEqual(0, manager.trimDuringQueriesAt(std.math.maxInt(u64)));
    manager.finishLatencySensitiveDerivedReplay();
    const now = ResourceManager.trim_idle_ns + 3;
    try std.testing.expectEqual(step, manager.trimDuringQueriesAt(now));
    try std.testing.expectEqual(0, manager.trimDuringQueriesAt(now));
    owner.refill = true;
    try std.testing.expectEqual(17, manager.trimDuringQueriesAt(now + ResourceManager.trim_retry_ns));
    try std.testing.expectEqual(0, manager.trimDuringQueriesAt(std.math.maxInt(u64)));
    try std.testing.expectEqual(0, manager.trimmed_write_epoch.load(.acquire));
    try std.testing.expectEqual(step + 17, manager.snapshot().read_trim_bytes);
    manager.foreground_write_quiet_until_ns.store(3, .release);
    owner.refill = false;
    try std.testing.expectEqual(17, manager.trimDuringQueriesAt(std.math.maxInt(u64)));
    try std.testing.expectEqual(floor, owner.bytes);

    // The process can be over its soft threshold while every cache and the
    // aggregate resource ledger are within budget. No extra foreground work.
    manager.memory.budget.soft_limit_bytes = 8 * step;
    manager.observeUsage(.lsm_block_table_cache, &owner.bytes, step);
    manager.trim_resume_ns.store(0, .release);
    const second = std.time.ns_per_s;
    try std.testing.expectEqual(0, manager.trimForAnonymousAt(10 * second, 7 * step));
    manager.beginLatencySensitiveDerivedReplay();
    try std.testing.expectEqual(0, manager.trimForAnonymousAt(11 * second, 9 * step));
    manager.finishLatencySensitiveDerivedReplay();
    try std.testing.expectEqual(step / 8, manager.trimForAnonymousAt(12 * second, 9 * step));
    manager.observeUsage(.lsm_block_table_cache, &owner.bytes, step);
    try std.testing.expectEqual(0, manager.trimForAnonymousAt(13 * second, 9 * step));
    try std.testing.expectEqual(0, manager.trimForAnonymousAt(14 * second, 7 * step));
    try std.testing.expectEqual(0, manager.trimForAnonymousAt(14 * second + 1, 9 * step));
    try std.testing.expectEqual(step / 8, manager.trimForAnonymousAt(15 * second, 9 * step));

    // File-only mode is independently gated. Moderate RSS can trigger
    // measured, incremental cache release only while the file cache stalls.
    manager.rss_trim = false;
    manager.file_pressure = true;
    manager.observeUsage(.lsm_block_table_cache, &owner.bytes, step);
    try std.testing.expectEqual(0, manager.trimForAnonymousAt(16 * second, 9 * step));
    manager.lifetimes.pressured.store(true, .monotonic);
    manager.beginLatencySensitiveDerivedReplay();
    try std.testing.expectEqual(0, manager.trimForAnonymousAt(17 * second, 8 * step));
    manager.finishLatencySensitiveDerivedReplay();
    try std.testing.expectEqual(step / 8, manager.trimForAnonymousAt(18 * second, 8 * step));
    manager.observeUsage(.lsm_block_table_cache, &owner.bytes, step);
    try std.testing.expectEqual(0, manager.trimForAnonymousAt(19 * second, 8 * step));
    manager.lifetimes.pressured.store(false, .monotonic);
    try std.testing.expectEqual(0, manager.trimForAnonymousAt(20 * second, 9 * step));
}

test "post-ingest trim makes bounded progress in successive pressure episodes without writes" {
    const Cache = @import("lsm_backend/cache.zig").Cache;
    const alloc = std.testing.allocator;
    const second = std.time.ns_per_s;
    const mib = 1024 * 1024;
    var manager = ResourceManager.init(.{ .memory_budget = .{ .soft_limit_bytes = mib } });
    defer manager.deinit(alloc);
    manager.rss_trim = true;
    var cache = Cache.init(alloc, mib);
    cache.attachResourceManager(&manager);
    defer cache.deinit();
    for (0..16) |i| {
        var block = try cache.putRunTableBlock("reopen", 1, 1, i, 4, try alloc.dupe(u8, "data"));
        block.release();
    }
    const initial = cache.currentBytes();
    manager.slices[sliceIndex(.lsm_block_table_cache)].budget.soft_limit_bytes = initial;
    try std.testing.expectEqual(0, manager.trimEpoch());
    try std.testing.expect(manager.trimForAnonymousAt(10 * second, 2 * mib) > 0);
    try std.testing.expect(cache.currentBytes() < initial);
    // Refill and re-touch every block. The same episode must not chase
    // them, but a new one must be able to establish its own cold cutoff.
    for (0..16) |i| {
        var block = cache.retainRunTableBlock("reopen", 1, 1, i, 4) orelse
            try cache.putRunTableBlock("reopen", 1, 1, i, 4, try alloc.dupe(u8, "data"));
        block.release();
    }
    try std.testing.expectEqual(initial, cache.currentBytes());
    try std.testing.expectEqual(0, manager.trimForAnonymousAt(11 * second, 2 * mib));
    try std.testing.expectEqual(0, manager.trimForAnonymousAt(12 * second, mib / 2));
    try std.testing.expect(manager.trimForAnonymousAt(13 * second, 2 * mib) > 0);
    try std.testing.expect(cache.currentBytes() < initial);
}

test "lifetime scratch idle drain leaves warm capacity and respects foreground leases" {
    const Owner = struct {
        manager: *ResourceManager,
        accounted: u64 = 0,
        fn trim(raw: *anyopaque, target: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.manager.observeUsage(.dense_search_working_set, &self.accounted, self.accounted - target);
            return target;
        }
    };
    const mib = 1024 * 1024;
    var manager = ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    manager.post_ingest_reclaim = true;
    manager.drain_idle_scratch = true;
    var owner = Owner{ .manager = &manager };
    const key = try manager.registerReclaimerWithOptions(.dense_search_working_set, &owner, Owner.trim, .{ .trim = Owner.trim });
    defer manager.unregisterReclaimer(key);
    manager.observeUsage(.dense_search_working_set, &owner.accounted, 5 * mib);
    defer manager.observeUsage(.dense_search_working_set, &owner.accounted, 0);
    manager.beginForegroundQuery();
    const busy = manager.trimAfterIdleForTest(1);
    manager.finishForegroundQuery();
    try std.testing.expectEqual(0, busy);
    // The fixture advances the idle clock, while foreground quiet time
    // normally uses the process clock.
    manager.foreground_query_quiet_until_ns.store(0, .release);
    try std.testing.expectEqual(3 * mib, manager.trimAfterIdleForTest(1));
    try std.testing.expectEqual(2 * mib, owner.accounted);
    manager.observeUsage(.dense_search_working_set, &owner.accounted, 4 * mib);
    try std.testing.expectEqual(0, manager.trimAfterIdleForTest(1));
    try std.testing.expectEqual(2 * mib, manager.trimAfterIdleForTest(2));
}

test "post-ingest trim wakes without LSM debt and yields between owner lock acquisitions" {
    const Owner = struct {
        manager: *ResourceManager,
        accounted: u64 = 0,
        calls: usize = 0,
        fn trim(raw: *anyopaque, target: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            self.manager.observeUsage(.dense_search_working_set, &self.accounted, self.accounted - target);
            var write = self.manager.beginForegroundWrite();
            write.release();
            return target;
        }
    };
    var manager = ResourceManager.init(.{ .memory_budget = .{ .soft_limit_bytes = 1, .hard_limit_bytes = ResourceManager.trim_step_bytes } });
    defer manager.deinit(std.testing.allocator);
    manager.post_ingest_reclaim = true;
    const chunk = ResourceManager.trim_chunk_bytes;
    var owner = Owner{ .manager = &manager };
    const key = try manager.registerReclaimer(.dense_search_working_set, &owner, Owner.trim);
    defer manager.unregisterReclaimer(key);
    manager.observeUsage(.dense_search_working_set, &owner.accounted, 3 * chunk);
    defer manager.observeUsage(.dense_search_working_set, &owner.accounted, 0);
    try std.testing.expectEqual(null, manager.nextTrimDelayNs());
    manager.foreground_write_quiet_until_ns.store(1, .release);
    const due = 1 + ResourceManager.trim_idle_ns;
    try std.testing.expectEqual(1, manager.nextTrimDelayNsAt(due - 1).?);
    try std.testing.expectEqual(0, manager.trimAfterIngestAt(due - 1));
    try std.testing.expectEqual(0, manager.nextTrimDelayNsAt(due).?);
    try std.testing.expectEqual(chunk, manager.trimAfterIngestAt(due));
    try std.testing.expectEqual(1, owner.calls);
    try std.testing.expect(manager.nextTrimDelayNsAt(due).? > 0);
    manager.post_ingest_reclaim = false;
    try std.testing.expectEqual(null, manager.nextTrimDelayNs());
}

test "post-ingest trim shares one cold block budget across idle and active serving after replay" {
    const Owner = struct {
        manager: *ResourceManager,
        bytes: u64 = 0,
        fn unsafe(_: *anyopaque, _: u64) u64 {
            @panic("cold eviction must protect the active working set");
        }
        fn cold(raw: *anyopaque, target: u64, _: ReadTrimPass) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.manager.observeUsage(.lsm_block_table_cache, &self.bytes, self.bytes - target);
            return target;
        }
    };
    const step = ResourceManager.read_trim_step;
    var manager = ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    manager.slices[sliceIndex(.lsm_block_table_cache)].budget.soft_limit_bytes = 16 * step;
    manager.post_ingest_reclaim = true;
    manager.post_replay_reclaim = true;
    manager.post_ingest_read_trim = true;
    var owner = Owner{ .manager = &manager };
    const key = try manager.registerReclaimerWithOptions(.lsm_block_table_cache, &owner, Owner.unsafe, .{ .trim_during_reads = Owner.cold });
    defer manager.unregisterReclaimer(key);
    manager.observeUsage(.lsm_block_table_cache, &owner.bytes, 16 * step);
    defer manager.observeUsage(.lsm_block_table_cache, &owner.bytes, 0);
    // Simulate replay completing inside the last write's quiet window.
    // Only the pending deadline matters, so leave enough room for slow CI.
    const deadline = manager.quietWindowNowNs() + 60 * std.time.ns_per_s;
    manager.foreground_write_quiet_until_ns.store(deadline, .release);
    manager.noteDenseReplayAdvance(14, 15);
    try std.testing.expectEqual(0, manager.replay_trim_epoch.load(.acquire));
    manager.noteDenseReplayAdvance(15, 15);
    try std.testing.expectEqual(deadline, manager.trimEpoch());
    try std.testing.expectEqual(deadline, manager.replay_trim_epoch.load(.acquire));
    const due = manager.trimEpoch() + ResourceManager.trim_idle_ns;
    // An actual new write still blocks the callback. Restore the
    // unblocked test clock before advancing the simulated idle time.
    manager.foreground_write_quiet_until_ns.store(deadline + 1, .release);
    try std.testing.expect(manager.trimBusy(deadline));
    manager.foreground_write_quiet_until_ns.store(0, .release);
    try std.testing.expectEqual(step, manager.trimAfterIngestAt(due));
    manager.observeUsage(.lsm_block_table_cache, &owner.bytes, 16 * step);
    manager.beginForegroundQuery();
    try std.testing.expectEqual(step, manager.trimDuringQueriesAt(due + ResourceManager.trim_retry_ns));
    manager.finishForegroundQuery();
    manager.foreground_query_quiet_until_ns.store(0, .release);
    try std.testing.expectEqual(0, manager.trimAfterIngestAt(due + 2 * ResourceManager.trim_retry_ns));
    try std.testing.expectEqual(15 * step, owner.bytes);
    try std.testing.expectEqual(null, manager.nextTrimDelayNs());
}

test "post-ingest trim rearms on dense convergence without manufacturing a write" {
    var manager = ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    manager.post_ingest_reclaim = true;
    manager.post_replay_reclaim = false;
    manager.foreground_write_quiet_until_ns.store(1, .release);
    manager.trimmed_write_epoch.store(1, .release);
    manager.noteDenseReplayAdvance(20, 20);
    try std.testing.expectEqual(null, manager.nextTrimDelayNs());
    manager.post_replay_reclaim = true;
    manager.noteDenseReplayAdvance(20, 21);
    try std.testing.expectEqual(null, manager.nextTrimDelayNs());
    manager.noteDenseReplayAdvance(21, 21);
    const epoch = manager.trimEpoch();
    try std.testing.expect(epoch > 1);
    try std.testing.expectEqual(1, manager.foreground_write_quiet_until_ns.load(.acquire));
    try std.testing.expect(manager.nextTrimDelayNs() != null);
    const due = epoch + ResourceManager.trim_idle_ns;
    _ = manager.trimAfterIngestAt(due - 1);
    try std.testing.expectEqual(1, manager.trimmed_write_epoch.load(.acquire));
    manager.beginForegroundQuery();
    _ = manager.trimAfterIngestAt(due);
    manager.finishForegroundQuery();
    try std.testing.expectEqual(1, manager.trimmed_write_epoch.load(.acquire));
    manager.foreground_query_quiet_until_ns.store(0, .release);
    manager.beginLatencySensitiveDerivedReplay();
    _ = manager.trimAfterIngestAt(due);
    try std.testing.expectEqual(1, manager.trimmed_write_epoch.load(.acquire));
    manager.finishLatencySensitiveDerivedReplay();
    _ = manager.trimAfterIngestAt(due);
    try std.testing.expectEqual(epoch, manager.trimmed_write_epoch.load(.acquire));
    try std.testing.expectEqual(null, manager.nextTrimDelayNs());
}

test "post-ingest trim shares a fixed budget across slices despite concurrent charges" {
    const Owner = struct {
        manager: *ResourceManager,
        slice: Slice,
        bytes: u64 = 0,
        released: u64 = 0,
        fn trim(raw: *anyopaque, target: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const amount = @min(target, self.bytes);
            self.released += amount;
            self.manager.observeUsage(self.slice, &self.bytes, self.bytes - amount);
            // A competing allocation replaces each released cache block.
            if (self.slice == .lsm_block_table_cache)
                self.manager.observeUsage(self.slice, &self.bytes, self.bytes + amount);
            return amount;
        }
    };
    const step = ResourceManager.trim_step_bytes;
    var manager = ResourceManager.init(.{ .memory_budget = .{ .soft_limit_bytes = 1, .hard_limit_bytes = 4 * step } });
    defer manager.deinit(std.testing.allocator);
    var scratch = Owner{ .manager = &manager, .slice = .dense_search_working_set };
    var cache = Owner{ .manager = &manager, .slice = .lsm_block_table_cache };
    const a = try manager.registerReclaimer(scratch.slice, &scratch, Owner.trim);
    defer manager.unregisterReclaimer(a);
    const b = try manager.registerReclaimer(cache.slice, &cache, Owner.trim);
    defer manager.unregisterReclaimer(b);
    manager.observeUsage(scratch.slice, &scratch.bytes, step / 4);
    defer manager.observeUsage(scratch.slice, &scratch.bytes, 0);
    manager.observeUsage(cache.slice, &cache.bytes, 2 * step);
    defer manager.observeUsage(cache.slice, &cache.bytes, 0);
    manager.foreground_write_quiet_until_ns.store(1, .release);
    try std.testing.expectEqual(step, manager.trimAfterIngestAt(std.math.maxInt(u64)));
    try std.testing.expectEqual(step / 4, scratch.released);
    try std.testing.expectEqual(3 * step / 4, cache.released);
}

test "post-ingest trim signals pressure relief only after a detached batch is freed" {
    var manager = ResourceManager.init(.{ .memory_budget = .{ .soft_limit_bytes = 1 } });
    defer manager.deinit(std.testing.allocator);
    const slice = Slice.hbc_node_metadata_cache;
    var cached: u64 = 0;
    var retired: u64 = 0;
    try manager.adjustUsage(slice, &cached, 100);
    defer manager.observeUsage(slice, &cached, 0);
    defer manager.observeUsage(slice, &retired, 0);
    const before = manager.admissionDecision(slice, 0);
    const events = manager.snapshot().memory.soft_limit_events;
    try std.testing.expect(manager.tryDetachUsage(slice, &cached, &retired, 60));
    try std.testing.expectEqual(before.change_epoch, manager.admissionDecision(slice, 0).change_epoch);
    try std.testing.expectEqual(events, manager.snapshot().memory.soft_limit_events);
    try std.testing.expectEqual(100, manager.sliceStats(slice).used_bytes);
    manager.observeUsage(slice, &retired, 0);
    try std.testing.expect(manager.admissionDecision(slice, 0).change_epoch != before.change_epoch);
    try std.testing.expectEqual(40, manager.sliceStats(slice).used_bytes);
}

test "post-ingest trim never grows a full observer ledger under the cache lock" {
    var manager = ResourceManager.init(.{ .memory_budget = .{ .soft_limit_bytes = 1 } });
    defer manager.deinit(std.testing.allocator);
    const slice = Slice.hbc_node_metadata_cache;
    var cached: u64 = 0;
    var retired: u64 = 0;
    try manager.adjustUsage(slice, &cached, 100);
    defer manager.observeUsage(slice, &cached, 0);
    defer manager.observeUsage(slice, &retired, 0);
    const owners = try std.testing.allocator.alloc(u64, manager.observer_identities.map.available);
    defer std.testing.allocator.free(owners);
    @memset(owners, 0);
    defer for (owners) |*owner| manager.observeUsage(slice, owner, 0);
    for (owners) |*owner| try manager.adjustUsage(slice, owner, 1);
    // A competing admission can use the last slot after the debt sample.
    try std.testing.expect(!manager.tryDetachUsage(slice, &cached, &retired, 60));
    try std.testing.expectEqual(100, cached);
    try std.testing.expectEqual(0, retired);
    // The next sample prepares room outside the reader fence.
    _ = manager.reclaimDebt(slice, 0, .{ .epoch = 1, .limit = 60 });
    try std.testing.expect(manager.tryDetachUsage(slice, &cached, &retired, 60));
    try std.testing.expectEqual(40, cached);
    try std.testing.expectEqual(60, retired);
}

test "post-ingest trim follows aggregate debt even below individual soft limits" {
    const Owner = struct {
        manager: *ResourceManager,
        accounted: u64 = 0,
        fn trim(raw: *anyopaque, target: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const released = @min(target, self.accounted);
            self.manager.observeUsage(.lsm_block_table_cache, &self.accounted, self.accounted - released);
            return released;
        }
    };
    var manager = ResourceManager.init(.{ .memory_budget = .{ .soft_limit_bytes = 100, .hard_limit_bytes = 150 } });
    defer manager.deinit(std.testing.allocator);
    var owner = Owner{ .manager = &manager };
    const key = try manager.registerReclaimer(.lsm_block_table_cache, &owner, Owner.trim);
    defer manager.unregisterReclaimer(key);
    manager.observeUsage(.lsm_block_table_cache, &owner.accounted, 80);
    var live = try manager.reserve(.dense_apply_working_set, 35);
    defer live.release();
    manager.foreground_write_quiet_until_ns.store(1, .release);
    manager.physical_maintenance_stopping.store(true, .release);
    try std.testing.expectEqual(0, manager.trimAfterIngestAt(std.math.maxInt(u64)));
    manager.physical_maintenance_stopping.store(false, .release);
    try std.testing.expectEqual(15, manager.trimAfterIngestAt(std.math.maxInt(u64)));
    try std.testing.expectEqual(65, owner.accounted);
    try std.testing.expectEqual(100, manager.snapshot().memory.used_bytes);
    manager.observeUsage(.lsm_block_table_cache, &owner.accounted, 0);
}

test "foreground admission reclaims cache bytes and retries atomically" {
    const ReclaimContext = struct {
        manager: *ResourceManager,
        accounted: u64,

        fn reclaim(raw: *anyopaque, target: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const released = @min(target, self.accounted);
            self.manager.observeUsage(.hbc_node_metadata_cache, &self.accounted, self.accounted - released);
            return released;
        }
    };

    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.hbc_node_metadata_cache)] = .{ .soft_limit_bytes = 80, .hard_limit_bytes = 100 };
    budgets[sliceIndex(.dense_apply_working_set)] = .{ .soft_limit_bytes = 80, .hard_limit_bytes = 100 };
    var manager = ResourceManager.init(.{
        .memory_budget = .{ .soft_limit_bytes = 90, .hard_limit_bytes = 100 },
        .budgets = budgets,
    });
    defer manager.deinit(std.testing.allocator);

    var context = ReclaimContext{ .manager = &manager, .accounted = 0 };
    manager.observeUsage(.hbc_node_metadata_cache, &context.accounted, 80);
    const identity = try manager.registerReclaimer(.hbc_node_metadata_cache, &context, ReclaimContext.reclaim);
    defer manager.unregisterReclaimer(identity);

    var foreground = try manager.reserve(.dense_apply_working_set, 30);
    defer foreground.release();
    try std.testing.expectEqual(@as(u64, 70), context.accounted);
    const stats = manager.snapshot();
    try std.testing.expectEqual(@as(u64, 100), stats.memory.used_bytes);
    try std.testing.expectEqual(@as(u64, 1), stats.reclaim_requests);
    try std.testing.expectEqual(@as(u64, 10), stats.reclaimed_bytes);
}

test "non-reclaiming reservation never invokes callbacks" {
    const ReclaimContext = struct {
        invoked: bool = false,

        fn reclaim(raw: *anyopaque, _: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.invoked = true;
            return 0;
        }
    };

    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.hbc_node_metadata_cache)] = .{ .hard_limit_bytes = 100 };
    budgets[sliceIndex(.shard_transition_working_set)] = .{ .hard_limit_bytes = 100 };
    var manager = ResourceManager.init(.{
        .memory_budget = .{ .hard_limit_bytes = 100 },
        .budgets = budgets,
    });
    defer manager.deinit(std.testing.allocator);

    var context = ReclaimContext{};
    var cache_bytes: u64 = 0;
    manager.observeUsage(.hbc_node_metadata_cache, &cache_bytes, 80);
    const identity = try manager.registerReclaimer(
        .hbc_node_metadata_cache,
        &context,
        ReclaimContext.reclaim,
    );
    defer manager.unregisterReclaimer(identity);

    try std.testing.expectError(
        error.ResourceBudgetExceeded,
        manager.reserveWithoutReclaim(.shard_transition_working_set, 30),
    );
    try std.testing.expect(!context.invoked);
}

test "dense search admission reclaims retained scratch from its own slice" {
    const ReclaimContext = struct {
        manager: *ResourceManager,
        accounted: u64,

        fn reclaim(raw: *anyopaque, target: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const released = @min(target, self.accounted);
            self.manager.observeUsage(.dense_search_working_set, &self.accounted, self.accounted - released);
            return released;
        }
    };

    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.dense_search_working_set)] = .{ .hard_limit_bytes = 100 };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(std.testing.allocator);
    var retained = ReclaimContext{ .manager = &manager, .accounted = 0 };
    manager.observeUsage(.dense_search_working_set, &retained.accounted, 80);
    const identity = try manager.registerReclaimer(.dense_search_working_set, &retained, ReclaimContext.reclaim);
    defer manager.unregisterReclaimer(identity);

    var active: u64 = 0;
    try manager.adjustUsage(.dense_search_working_set, &active, 30);
    try std.testing.expectEqual(@as(u64, 70), retained.accounted);
    try std.testing.expectEqual(@as(u64, 30), active);
    try std.testing.expectEqual(@as(u64, 100), manager.sliceStats(.dense_search_working_set).used_bytes);
}

test "source vector payloads admission redistributes idle scratch shares" {
    const Owner = struct {
        manager: *ResourceManager,
        bytes: u64 = 0,
        calls: usize = 0,

        fn reclaim(raw: *anyopaque, target: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            const released = @min(target, self.bytes);
            self.manager.observeUsage(.dense_search_working_set, &self.bytes, self.bytes - released);
            return released;
        }
    };
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.dense_search_working_set)] = .{ .hard_limit_bytes = 100 };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(std.testing.allocator);
    var retained = Owner{ .manager = &manager };
    var empty = Owner{ .manager = &manager };
    // Observation can report grown query workspaces above their slice limit.
    // The first owner can release all of it; the second owns no idle memory.
    manager.observeUsage(.dense_search_working_set, &retained.bytes, 120);
    defer manager.observeUsage(.dense_search_working_set, &retained.bytes, 0);
    const first = try manager.registerReclaimer(.dense_search_working_set, &retained, Owner.reclaim);
    defer manager.unregisterReclaimer(first);
    const second = try manager.registerReclaimer(.dense_search_working_set, &empty, Owner.reclaim);
    defer manager.unregisterReclaimer(second);
    var active: u64 = 0;
    defer manager.observeUsage(.dense_search_working_set, &active, 0);
    try manager.adjustUsage(.dense_search_working_set, &active, 20);
    try std.testing.expectEqual(@as(u64, 80), retained.bytes);
    try std.testing.expectEqual(@as(u64, 20), active);
    try std.testing.expectEqual(@as(u64, 100), manager.sliceStats(.dense_search_working_set).used_bytes);
    try std.testing.expectEqual(@as(usize, 2), retained.calls);
}

test "HBC admission reclaims retained metadata from its own slice" {
    const ReclaimContext = struct {
        manager: *ResourceManager,
        accounted: u64,

        fn reclaim(raw: *anyopaque, target: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const released = @min(target, self.accounted);
            self.manager.observeUsage(.hbc_node_metadata_cache, &self.accounted, self.accounted - released);
            return released;
        }
    };

    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.hbc_node_metadata_cache)] = .{ .hard_limit_bytes = 100 };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(std.testing.allocator);
    var retained = ReclaimContext{ .manager = &manager, .accounted = 0 };
    manager.observeUsage(.hbc_node_metadata_cache, &retained.accounted, 80);
    const identity = try manager.registerReclaimer(.hbc_node_metadata_cache, &retained, ReclaimContext.reclaim);
    defer manager.unregisterReclaimer(identity);

    var active: u64 = 0;
    try manager.adjustUsage(.hbc_node_metadata_cache, &active, 30);
    try std.testing.expectEqual(@as(u64, 70), retained.accounted);
    try std.testing.expectEqual(@as(u64, 30), active);
    try std.testing.expectEqual(@as(u64, 100), manager.sliceStats(.hbc_node_metadata_cache).used_bytes);
}

test "resource manager atomically transfers retained observer ownership" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.hbc_node_metadata_cache)] = .{ .hard_limit_bytes = 80 };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(std.testing.allocator);

    var reservation: u64 = 0;
    var directory: u64 = 0;
    try manager.adjustUsage(.hbc_node_metadata_cache, &reservation, 80);
    try manager.transferUsage(
        .hbc_node_metadata_cache,
        &reservation,
        0,
        &directory,
        60,
    );

    const stats = manager.sliceStats(.hbc_node_metadata_cache);
    try std.testing.expectEqual(@as(u64, 0), reservation);
    try std.testing.expectEqual(@as(u64, 60), directory);
    try std.testing.expectEqual(@as(u64, 60), stats.used_bytes);
    try std.testing.expectEqual(@as(u64, 80), stats.peak_bytes);
    try std.testing.expectEqual(@as(u64, 0), stats.hard_limit_rejections);
    manager.observeUsage(.hbc_node_metadata_cache, &directory, 0);
}

test "resource manager apportions reclaim across weighted cache owners" {
    const ReclaimContext = struct {
        manager: *ResourceManager,
        accounted: u64,
        requested: u64 = 0,

        fn reclaim(raw: *anyopaque, target: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.requested = target;
            const released = @min(target, self.accounted);
            self.manager.observeUsage(.hbc_node_metadata_cache, &self.accounted, self.accounted - released);
            return released;
        }
    };

    var manager = ResourceManager.init(.{ .memory_budget = .{ .hard_limit_bytes = 300 } });
    defer manager.deinit(std.testing.allocator);
    var first = ReclaimContext{ .manager = &manager, .accounted = 0 };
    var second = ReclaimContext{ .manager = &manager, .accounted = 0 };
    manager.observeUsage(.hbc_node_metadata_cache, &first.accounted, 75);
    manager.observeUsage(.hbc_node_metadata_cache, &second.accounted, 225);
    const first_id = try manager.registerReclaimerWithOptions(.hbc_node_metadata_cache, &first, ReclaimContext.reclaim, .{ .weight = 1 });
    defer manager.unregisterReclaimer(first_id);
    const second_id = try manager.registerReclaimerWithOptions(.hbc_node_metadata_cache, &second, ReclaimContext.reclaim, .{ .weight = 3 });
    defer manager.unregisterReclaimer(second_id);

    try std.testing.expectEqual(@as(u64, 120), manager.reclaimForAllocation(.dense_apply_working_set, 120));
    try std.testing.expectEqual(@as(u64, 30), first.requested);
    try std.testing.expectEqual(@as(u64, 90), second.requested);
}

test "resource manager invokes reclaimers without holding registry mutex" {
    const PassiveContext = struct {
        calls: u64 = 0,

        fn reclaim(raw: *anyopaque, target: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return target;
        }
    };
    const RetiringContext = struct {
        manager: *ResourceManager,
        accounted: u64 = 0,
        retire_identity: u64 = 0,
        calls: u64 = 0,

        fn reclaim(raw: *anyopaque, target: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            self.manager.unregisterReclaimer(self.retire_identity);
            const released = @min(target, self.accounted);
            self.manager.observeUsage(.hbc_node_metadata_cache, &self.accounted, self.accounted - released);
            return released;
        }
    };

    var manager = ResourceManager.init(.{ .memory_budget = .{ .hard_limit_bytes = 100 } });
    defer manager.deinit(std.testing.allocator);
    var retiring = RetiringContext{ .manager = &manager };
    var passive = PassiveContext{};
    const retiring_id = try manager.registerReclaimer(.hbc_node_metadata_cache, &retiring, RetiringContext.reclaim);
    defer manager.unregisterReclaimer(retiring_id);
    retiring.retire_identity = try manager.registerReclaimer(.hbc_node_metadata_cache, &passive, PassiveContext.reclaim);

    manager.observeUsage(.hbc_node_metadata_cache, &retiring.accounted, 100);
    // The second bounded pass can revisit the surviving owner, but never
    // invokes the registry slot retired by its first callback.
    try std.testing.expectEqual(@as(u64, 10), manager.reclaimForAllocation(.dense_apply_working_set, 10));
    try std.testing.expectEqual(@as(u64, 2), retiring.calls);
    try std.testing.expectEqual(@as(u64, 0), passive.calls);
}

test "resource manager grows reclaimer registry beyond 128 owners" {
    const owner_count = 257;
    const PassiveContext = struct {
        calls: u64 = 0,

        fn reclaim(raw: *anyopaque, _: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return 0;
        }
    };

    var manager = ResourceManager.init(.{ .memory_budget = .{ .hard_limit_bytes = 100 } });
    defer manager.deinit(std.testing.allocator);
    var contexts = @as([owner_count]PassiveContext, @splat(.{}));
    var identities: [owner_count]u64 = undefined;
    for (&contexts, 0..) |*context, index| {
        identities[index] = try manager.registerReclaimer(
            .hbc_node_metadata_cache,
            context,
            PassiveContext.reclaim,
        );
    }
    defer for (identities) |identity| manager.unregisterReclaimer(identity);

    var accounted: u64 = 0;
    manager.observeUsage(.hbc_node_metadata_cache, &accounted, 100);
    try std.testing.expectEqual(@as(u64, 0), manager.reclaimForAllocation(.dense_apply_working_set, 1));
    var calls: u64 = 0;
    for (contexts) |context| calls += context.calls;
    try std.testing.expectEqual(@as(u64, owner_count), calls);
}

test "classified batch chooses foreground requester when cache slice is first" {
    const ReclaimContext = struct {
        manager: *ResourceManager,
        accounted: u64,

        fn reclaim(raw: *anyopaque, target: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const released = @min(target, self.accounted);
            self.manager.observeUsage(.hbc_node_metadata_cache, &self.accounted, self.accounted - released);
            return released;
        }
    };

    var manager = ResourceManager.init(.{
        .memory_budget = .{ .soft_limit_bytes = 90, .hard_limit_bytes = 100 },
    });
    defer manager.deinit(std.testing.allocator);

    var context = ReclaimContext{ .manager = &manager, .accounted = 0 };
    manager.observeUsage(.hbc_node_metadata_cache, &context.accounted, 80);
    const identity = try manager.registerReclaimer(.hbc_node_metadata_cache, &context, ReclaimContext.reclaim);
    defer manager.unregisterReclaimer(identity);

    var foreground = try manager.reserveBatchClassified(&.{
        .{ .slice = .hbc_node_metadata_cache, .bytes = 1 },
        .{ .slice = .dense_apply_working_set, .bytes = 29 },
    });
    defer foreground.release();
    try std.testing.expectEqual(@as(u64, 70), context.accounted);
    try std.testing.expectEqual(@as(u64, 100), manager.snapshot().memory.used_bytes);
}

test "resource manager adjusts tracked usage" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.text_merge_buffers)] = .{
        .soft_limit_bytes = 10,
        .hard_limit_bytes = 20,
    };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    var current: u64 = 0;

    try manager.adjustUsage(.text_merge_buffers, &current, 12);
    var stats = manager.snapshot();
    try std.testing.expectEqual(@as(u64, 12), current);
    try std.testing.expectEqual(@as(u64, 12), stats.slices[sliceIndex(.text_merge_buffers)].used_bytes);
    try std.testing.expectEqual(@as(u64, 1), stats.slices[sliceIndex(.text_merge_buffers)].soft_limit_events);
    try std.testing.expectEqual(Pressure.soft, stats.slices[sliceIndex(.text_merge_buffers)].pressure);
    try std.testing.expectEqual(PressureAction.defer_background_work, stats.slices[sliceIndex(.text_merge_buffers)].soft_action);
    try std.testing.expectEqual(PressureAction.reject_work, stats.slices[sliceIndex(.text_merge_buffers)].hard_action);

    try std.testing.expectError(error.ResourceBudgetExceeded, manager.adjustUsage(.text_merge_buffers, &current, 21));
    stats = manager.snapshot();
    try std.testing.expectEqual(@as(u64, 12), current);
    try std.testing.expectEqual(@as(u64, 12), stats.slices[sliceIndex(.text_merge_buffers)].used_bytes);
    try std.testing.expectEqual(@as(u64, 1), stats.slices[sliceIndex(.text_merge_buffers)].hard_limit_rejections);

    try manager.adjustUsage(.text_merge_buffers, &current, 4);
    stats = manager.snapshot();
    try std.testing.expectEqual(@as(u64, 4), current);
    try std.testing.expectEqual(@as(u64, 4), stats.slices[sliceIndex(.text_merge_buffers)].used_bytes);
}

test "resource manager observes over-budget external usage" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.lsm_block_table_cache)] = .{
        .soft_limit_bytes = 10,
        .hard_limit_bytes = 20,
    };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    var current: u64 = 0;

    manager.observeUsage(.lsm_block_table_cache, &current, 25);
    var stats = manager.snapshot();
    try std.testing.expectEqual(@as(u64, 25), current);
    try std.testing.expectEqual(@as(u64, 25), stats.slices[sliceIndex(.lsm_block_table_cache)].used_bytes);
    try std.testing.expectEqual(@as(u64, 1), stats.slices[sliceIndex(.lsm_block_table_cache)].soft_limit_events);
    try std.testing.expectEqual(@as(u64, 1), stats.slices[sliceIndex(.lsm_block_table_cache)].hard_limit_rejections);
    try std.testing.expectEqual(Pressure.hard, stats.slices[sliceIndex(.lsm_block_table_cache)].pressure);
    try std.testing.expectEqual(PressureAction.shrink_cache, stats.slices[sliceIndex(.lsm_block_table_cache)].hard_action);

    manager.observeUsage(.lsm_block_table_cache, &current, 5);
    stats = manager.snapshot();
    try std.testing.expectEqual(@as(u64, 5), current);
    try std.testing.expectEqual(@as(u64, 5), stats.slices[sliceIndex(.lsm_block_table_cache)].used_bytes);
    try std.testing.expectEqual(Pressure.normal, stats.slices[sliceIndex(.lsm_block_table_cache)].pressure);
}

test "identity-aware cache admission rejects growth and always permits shrink" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.inference_tokenizer_cache)] = .{
        .soft_limit_bytes = 10,
        .hard_limit_bytes = 20,
    };
    var manager = ResourceManager.init(.{
        .memory_budget = .{ .hard_limit_bytes = 24 },
        .budgets = budgets,
        .identity_allocator = std.testing.allocator,
    });
    defer manager.deinit(std.testing.allocator);

    try std.testing.expect(manager.tryAdjustUsageIdentity(
        .inference_tokenizer_cache,
        41,
        0,
        18,
    ));
    try std.testing.expect(!manager.tryAdjustUsageIdentity(
        .inference_tokenizer_cache,
        41,
        18,
        21,
    ));
    try std.testing.expectEqual(
        @as(u64, 18),
        manager.sliceStats(.inference_tokenizer_cache).used_bytes,
    );
    try std.testing.expect(!manager.tryAdjustUsageIdentity(
        .inference_tokenizer_cache,
        42,
        0,
        7,
    ));
    try std.testing.expect(manager.tryAdjustUsageIdentity(
        .inference_tokenizer_cache,
        42,
        0,
        0,
    ));

    // Simulate an allocation that was observed after an operator tightened a
    // limit. Admission must still allow the owner to converge to zero.
    try std.testing.expect(manager.tryObserveUsageIdentity(
        .inference_tokenizer_cache,
        41,
        18,
        30,
    ));
    try std.testing.expect(manager.tryAdjustUsageIdentity(
        .inference_tokenizer_cache,
        41,
        30,
        12,
    ));
    try std.testing.expect(manager.tryAdjustUsageIdentity(
        .inference_tokenizer_cache,
        41,
        12,
        0,
    ));
    try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.used_bytes);
}

test "resource manager evaluates projected admission with configured action" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.lsm_in_memory_state)] = .{
        .soft_limit_bytes = 10,
        .hard_limit_bytes = 20,
    };
    var policies = Options.defaultPolicies();
    policies[sliceIndex(.lsm_in_memory_state)] = .{
        .soft_action = .report,
        .hard_action = .reject_work,
    };
    var manager = ResourceManager.init(.{ .budgets = budgets, .policies = policies });
    var current: u64 = 0;

    manager.observeUsage(.lsm_in_memory_state, &current, 12);
    const current_decision = manager.pressureDecision(.lsm_in_memory_state);
    try std.testing.expectEqual(Pressure.soft, current_decision.pressure);
    try std.testing.expectEqual(PressureAction.report, current_decision.action);

    const projected = manager.admissionDecision(.lsm_in_memory_state, 9);
    try std.testing.expectEqual(@as(u64, 21), projected.used_bytes);
    try std.testing.expectEqual(Pressure.hard, projected.pressure);
    try std.testing.expectEqual(PressureAction.reject_work, projected.action);
    try std.testing.expect(projected.change_epoch >= current_decision.change_epoch);
}

test "resource manager bounds soft write throttling without waiting for compaction publication" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.lsm_in_memory_state)] = .{
        .soft_limit_bytes = 10,
        .hard_limit_bytes = 20,
    };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    var current: u64 = 0;
    manager.observeUsage(.lsm_in_memory_state, &current, 12);

    const started_ns = platform_time.monotonicNs();
    try manager.awaitAdmission(.lsm_in_memory_state, 0);
    const elapsed_ns = platform_time.monotonicNs() - started_ns;
    try std.testing.expect(elapsed_ns < std.time.ns_per_s);
    try std.testing.expectEqual(Pressure.soft, manager.sliceStats(.lsm_in_memory_state).pressure);
}

test "resource manager rejects an impossible projected admission without waiting" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.lsm_in_memory_state)] = .{
        .soft_limit_bytes = 10,
        .hard_limit_bytes = 20,
    };
    var manager = ResourceManager.init(.{ .budgets = budgets });

    try std.testing.expectError(
        error.ResourceBudgetExceeded,
        manager.awaitAdmission(.lsm_in_memory_state, 21),
    );
}

test "budgeted allocator admits before allocation and releases exact live bytes" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.shard_transition_working_set)] = .{
        .soft_limit_bytes = 8,
        .hard_limit_bytes = 16,
    };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    var budgeted = BudgetedAllocator.init(
        &manager,
        .shard_transition_working_set,
        std.testing.allocator,
        2,
    );
    defer budgeted.deinit();
    const alloc = budgeted.allocator();

    const first = try alloc.alloc(u8, 12);
    try std.testing.expectEqual(@as(u64, 12), manager.sliceStats(.shard_transition_working_set).used_bytes);
    const oversized = try alloc.alloc(u8, 12);
    try std.testing.expectEqual(@as(u64, 24), manager.sliceStats(.shard_transition_working_set).used_bytes);
    try std.testing.expectEqual(@as(u64, 0), budgeted.denialGeneration());
    try std.testing.expectError(error.OutOfMemory, alloc.alloc(u8, 9));
    try std.testing.expect(budgeted.denied());
    try std.testing.expectEqual(@as(u64, 1), budgeted.denialGeneration());
    try std.testing.expectError(error.OutOfMemory, alloc.alloc(u8, 9));
    try std.testing.expectEqual(@as(u64, 2), budgeted.denialGeneration());
    try std.testing.expectEqual(@as(u64, 24), manager.sliceStats(.shard_transition_working_set).used_bytes);

    alloc.free(oversized);
    alloc.free(first);
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.shard_transition_working_set).used_bytes);
    const recovered = try alloc.alloc(u8, 8);
    defer alloc.free(recovered);
    try std.testing.expect(budgeted.denied());
    try std.testing.expectEqual(@as(u64, 2), budgeted.denialGeneration());
}

test "budgeted allocator reclamation is opt in and retries without raising limits" {
    const Cache = struct {
        retained: Reservation,
        calls: usize = 0,

        fn reclaim(raw: *anyopaque, target: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            const bytes = @min(target, self.retained.bytes);
            self.retained.shrink(bytes);
            return bytes;
        }
    };
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.document_extraction_working_set)] = .{ .hard_limit_bytes = 64 };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(std.testing.allocator);
    var cache = Cache{ .retained = try manager.reserve(.document_extraction_working_set, 48) };
    defer cache.retained.release();
    const identity = try manager.registerReclaimer(.document_extraction_working_set, &cache, Cache.reclaim);
    defer manager.unregisterReclaimer(identity);

    var ordinary = BudgetedAllocator.init(&manager, .document_extraction_working_set, std.testing.allocator, 1);
    defer ordinary.deinit();
    try std.testing.expectError(error.OutOfMemory, ordinary.allocator().alloc(u8, 32));
    try std.testing.expectEqual(@as(usize, 0), cache.calls);
    try std.testing.expectEqual(@as(u64, 48), cache.retained.bytes);

    var required = BudgetedAllocator.initReclaiming(&manager, .document_extraction_working_set, std.testing.allocator, 1);
    defer required.deinit();
    const bytes = try required.allocator().alloc(u8, 32);
    defer required.allocator().free(bytes);
    try std.testing.expectEqual(@as(usize, 1), cache.calls);
    try std.testing.expectEqual(@as(u64, 32), cache.retained.bytes);
    try std.testing.expectEqual(@as(u64, 64), manager.sliceStats(.document_extraction_working_set).used_bytes);
    try std.testing.expectEqual(@as(u64, 0), required.denialGeneration());

    // Even evicting all remaining optional bytes cannot admit this request.
    // The allocator retries once, retains its original live allocation, and
    // never increases the configured hard limit or loops over reclaimers.
    try std.testing.expectError(error.OutOfMemory, required.allocator().alloc(u8, 33));
    try std.testing.expectEqual(@as(usize, 2), cache.calls);
    try std.testing.expectEqual(@as(u64, 0), cache.retained.bytes);
    try std.testing.expectEqual(@as(u64, 32), required.live_bytes);
    try std.testing.expectEqual(@as(u64, 32), manager.sliceStats(.document_extraction_working_set).used_bytes);
    try std.testing.expectEqual(@as(u64, 1), required.denialGeneration());
}

test "budgeted allocator reclaim denial does not retry a busy cache" {
    const Cache = struct {
        calls: usize = 0,

        fn reclaim(raw: *anyopaque, _: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return 0;
        }
    };
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.document_extraction_working_set)] = .{ .hard_limit_bytes = 64 };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(std.testing.allocator);
    var retained = try manager.reserve(.document_extraction_working_set, 48);
    defer retained.release();
    var cache: Cache = .{};
    const identity = try manager.registerReclaimer(.document_extraction_working_set, &cache, Cache.reclaim);
    defer manager.unregisterReclaimer(identity);
    var required = BudgetedAllocator.initReclaiming(&manager, .document_extraction_working_set, std.testing.allocator, 1);
    defer required.deinit();
    try std.testing.expectError(error.OutOfMemory, required.allocator().alloc(u8, 32));
    try std.testing.expectEqual(@as(usize, 1), cache.calls);
    try std.testing.expectEqual(@as(u64, 1), required.denialGeneration());
    try std.testing.expectEqual(@as(u64, 0), required.live_bytes);
    try std.testing.expectEqual(@as(u64, 48), retained.bytes);
}

test "budgeted allocator reclaims aggregate cache before denying growth" {
    const ReclaimContext = struct {
        manager: *ResourceManager,
        accounted: u64,

        fn reclaim(raw: *anyopaque, target: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const released = @min(target, self.accounted);
            self.manager.observeUsage(.hbc_node_metadata_cache, &self.accounted, self.accounted - released);
            return released;
        }
    };

    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.hbc_node_metadata_cache)] = .{ .soft_limit_bytes = 80, .hard_limit_bytes = 100 };
    budgets[sliceIndex(.dense_vector_block_build_working_set)] = .{ .soft_limit_bytes = 80, .hard_limit_bytes = 100 };
    var manager = ResourceManager.init(.{
        .memory_budget = .{ .soft_limit_bytes = 90, .hard_limit_bytes = 100 },
        .budgets = budgets,
    });
    defer manager.deinit(std.testing.allocator);

    var context = ReclaimContext{ .manager = &manager, .accounted = 0 };
    manager.observeUsage(.hbc_node_metadata_cache, &context.accounted, 80);
    const identity = try manager.registerReclaimer(.hbc_node_metadata_cache, &context, ReclaimContext.reclaim);
    defer manager.unregisterReclaimer(identity);

    var budgeted = BudgetedAllocator.initReclaiming(
        &manager,
        .dense_vector_block_build_working_set,
        std.testing.allocator,
        1,
    );
    defer budgeted.deinit();
    const bytes = try budgeted.allocator().alloc(u8, 30);
    defer budgeted.allocator().free(bytes);

    try std.testing.expectEqual(@as(u64, 70), context.accounted);
    try std.testing.expectEqual(@as(u64, 30), budgeted.live_bytes);
    const stats = manager.snapshot();
    try std.testing.expectEqual(@as(u64, 100), stats.memory.used_bytes);
    try std.testing.expectEqual(@as(u64, 1), stats.reclaim_requests);
    try std.testing.expectEqual(@as(u64, 10), stats.reclaimed_bytes);
}

test "budgeted allocator retains both scratch and pinned credit floors" {
    var manager = ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    var pinned = try manager.reserve(.dense_source_payload_state, 32);
    defer pinned.release();
    var budget = BudgetedAllocator.init(&manager, .dense_source_payload_state, std.testing.allocator, 1);
    defer budget.deinit();
    try budget.adoptPinnedReservationCredit(&pinned, 32);
    const bytes = try budget.allocator().alloc(u8, 8);
    const scratch = try budget.reserveScratch(64);
    _ = budget.releaseUnusedCredit();
    try std.testing.expectEqual(@as(u64, 72), budget.reservation.bytes);
    budget.allocator().free(bytes);
    try std.testing.expectEqual(@as(u64, 72), budget.reservation.bytes);
    scratch.release();
    try std.testing.expectEqual(@as(u64, 32), budget.reservation.bytes);
    try std.testing.expectEqual(@as(u64, 0), budget.releaseUnusedCredit());
}

test "budgeted allocator allows concurrent operations within the shared hard limit" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.shard_transition_working_set)] = .{
        .soft_limit_bytes = 12,
        .hard_limit_bytes = 32,
    };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    var first = BudgetedAllocator.init(&manager, .shard_transition_working_set, std.testing.allocator, 2);
    defer first.deinit();
    var second = BudgetedAllocator.init(&manager, .shard_transition_working_set, std.testing.allocator, 2);
    defer second.deinit();

    const first_bytes = try first.allocator().alloc(u8, 16);
    defer first.allocator().free(first_bytes);
    const second_bytes = try second.allocator().alloc(u8, 16);
    defer second.allocator().free(second_bytes);
    try std.testing.expectEqual(@as(u64, 32), manager.sliceStats(.shard_transition_working_set).used_bytes);
    try std.testing.expectError(error.OutOfMemory, second.allocator().alloc(u8, 1));
}

test "budgeted allocator amortizes manager reservations and releases idle credit" {
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.shard_transition_working_set)] = .{
        .soft_limit_bytes = 64 * 1024 * 1024,
        .hard_limit_bytes = 128 * 1024 * 1024,
    };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    var budgeted = BudgetedAllocator.init(
        &manager,
        .shard_transition_working_set,
        std.testing.allocator,
        1,
    );
    defer budgeted.deinit();
    const alloc = budgeted.allocator();

    const first = try alloc.alloc(u8, 1);
    const reserved = manager.sliceStats(.shard_transition_working_set).used_bytes;
    try std.testing.expectEqual(@as(u64, 1024 * 1024), reserved);
    const second = try alloc.alloc(u8, 4096);
    try std.testing.expectEqual(reserved, manager.sliceStats(.shard_transition_working_set).used_bytes);

    alloc.free(first);
    try std.testing.expectEqual(reserved, manager.sliceStats(.shard_transition_working_set).used_bytes);
    try std.testing.expectEqual(reserved - second.len, budgeted.releaseUnusedCredit());
    try std.testing.expectEqual(@as(u64, second.len), manager.sliceStats(.shard_transition_working_set).used_bytes);
    try std.testing.expectEqual(@as(u64, 0), budgeted.releaseUnusedCredit());
    alloc.free(second);
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.shard_transition_working_set).used_bytes);
}

test "resource manager records index repair activation pause separately from cleanup" {
    var manager = ResourceManager.init(.{});
    manager.recordIndexRepairActivation(20 * std.time.ns_per_ms, 25 * std.time.ns_per_ms);
    manager.recordIndexRepairActivation(30 * std.time.ns_per_ms, 25 * std.time.ns_per_ms);

    const stats = manager.indexRepairActivationStats();
    try std.testing.expectEqual(@as(u64, 2), stats.attempts);
    try std.testing.expectEqual(@as(u64, 1), stats.overruns);
    try std.testing.expectEqual(@as(u64, 30 * std.time.ns_per_ms), stats.last_pause_ns);
    try std.testing.expectEqual(@as(u64, 30 * std.time.ns_per_ms), stats.max_pause_ns);
    try std.testing.expectEqual(@as(u64, 25 * std.time.ns_per_ms), stats.last_budget_ns);
}

const test_owner_a: ReplayOwnerId = 0x1001;
const test_owner_b: ReplayOwnerId = 0x2002;

test "resource manager escalates replay-document-not-visible only after bounded retries on one window" {
    var manager = ResourceManager.init(.{});

    var attempt: u64 = 0;
    while (attempt < replay_document_not_visible_default_max_retries) : (attempt += 1) {
        try std.testing.expect(!manager.shouldEscalateReplayDocumentNotVisible(test_owner_a, "full_text_index_v0", 7));
    }
    // One more consecutive failure on the SAME (owner, index, sequence)
    // window finally escalates -- this is the bounded backstop for issue
    // #938's whole class of bug: a document that will never gain visible
    // content must not wedge the replay worker (and anything waiting for
    // it to drain, like Lite's run_until_idle()) forever.
    try std.testing.expect(manager.shouldEscalateReplayDocumentNotVisible(test_owner_a, "full_text_index_v0", 7));

    // A different sequence is a different window: it starts back at zero.
    try std.testing.expect(!manager.shouldEscalateReplayDocumentNotVisible(test_owner_a, "full_text_index_v0", 8));

    // A different index on the same owner is tracked independently too.
    try std.testing.expect(!manager.shouldEscalateReplayDocumentNotVisible(test_owner_a, "other_index", 7));
}

test "resource manager clears replay-document-not-visible escalation once a window succeeds" {
    var manager = ResourceManager.init(.{});

    var attempt: u64 = 0;
    while (attempt <= replay_document_not_visible_default_max_retries) : (attempt += 1) {
        _ = manager.shouldEscalateReplayDocumentNotVisible(test_owner_a, "full_text_index_v0", 7);
    }
    manager.clearReplayDocumentNotVisibleEscalation(test_owner_a, "full_text_index_v0", 7);

    // A later stall that happens to land on the same window starts counting
    // from zero again instead of escalating immediately.
    try std.testing.expect(!manager.shouldEscalateReplayDocumentNotVisible(test_owner_a, "full_text_index_v0", 7));
}

test "resource manager tracks replay-document-not-visible escalation independently per index" {
    var manager = ResourceManager.init(.{});

    // Drive two different indexes' windows (same owner) in lockstep.
    // Per-index tracking means interleaving one index's failures must not
    // reset or otherwise perturb the other's count.
    var attempt: u64 = 0;
    while (attempt < replay_document_not_visible_default_max_retries) : (attempt += 1) {
        try std.testing.expect(!manager.shouldEscalateReplayDocumentNotVisible(test_owner_a, "index_a", 1));
        try std.testing.expect(!manager.shouldEscalateReplayDocumentNotVisible(test_owner_a, "index_b", 1));
    }
    // Both failed exactly as many times, so both cross their threshold on
    // the same next attempt -- neither is ahead of or behind the other.
    try std.testing.expect(manager.shouldEscalateReplayDocumentNotVisible(test_owner_a, "index_a", 1));
    try std.testing.expect(manager.shouldEscalateReplayDocumentNotVisible(test_owner_a, "index_b", 1));
}

// PR #957 review on the #938 escalation commit: two storage owners
// (table/shard replicas) commonly have same-named indexes -- the default
// `full_text_index_v0` is the common case -- and this ResourceManager is
// shared process-wide across every owner. Keying the tracker by index name
// alone let two such owners alternately reset each other's count (neither
// ever escalated) or, when their sequences happened to coincide, combine
// into one count. Both must now be impossible.

test "resource manager escalates two owners with the same index name independently when they alternate failures" {
    var manager = ResourceManager.init(.{});

    // Alternate failures between two owners that both have an index named
    // "full_text_index_v0", at DIFFERENT sequences, mirroring the reviewer's
    // tracker-level repro (ten alternating failures per owner at a limit of
    // two). Before the fix this reset each owner's count on every turn, so
    // neither ever escalated no matter how many rounds ran.
    var round: u64 = 0;
    while (round < replay_document_not_visible_default_max_retries) : (round += 1) {
        try std.testing.expect(!manager.shouldEscalateReplayDocumentNotVisible(test_owner_a, "full_text_index_v0", 100));
        try std.testing.expect(!manager.shouldEscalateReplayDocumentNotVisible(test_owner_b, "full_text_index_v0", 200));
    }
    try std.testing.expect(manager.shouldEscalateReplayDocumentNotVisible(test_owner_a, "full_text_index_v0", 100));
    try std.testing.expect(manager.shouldEscalateReplayDocumentNotVisible(test_owner_b, "full_text_index_v0", 200));
}

test "resource manager does not combine two owners' attempts when their sequences coincide" {
    var manager = ResourceManager.init(.{});

    // Two owners, same index name, same sequence number by coincidence
    // (sequence counters are per owner, not global). Owner A alone drives
    // all the way to its threshold; owner B must not have inherited any of
    // owner A's progress just because the (index, sequence) pair matched.
    var attempt: u64 = 0;
    while (attempt < replay_document_not_visible_default_max_retries) : (attempt += 1) {
        try std.testing.expect(!manager.shouldEscalateReplayDocumentNotVisible(test_owner_a, "full_text_index_v0", 42));
    }
    try std.testing.expect(manager.shouldEscalateReplayDocumentNotVisible(test_owner_a, "full_text_index_v0", 42));

    // Owner B's first-ever attempt at the identical (index, sequence) pair
    // starts from zero, not from owner A's already-escalated count.
    try std.testing.expect(!manager.shouldEscalateReplayDocumentNotVisible(test_owner_b, "full_text_index_v0", 42));
}

test "resource manager records and snapshots replay-document-not-visible skips per owner and index" {
    var manager = ResourceManager.init(.{ .identity_allocator = std.testing.allocator });
    defer manager.deinit(std.testing.allocator);

    manager.recordReplayDocumentNotVisibleSkipped(test_owner_a, "full_text_index_v0");
    manager.recordReplayDocumentNotVisibleSkipped(test_owner_a, "full_text_index_v0");
    manager.recordReplayDocumentNotVisibleSkipped(test_owner_a, "other_index");
    // owner_b has an index of the SAME name as owner_a's; its count must
    // stay distinct per-owner but fold into the same /metrics label.
    manager.recordReplayDocumentNotVisibleSkipped(test_owner_b, "full_text_index_v0");

    // A skipped document is not silently lost: it is counted per owner and
    // index...
    try std.testing.expectEqual(@as(u64, 2), manager.replayDocumentNotVisibleSkippedTotal(test_owner_a, "full_text_index_v0"));
    try std.testing.expectEqual(@as(u64, 1), manager.replayDocumentNotVisibleSkippedTotal(test_owner_a, "other_index"));
    try std.testing.expectEqual(@as(u64, 0), manager.replayDocumentNotVisibleSkippedTotal(test_owner_a, "never_skipped"));
    try std.testing.expectEqual(@as(u64, 1), manager.replayDocumentNotVisibleSkippedTotal(test_owner_b, "full_text_index_v0"));
    // ...and summed for the single process-wide /metrics counter.
    try std.testing.expectEqual(@as(u64, 4), manager.replayDocumentNotVisibleSkippedTotalAll());

    const snapshot = try manager.snapshotReplayDocumentNotVisibleSkipped(std.testing.allocator);
    defer {
        for (snapshot) |entry| std.testing.allocator.free(entry.index_name);
        std.testing.allocator.free(snapshot);
    }
    // owner_a's and owner_b's "full_text_index_v0" counts fold into one
    // labeled /metrics sample (owner identity is not a meaningful label).
    try std.testing.expectEqual(@as(usize, 2), snapshot.len);
    var saw_full_text = false;
    var saw_other = false;
    for (snapshot) |entry| {
        if (std.mem.eql(u8, entry.index_name, "full_text_index_v0")) {
            try std.testing.expectEqual(@as(u64, 3), entry.count);
            saw_full_text = true;
        } else if (std.mem.eql(u8, entry.index_name, "other_index")) {
            try std.testing.expectEqual(@as(u64, 1), entry.count);
            saw_other = true;
        }
    }
    try std.testing.expect(saw_full_text);
    try std.testing.expect(saw_other);
}

test "resource manager forgets an owner's replay-document-not-visible state when it is removed" {
    var manager = ResourceManager.init(.{ .identity_allocator = std.testing.allocator });
    defer manager.deinit(std.testing.allocator);

    manager.recordReplayDocumentNotVisibleSkipped(test_owner_a, "full_text_index_v0");
    _ = manager.shouldEscalateReplayDocumentNotVisible(test_owner_a, "full_text_index_v0", 7);
    try std.testing.expectEqual(@as(u64, 1), manager.replayDocumentNotVisibleSkippedTotal(test_owner_a, "full_text_index_v0"));

    // Closing the owner (its IndexManager/DB) must drop every window and
    // skip count it ever accumulated -- otherwise this process-wide tracker
    // grows without bound across repeated DB/table open-close churn.
    manager.removeReplayNotVisibleOwner(test_owner_a);
    try std.testing.expectEqual(@as(u64, 0), manager.replayDocumentNotVisibleSkippedTotal(test_owner_a, "full_text_index_v0"));
    try std.testing.expectEqual(@as(u64, 0), manager.replayDocumentNotVisibleSkippedTotalAll());

    // A later owner that happens to reuse the same ReplayOwnerId (e.g. an
    // allocator reusing a freed IndexManager's address) starts completely
    // fresh, never inheriting the removed owner's retry count.
    var attempt: u64 = 0;
    while (attempt < replay_document_not_visible_default_max_retries) : (attempt += 1) {
        try std.testing.expect(!manager.shouldEscalateReplayDocumentNotVisible(test_owner_a, "full_text_index_v0", 7));
    }
    try std.testing.expect(manager.shouldEscalateReplayDocumentNotVisible(test_owner_a, "full_text_index_v0", 7));
}

test "resource manager replay skip snapshots clean up every allocation failure" {
    const Case = struct {
        fn validate(snapshot: []const IndexReplayDocumentNotVisibleSkipped, index_count: usize) !void {
            try std.testing.expectEqual(index_count, snapshot.len);
            var seen = @as([17]bool, @splat(false));
            for (snapshot) |entry| {
                try std.testing.expect(std.mem.startsWith(u8, entry.index_name, "index_"));
                const index = try std.fmt.parseUnsigned(usize, entry.index_name[6..], 10);
                try std.testing.expect(index < index_count);
                try std.testing.expect(!seen[index]);
                seen[index] = true;
                try std.testing.expectEqual(@as(u64, 3), entry.count);
            }
        }

        fn run(alloc: std.mem.Allocator, index_count: usize) !void {
            // Populate the tracker independently of the failing snapshot
            // allocator, so every injected failure exercises snapshot cleanup.
            var manager = ResourceManager.init(.{ .identity_allocator = std.testing.allocator });
            defer manager.deinit(std.testing.allocator);
            for (0..index_count) |i| {
                var buf: [32]u8 = undefined;
                const name = try std.fmt.bufPrint(&buf, "index_{d}", .{i});
                manager.recordReplayDocumentNotVisibleSkipped(test_owner_a, name);
                manager.recordReplayDocumentNotVisibleSkipped(test_owner_a, name);
                manager.recordReplayDocumentNotVisibleSkipped(test_owner_b, name);
            }
            // A tracked retry without a skip must not appear in the snapshot.
            _ = manager.shouldEscalateReplayDocumentNotVisible(test_owner_a, "unskipped", 7);

            const snapshot = manager.snapshotReplayDocumentNotVisibleSkipped(alloc) catch |err| {
                // Failure cannot consume tracker state or prevent a later
                // metrics scrape from recovering the same aggregate counts.
                try std.testing.expectEqual(@as(u64, @intCast(index_count * 3)), manager.replayDocumentNotVisibleSkippedTotalAll());
                const recovered = try manager.snapshotReplayDocumentNotVisibleSkipped(std.testing.allocator);
                defer {
                    for (recovered) |entry| std.testing.allocator.free(entry.index_name);
                    std.testing.allocator.free(recovered);
                }
                try validate(recovered, index_count);
                return err;
            };
            defer {
                for (snapshot) |entry| alloc.free(entry.index_name);
                alloc.free(snapshot);
            }
            try validate(snapshot, index_count);
            try std.testing.expectEqual(@as(u64, @intCast(index_count * 3)), manager.replayDocumentNotVisibleSkippedTotalAll());
        }
    };
    // Cover empty output, the original single-entry leak, map growth, and
    // cleanup after any prefix of successfully copied names.
    for ([_]usize{ 0, 1, 17 }) |index_count| {
        try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{index_count});
    }
}

test "source vector payloads scoped allocator receipts distinguish admission and backing across shared failures" {
    const alloc = std.testing.allocator;
    var budgets = Options.defaultBudgets();
    budgets[@backingInt(Slice.dense_source_payload_state)] = .{ .hard_limit_bytes = 64 };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(alloc);
    var budget = BudgetedAllocator.init(&manager, .dense_source_payload_state, alloc, 1);
    defer budget.deinit();
    var first: BudgetedAllocator.FailureTrackingAllocator = .{ .owner = &budget };
    var second: BudgetedAllocator.FailureTrackingAllocator = .{ .owner = &budget };
    var held = try manager.reserve(.dense_source_payload_state, 64);
    defer held.release();
    try std.testing.expectError(error.OutOfMemory, first.allocator().alloc(u8, 1));
    try std.testing.expect(first.last_failure == .admission);
    held.release();
    var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
    budget.backing = failing.allocator();
    try std.testing.expectError(error.OutOfMemory, second.allocator().alloc(u8, 1));
    try std.testing.expect(second.last_failure == .backing);
    try std.testing.expect(first.last_failure == .admission);
    budget.backing = alloc;
    const memory = try first.allocator().alloc(u8, 1);
    // Allocations and frees are interchangeable with the original allocator.
    budget.threadSafeAllocator().free(memory);
    try std.testing.expect(first.last_failure == null);
}

test "resource manager reclassifies owned read credit without a second host charge" {
    const a = std.testing.allocator;
    for ([_]u64{ 128, 256 }) |limit| {
        var budgets = Options.defaultBudgets();
        budgets[@backingInt(Slice.lsm_block_table_cache)] = .{ .hard_limit_bytes = limit };
        var manager = ResourceManager.init(.{ .budgets = budgets, .memory_budget = .{ .hard_limit_bytes = 150 } });
        defer manager.deinit(a);
        var credit = try manager.reserveWithoutReclaim(.lsm_read_working_set, 150);
        defer credit.release();
        if (limit < 150) {
            try std.testing.expectError(error.ResourceBudgetExceeded, credit.reclassify(.lsm_block_table_cache));
            try std.testing.expectEqual(Slice.lsm_read_working_set, credit.slice);
            try std.testing.expectEqual(@as(u64, 150), manager.sliceStats(.lsm_read_working_set).used_bytes);
            try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.lsm_block_table_cache).used_bytes);
        } else {
            try credit.reclassify(.lsm_block_table_cache);
            try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.lsm_read_working_set).used_bytes);
            try std.testing.expectEqual(@as(u64, 150), manager.sliceStats(.lsm_block_table_cache).used_bytes);
        }
        try std.testing.expectEqual(@as(u64, 150), manager.snapshot().memory.peak_bytes);
        credit.release();
        try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.used_bytes);
        try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.accounting_errors);
    }
}

test "resource manager adopts construction credit without a second host charge" {
    const a = std.testing.allocator;
    for ([_]Slice{ .lsm_read_working_set, .lsm_block_table_cache }) |source| {
        var manager = ResourceManager.init(.{ .memory_budget = .{ .hard_limit_bytes = 140 } });
        defer manager.deinit(a);
        var credit = try manager.reserveWithoutReclaim(source, 128);
        defer credit.release();
        var retained: u64 = 0;
        try manager.adoptReservationUsage(&credit, .lsm_block_table_cache, &retained, 136);
        try std.testing.expectEqual(@as(u64, 0), credit.bytes);
        try std.testing.expectEqual(@as(u64, 136), retained);
        try std.testing.expectEqual(@as(u64, 136), manager.snapshot().memory.peak_bytes);
        credit.release();
        try std.testing.expectEqual(@as(u64, 136), manager.snapshot().memory.used_bytes);
        try manager.adjustUsage(.lsm_block_table_cache, &retained, 0);
        try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.used_bytes);
        try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.accounting_errors);
    }
}

test "resource manager adopts construction credit only within both destination limits" {
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |aggregate| {
        var budgets = Options.defaultBudgets();
        budgets[@backingInt(Slice.lsm_block_table_cache)] = .{ .hard_limit_bytes = if (aggregate) 0 else 128 };
        var manager = ResourceManager.init(.{ .budgets = budgets, .memory_budget = .{ .hard_limit_bytes = if (aggregate) 128 else 140 } });
        defer manager.deinit(a);
        var credit = try manager.reserveWithoutReclaim(.lsm_read_working_set, 128);
        defer credit.release();
        var retained: u64 = 0;
        try std.testing.expectError(error.ResourceBudgetExceeded, manager.adoptReservationUsage(&credit, .lsm_block_table_cache, &retained, 136));
        try std.testing.expectEqual(@as(u64, 128), credit.bytes);
        try std.testing.expectEqual(@as(u64, 0), retained);
        try std.testing.expectEqual(@as(u64, 128), manager.snapshot().memory.used_bytes);
        try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.lsm_block_table_cache).used_bytes);
        credit.release();
        try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.used_bytes);
        try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.accounting_errors);
    }
}

test "resource manager adopts construction credit preserves ownership on identity OOM" {
    const a = std.testing.allocator;
    var failing = std.testing.FailingAllocator.init(a, .{});
    var manager = ResourceManager.init(.{ .identity_allocator = failing.allocator() });
    defer manager.deinit(a);
    var credit = try manager.reserveWithoutReclaim(.lsm_read_working_set, 128);
    defer credit.release();
    failing.fail_index = failing.alloc_index;
    var retained: u64 = 0;
    try std.testing.expectError(error.OutOfMemory, manager.adoptReservationUsage(&credit, .lsm_block_table_cache, &retained, 136));
    try std.testing.expectEqual(@as(u64, 128), credit.bytes);
    try std.testing.expectEqual(@as(u64, 0), retained);
    try std.testing.expectEqual(@as(u64, 128), manager.snapshot().memory.used_bytes);
    failing.fail_index = std.math.maxInt(usize);
    try manager.adoptReservationUsage(&credit, .lsm_block_table_cache, &retained, 136);
    credit.release();
    try manager.adjustUsage(.lsm_block_table_cache, &retained, 0);
    try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.accounting_errors);
}

test "mapped residency observations never consume inference host admission" {
    var manager = ResourceManager.init(.{ .memory_budget = .{ .hard_limit_bytes = 8 * 1024 * 1024 * 1024 } });
    defer manager.deinit(std.testing.allocator);
    var mapped: u64 = 0;
    manager.observeUsageWithHostCharge(.full_text_segment_residency, &mapped, 16 * 1024 * 1024 * 1024, 0);
    try std.testing.expectEqual(@as(u64, 16 * 1024 * 1024 * 1024), manager.sliceStats(.full_text_segment_residency).used_bytes);
    try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.used_bytes);
    var model = try manager.reserve(.inference_model_residency, 2 * 1024 * 1024 * 1024);
    defer model.release();
    try std.testing.expectError(error.ResourceBudgetExceeded, manager.reserve(.inference_scratch_working_set, 7 * 1024 * 1024 * 1024));
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.full_text_segment_residency).hard_limit_rejections);
    manager.observeUsageWithHostCharge(.full_text_segment_residency, &mapped, 0, 0);
    try std.testing.expectEqual(@as(u64, 2 * 1024 * 1024 * 1024), manager.snapshot().memory.used_bytes);
    try std.testing.expectEqual(@as(u64, 0), manager.snapshot().memory.accounting_errors);
}

test "SQL host allocator optional residency includes owned spare credit and preserves opaque regions" {
    const a = std.testing.allocator;
    var options: Options = .{ .memory_budget = .{ .hard_limit_bytes = 128 << 10 } };
    options.budgets[sliceIndex(.sql_execution_working_set)] = .{ .hard_limit_bytes = 64 << 10 };
    var manager = ResourceManager.init(options);
    defer manager.deinit(a);
    var host = BudgetedAllocator.initReclaiming(&manager, .sql_execution_working_set, a, 1);
    defer host.deinit();
    host.credit_quantum = 64 << 10;
    const first = try host.threadSafeAllocator().alloc(u8, 4096);
    defer host.threadSafeAllocator().free(first);
    try std.testing.expectEqual(@as(u64, 0), manager.availableAdmissionBytes(.sql_execution_working_set));
    try std.testing.expectEqual(@as(usize, (64 << 10) - 4096), host.availableAllocationBytesThreadSafe());
    const second = try host.threadSafeAllocator().alloc(u8, (64 << 10) - 4096);
    defer host.threadSafeAllocator().free(second);
    try std.testing.expectEqual(@as(usize, 0), host.availableAllocationBytesThreadSafe());
    try std.testing.expect(!host.denied());
    try std.testing.expect(BudgetedAllocator.reclamationLayer(host.threadSafeAllocator()) != null);
    try std.testing.expect(BudgetedAllocator.reclamationLayer(host.allocator()) == null);
    var arena = std.heap.ArenaAllocator.init(host.threadSafeAllocator());
    defer arena.deinit();
    try std.testing.expect(BudgetedAllocator.reclamationLayer(arena.allocator()) == null);
    var ordinary = BudgetedAllocator.init(&manager, .sql_execution_working_set, a, 1);
    defer ordinary.deinit();
    try std.testing.expect(BudgetedAllocator.reclamationLayer(ordinary.threadSafeAllocator()) == null);
}

test "external lake native chunk reclamation lets readers run through idle page frees" {
    const a = std.testing.allocator;
    const FreeLockProbe = @import("test_allocator.zig").FreeLockProbe;
    var allocator_probe = FreeLockProbe{ .backing = a };
    var probe = FreeLockProbe{ .backing = allocator_probe.allocator() };
    var manager = ResourceManager.init(.{ .identity_allocator = a, .memory_budget = .{ .soft_limit_bytes = 1 } });
    defer manager.deinit(a);
    manager.post_ingest_reclaim = true;
    const cache = manager.nativeChunkCache(512 * 1024).?;
    const owner = manager.native_chunks.load(.acquire).?;
    owner.budget.backing = probe.allocator();
    owner.budget.credit_quantum = 1;
    const pinned = try cache.create(8192);
    defer pinned.release();
    const live = try pinned.item.arena.allocator().dupe(u8, "live");
    pinned.item.payload = .{ .extension = &live[0] };
    cache.publish(@splat(0), pinned);
    for (1..5) |i| {
        const lease = try cache.create(8192);
        defer lease.release();
        const data = try lease.item.arena.allocator().dupe(u8, "idle");
        lease.item.payload = .{ .extension = &data[0] };
        cache.publish(@splat(@intCast(i)), lease);
    }
    _ = owner.budget.releaseUnusedCredit();
    const before = owner.budget.reservation.bytes;
    {
        try std.testing.expect(cache.mutex.tryLock());
        defer cache.mutex.unlock();
        try std.testing.expectEqual(0, ResourceManager.NativeChunks.trimIdle(owner, before));
    }
    const epoch = manager.admissionDecision(.hbc_node_metadata_cache, 0).change_epoch;
    probe.mutex = &cache.mutex;
    // A miss can grow the map or free an uncached lease under the cache
    // lock. Waiting on the allocator there would block unrelated hits.
    allocator_probe.mutex = &owner.budget.allocator_mutex;
    probe.charge = &owner.budget.reservation.bytes;
    const freed = manager.trimAfterIdleForTest(1);
    try probe.expectUnlocked();
    try allocator_probe.expectUnlocked();
    try std.testing.expectEqual(before, probe.charge_at_free);
    try std.testing.expectEqual(epoch + 1, manager.admissionDecision(.hbc_node_metadata_cache, 0).change_epoch);
    try std.testing.expectEqual(1, cache.entries.count());
    try std.testing.expectEqual(before - freed, owner.budget.live_bytes);
    try std.testing.expectEqual(owner.budget.live_bytes, owner.budget.reservation.bytes);
    const hit = cache.lookup(@splat(0)).?;
    defer hit.release();
    try std.testing.expectEqual(pinned.item, hit.item);
    try std.testing.expectEqualStrings("live", live);
}

test "external lake native chunk reclamation returns allocator credit for required admission" {
    const a = std.testing.allocator;
    for ([_]u64{ 1536 * 1024, 2 * MiB - 4096 }, 0..) |required, index| {
        var manager = ResourceManager.init(.{ .identity_allocator = a, .memory_budget = .{ .hard_limit_bytes = 2 * MiB } });
        defer manager.deinit(a);
        const cache = manager.nativeChunkCache(512 * 1024).?;
        const lease = try cache.create(64 * 1024);
        const bytes = try lease.item.arena.allocator().alloc(u8, 4096);
        @memset(bytes, 42);
        cache.publish(@splat(1), lease);
        lease.release();
        try std.testing.expectEqual(@as(usize, 1), cache.entries.count());
        const owner = manager.native_chunks.load(.acquire).?;
        const before = owner.budget.reservation.bytes;
        try std.testing.expect(before > owner.budget.live_bytes);

        // A tiny soft excess should leave both the payload and the rest
        // of its amortized allocation credit intact.
        try std.testing.expectEqual(1, ResourceManager.NativeChunks.trimIdle(owner, 1));
        try std.testing.expectEqual(before - 1, owner.budget.reservation.bytes);
        try std.testing.expectEqual(1, cache.entries.count());

        // Both reservations used to fail even after payload eviction. Spare
        // credit alone serves the smaller request; the larger needs eviction.
        var query = try manager.reserve(.dense_search_working_set, required);
        defer query.release();
        try std.testing.expectEqual(@as(usize, if (index == 0) 1 else 0), cache.entries.count());
        try std.testing.expectEqual(owner.budget.live_bytes, owner.budget.reservation.bytes);
        try std.testing.expectEqual(before - 1 - owner.budget.reservation.bytes, manager.snapshot().reclaimed_bytes);
        try std.testing.expect(manager.snapshot().memory.used_bytes <= 2 * MiB);
    }
}

test "external lake native chunk reclamation preserves pins and skips contended owners" {
    const a = std.testing.allocator;
    var manager = ResourceManager.init(.{ .identity_allocator = a, .memory_budget = .{ .hard_limit_bytes = 2 * MiB } });
    defer manager.deinit(a);
    const cache = manager.nativeChunkCache(512 * 1024).?;
    const owner = manager.native_chunks.load(.acquire).?;
    const lease = try cache.create(64 * 1024);
    defer lease.release();
    const bytes = try lease.item.arena.allocator().dupe(u8, "pinned native extent");
    cache.publish(@splat(2), lease);
    const before = owner.budget.reservation.bytes;
    {
        try std.testing.expect(owner.budget.allocator_mutex.tryLock());
        defer owner.budget.allocator_mutex.unlock();
        try std.testing.expectEqual(@as(u64, 0), ResourceManager.NativeChunks.reclaim(owner, MiB));
        try std.testing.expectEqual(before, owner.budget.reservation.bytes);
    }
    {
        try std.testing.expect(cache.mutex.tryLock());
        defer cache.mutex.unlock();
        // A busy cache still permits unused credit to be returned without
        // freeing any entry or waiting for its owner lock.
        const released = ResourceManager.NativeChunks.reclaim(owner, MiB);
        try std.testing.expect(released > 0);
        try std.testing.expectEqual(before - owner.budget.reservation.bytes, released);
        try std.testing.expectEqual(@as(usize, 1), cache.entries.count());
    }
    try std.testing.expectEqual(@as(u64, 0), ResourceManager.NativeChunks.reclaim(owner, MiB));
    try std.testing.expectEqualStrings("pinned native extent", bytes);
    try std.testing.expectEqual(@as(usize, 1), cache.entries.count());
}

test "leann pressure layers preserve borrowed native read budget recognition" {
    const PressureLayer = @import("antfly_platform").allocator.PressureAllocator;
    var budgets = Options.defaultBudgets();
    budgets[sliceIndex(.dense_search_working_set)] = .{ .soft_limit_bytes = 64, .hard_limit_bytes = 128 };
    var manager = ResourceManager.init(.{ .budgets = budgets });
    var budget = BudgetedAllocator.init(&manager, .dense_search_working_set, std.testing.allocator, 1);
    defer budget.deinit();
    const Layer = struct {
        layer: PressureLayer,
        retained: ?[]u8 = null,
        reclaims: usize = 0,
        hook: allocator_residency.Reclaimer = undefined,
        fn reclaimResidency(raw: *anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return reclaim(&self.layer);
        }
        fn reclaim(layer: *PressureLayer) bool {
            const self: *@This() = @fieldParentPtr("layer", layer);
            const retained = self.retained orelse return false;
            self.retained = null;
            self.layer.parent.free(retained);
            self.reclaims += 1;
            return true;
        }
    };
    var inner = Layer{ .layer = .{ .parent = budget.allocator(), .reclaim = Layer.reclaim } };
    inner.retained = try budget.allocator().alloc(u8, 80);
    defer if (inner.retained) |bytes| budget.allocator().free(bytes);
    var outer = Layer{ .layer = .{ .parent = inner.layer.allocator(), .reclaim = Layer.reclaim } };
    const alloc = outer.layer.allocator();
    try std.testing.expectEqual(&budget, BudgetedAllocator.fromAllocator(alloc).?);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    try std.testing.expectEqual(&budget, BudgetedAllocator.fromAllocator(arena.allocator()).?);
    {
        const bytes = try alloc.alloc(u8, 96);
        defer alloc.free(bytes);
        try std.testing.expectEqual(@as(usize, 1), inner.reclaims);
        try std.testing.expectEqual(@as(usize, 0), outer.reclaims);
        var borrowed = try BudgetedAllocator.fromAllocator(alloc).?.borrowResidentScratch(16, null);
        defer borrowed.release();
        try std.testing.expectEqual(@as(u64, 16), budget.borrowed_bytes);
        try std.testing.expectError(error.OutOfMemory, alloc.alloc(u8, 32));
    }
    inner.retained = try budget.allocator().alloc(u8, 80);
    inner.hook = .{ .ptr = &inner, .reclaim = Layer.reclaimResidency };
    budget.residency.register(&inner.hook);
    defer budget.residency.unregister(&inner.hook);
    var borrowed = try BudgetedAllocator.fromAllocator(alloc).?.borrowResidentScratch(96, null);
    defer borrowed.release();
    try std.testing.expectEqual(@as(usize, 2), inner.reclaims);
    try std.testing.expectEqual(@as(u64, 96), budget.borrowed_bytes);
}

test "leann borrowed admission returns amortized credit and reclaims sources before retry" {
    const Retained = struct {
        owner: *BudgetedAllocator,
        bytes: ?[]u8,
        calls: usize = 0,
        fn reclaim(raw: *anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const bytes = self.bytes orelse return false;
            self.bytes = null;
            self.owner.allocator().free(bytes);
            self.calls += 1;
            return true;
        }
    };
    for ([_]bool{ false, true }) |host_pressure| {
        for ([_]usize{ 16, 48 }) |demand| {
            var budgets = Options.defaultBudgets();
            budgets[sliceIndex(.dense_search_working_set)] = .{ .soft_limit_bytes = 64, .hard_limit_bytes = if (host_pressure) 256 else 128 };
            var manager = ResourceManager.init(.{ .budgets = budgets, .memory_budget = .{ .hard_limit_bytes = if (host_pressure) 128 else 256 } });
            var owner = BudgetedAllocator.init(&manager, .dense_search_working_set, std.testing.allocator, 1);
            defer owner.deinit();
            owner.credit_quantum = 64;
            const live = try owner.allocator().alloc(u8, 1);
            defer owner.allocator().free(live);
            var retained = Retained{ .owner = &owner, .bytes = try owner.allocator().alloc(u8, 31) };
            defer if (retained.bytes) |bytes| owner.allocator().free(bytes);
            var hook = allocator_residency.Reclaimer{ .ptr = &retained, .reclaim = Retained.reclaim };
            owner.residency.register(&hook);
            defer owner.residency.unregister(&hook);
            var competing = BudgetedAllocator.init(&manager, .dense_search_working_set, std.testing.allocator, 1);
            defer competing.deinit();
            const occupied = try competing.allocator().alloc(u8, 64);
            defer competing.allocator().free(occupied);
            try std.testing.expectEqual(@as(u64, 64), owner.reservation.bytes);
            var borrowed = try owner.borrowResidentScratch(demand, null);
            defer borrowed.release();
            try std.testing.expectEqual(@as(usize, if (demand == 16) 0 else 1), retained.calls);
            try std.testing.expectEqual(@as(u64, @intCast(demand)), owner.borrowed_bytes);
            try std.testing.expect(!owner.denied());
            // Impossible demand remains bounded and preserves the active lease.
            try std.testing.expectError(error.ResourceBudgetExceeded, borrowed.growTo(128));
            try std.testing.expectEqual(demand, borrowed.bytes);
            try std.testing.expect(owner.denied());
        }
    }
}

test {
    _ = Lifetime;
}

test "lifetime scratch observes requested bytes independently of credit and failures" {
    var manager = ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    manager.trace_budgeted = true;
    const slice = Slice.dense_apply_working_set;
    var budget = BudgetedAllocator.init(&manager, slice, std.testing.allocator, 1);
    defer budget.deinit();
    const al = budget.allocator();
    var bytes = try al.alloc(u8, 4097);
    try std.testing.expectEqual(4097, manager.sliceStats(slice).requested_bytes);
    bytes = try al.realloc(bytes, 100);
    try std.testing.expectEqual(100, manager.snapshot().slices[sliceIndex(slice)].requested_bytes);
    al.free(bytes);
    budget.backing = std.testing.failing_allocator;
    try std.testing.expectError(error.OutOfMemory, al.alloc(u8, 128));
    try std.testing.expectEqual(0, manager.sliceStats(slice).requested_bytes);
}

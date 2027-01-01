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

//! Versioned internal ABI for the storage kernel's live DB owner. Keep this
//! module free of storage and distributed-runtime imports.

const failure_abi = @import("runtime_failure_abi");

// Storage layouts evolve independently of the shared failure envelope.
// Includes main v89 aggregation budgets, checked DB borrows and policy fences.
// The schema-validation preflight projection appends after the existing
// job, retained-history, and native snapshot projections.
// v116 also versions JSON semantics: v115 accepts the existing receipt-v3
// wrapper but can ignore its new graph_preparation root. Engine descriptors
// stay inside the provider and cannot protect this opaque JSON boundary.
// Context/Open/Batch request versions must reject a v115 provider before any
// graph-bearing work, even when no fixed field layout changed.
pub const prepared_graph_effects_abi_version: u32 = 116;
/// Older providers ignore SchemaPair inside the opaque policy install snapshot.
pub const coupled_schema_policy_abi_version: u32 = 117;
/// Typed native retained-state status extends both fixed request/result layouts.
pub const native_retention_status_abi_version: u32 = 118;
/// Strict private transition-read selector derives native retirement authority
/// in the receiver. Older providers must reject before opening this operation.
pub const native_retirement_status_abi_version: u32 = 119;
// The combined provider also enforces main privacy read fences.
pub const privacy_schema_policy_abi_version: u32 = 120;
/// The combined graph and SQL provider decodes both private lookup families.
pub const cypher_schema_policy_abi_version: u32 = 121;
/// Checked isolated read handles and borrowed batch contracts.
pub const isolated_read_owner_abi_version: u32 = 122;
/// Combined main direct effects/commit prerequisites and SQL read/owner layouts.
pub const merged_main_owner_abi_version: u32 = 123;
// Version 89 combines aggregation budgets with checked DB borrows and policy fences.
// Older owners must reject their operation identifiers before dispatch.
// Version 90 also fences certified graph document-key descriptor domains.
// Version 91 fences selected-role merge-readiness projection responses.
// Version 92 adds ordered history control and its stable retention failures.
// Version 93 adds bounded binary retained-history pages at an ordered read cut.
// Version 94 adds read-only exact retained-history outcome recovery.
// Version 95 adds request-bound read-only retained grant observations.
// Version 96 adds cut-bound immutable participant resolution reads.
// Version 105 fences source-checkpoint failure statuses across owner calls.
// Version 106 adds source checkpoint receipt-window mutation layouts.
// Version 107 adds qualified checkpoint receipt observations.
// Version 109 adds qualified source-scope registry observations.
// Version 110 adds ordered source-scope controls and exact outcome recovery.
// Version 111 adds ordered source retirement and exact outcome recovery.
// Version 112 fences explicit ordinary completion transaction phases.
// Version 113 fences private row batch producer envelopes.
// Version 114 fences legacy completion transaction producer layouts.
// Version 115 fences explicit table transaction origin contracts.
// Version 116 fences native/ordered non-history producer admission.
// Version 117 fences native producer pre-decision context layouts.
// Version 118 adds apply-only physical producer closure.
// Version 119 adds read-only producer closure snapshots.
// Version 120 adds apply-only original terminal legacy resolution.
// Version 121 returns durable original-terminal recovery outcomes.
// Version 122 adds read-only original-terminal outcome observations.
// Version 125 includes immutable direct preparation and retained history.
// Version 127 includes retained metadata session snapshot ranges and counts.
// Version 128 adds source recovery scope lookup to the metadata owner.
// Version 129 supports first source binding after an ordered native drain check.
// Version 130 decodes native PostgreSQL bootstrap certification in metadata apply.
// Version 131 exposes the private retained native snapshot page read.
// Version 132 combines CDC and SQL native-owner request and projection layouts.
// Version 133 adds an optional lifetime receipt for artifact dispatch.
// Version 134 carries accepted Raft positions in artifact dispatch receipts.
// Version 135 certifies superseded suffixes using the applied Raft term.
// Version 140 exposes resolver publication admission in replay status.
// Version 141 distinguishes deferred graph installation from an admitted write plan.
/// Reconciliation returns whether a durably advanced repair is ready for another slice.
// The immutable state header and DB maintenance owners have new lifetime metadata.
// Version 144 adds replica-local repair controls and the storage-owner table point projection.
// Version 145 adds the committed work assignment for a QuePaxa data shard.
// Version 146 carries pre-compute artifact work authority across the owner ABI.
// Version 147 holds a recovery context for one transaction record across the owner ABI.
// Version 148 combines startup publication fencing with replica-local repair controls.
// Version 149 carries source shard work authority through entity promotion.
// Version 150 combines the QuePaxa layouts with encrypted restore and per-generation wrapping keys.
// Version 151 carries stored write versions in managed range row callbacks.
// Version 152 binds standalone context-asset publication to the host standby journal.
// Version 153 carries the recipient storage context for Raft restore and snapshot installation.
// Version 154 combines the source work authority and initial child retirement inspection with encrypted native progress.
// Version 155 adds cache occupancy, serving WAL ownership, per-slice
// demand, pressure and allocation origins to storage memory telemetry.
// Version 156 carries model selection and ordered replay observations through the artifact owner.
// Version 157 prevents older snapshot receivers from silently ignoring the
// recipient's choice of replicated LEANN storage.
// Version 158 includes timeline recovery and both split endpoints with their original bounds.
// Version 159 optionally reports the owner-local journal position for an applied participant.
// Version 160 returns the applied row timestamp to the local close scheduler.
// Version 161 returns pending parent work for either kind of range change.
// Version 162 carries both enrolled predecessor keys for merge receivers.
// Version 163 binds retained capture results to their sealed visibility windows.
// Version 164 binds cold FK inspection to the terminal ticket. A provider
// expecting just a namespace must fail before reporting an absent table.
// Version 165 requires the receiving owner to verify vector adoption before a copy is proposed.
// Version 166 returns the durable per-member lineage for cross-table statements.
// Version 167 binds external statement votes to the prepared-registry owner.
// Version 168 binds optional client receipt lookup and publication to the
// exact probed progress or ordered command.
// Version 169 binds local document receipts to the provider commit.
// Publication uses the pinned replication contract and the storage outbox.
// Version 172 lets a synchronous catalog projection release the caller's
// admission guard as soon as the storage transaction owns the catalog cut.
// Version 173 adds authenticated native return preparation, the
// checkpoint receipt verifier and explicit snapshot history reclamation.
// It also binds pending standby acknowledgements to their exact publisher
// and exposes the managed WAL directory ID independently of wrapping keys.
// Version 174 carries bounded public key alternatives on retained managed reads.
// Version 175 carries an optional bounded public ordering on managed range open.
// Version 176 distinguishes an explicit empty public projection and
// reports physical work even on an empty or scoring-only page.
// Version 177 carries the same point-read deadline and cancellation
// through the synchronous owner call as the caller's read barrier.
// Version 178 carries the donor and receiver identities to surviving
// statement producers during ordered merge installation.
// Version 179 binds those roles to physical replication groups even
// when the two ranges inherited one document identity namespace.
// Version 180 provides a local ordinary BEGIN proof from the same
// storage snapshot as the participant roster. Peer replies are unchanged.
// Version 181 binds initial foreign-key preflight to the expected
// publication. No new fields are stored or sent between voters.
// Version 182 preserves group-scoped repair notifications when the
// storage owner and the scheduler are linked through the kernel ABI.
// Version 183 retires a speculative row projection after the native
// statement owner has recorded a deterministic rejection at that entry.
pub const abi_version: u32 = 183;
pub const Status = failure_abi.Status;
pub const FailureBoundary = failure_abi.FailureBoundary;
pub const FailureIdentity = failure_abi.FailureIdentity;
pub const failure_error_name_capacity = failure_abi.failure_error_name_capacity;

const query_abi = @import("local_query_abi");
/// Shared query headers and failures evolve independently of storage layouts.
pub const query_abi_version: u32 = query_abi.abi_version;
pub const BorrowedBytes = query_abi.BorrowedBytes;
pub const OwnedBytes = query_abi.OwnedBytes;

pub const VersionedOwnedBytes = extern struct {
    buffer: OwnedBytes = .{},
    version: u64 = 0,
    expected_content_digest: [32]u8 = @splat(0),
    has_expected_content_digest: u8 = 0,
    _reserved: [7]u8 = @splat(0),
};

pub const QueryOwnedResponse = query_abi.QueryOwnedResponse;

/// The WAL boundary owns the physical ordered store in the storage archive.
/// Control units retain only this opaque handle and cross once per logical
/// durable log operation; backend transactions and LSM records never cross.
pub const WalOpenRequest = extern struct {
    version: u32 = abi_version,
    commit_backend: u32 = 3, // adaptive
    path: BorrowedBytes = .{},
    artificial_sync_delay_ns: u64 = 0,
    group_commit_window_ns: u64 = 0,
    group_commit_max_requests: u64 = 64,
    no_sync: u8 = 0,
    read_only: u8 = 0,
    model_commit_backend_completions: u8 = 0,
    /// 0 plain, 1 managed enrollment or reopen, 2 managed existing only.
    /// Previous owners reject values greater than one before opening a WAL.
    has_directory_keyring: u8 = 0,
    disable_compression: u8 = 0,
    _reserved0: [3]u8 = @splat(0),
    directory_owner: BorrowedBytes = .{},
    keyring_path: BorrowedBytes = .{},
    wrapping_key_id: BorrowedBytes = .{},
};

pub const WalOpenResult = extern struct {
    handle: ?*anyopaque = null,
    next_lsn: u64 = 1,
};

/// Values 0 and 1 retain the original reposition flag encoding. Older
/// owners reject unknown modes before appending.
pub const WalAppendMode = enum(u8) { ordinary = 0, positioned = 1, synced = 2, synced_pair = 3, synced_triple = 4, synced_entries = 5, _ };
pub const wal_append_max_entries = 64;

pub const WalAppendRequest = extern struct {
    version: u32 = abi_version,
    mode: WalAppendMode = .ordinary,
    _reserved0: [3]u8 = @splat(0),
    // Pair and triple use the first frame length. Triple prefixes the
    // concatenated frames with the second frame length as a little-endian u64.
    // Synced entries use the frame count and prefix the bytes with one
    // little-endian u64 length per frame.
    expected_next_lsn: u64 = 1,
    data: BorrowedBytes = .{},
};

pub const WalAppendResult = extern struct {
    assigned_lsn: u64 = 0,
    next_lsn: u64 = 1,
};

pub const WalIdempotentAppendRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    key: BorrowedBytes = .{},
    digest: BorrowedBytes = .{},
    data: BorrowedBytes = .{},
};

pub const WalIdempotentAppendResult = extern struct {
    lsn: u64 = 0,
    appended: u8 = 0,
    _reserved0: [7]u8 = @splat(0),
};

pub const WalPositionRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    lsn: u64 = 0,
};

pub const WalScanRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    from_lsn: u64 = 0,
    max_entries: u64 = 0,
    max_bytes: u64 = 0,
};

pub const WalScanResult = extern struct {
    entries: OwnedBytes = .{},
    next_lsn: u64 = 0,
    done: u8 = 1,
    _reserved0: [7]u8 = @splat(0),
};

pub const WalSyncRequest = extern struct {
    version: u32 = abi_version,
    force: u8 = 0,
    _reserved0: [3]u8 = @splat(0),
};

pub const WalReadResult = extern struct {
    buffer: OwnedBytes = .{},
    found: u8 = 0,
    _reserved0: [7]u8 = @splat(0),
};

/// Exact provider-side WAL counters. Keep this field-for-field compatible
/// with `storage/wal.zig:WalStats`; diagnostics must not become synthetic or
/// lose their meaning merely because the WAL moved behind this ABI.
pub const WalStats = extern struct {
    append_calls: u64 = 0,
    append_batch_calls: u64 = 0,
    logical_entries: u64 = 0,
    physical_commits: u64 = 0,
    grouped_commits: u64 = 0,
    grouped_requests: u64 = 0,
    max_requests_per_commit: u64 = 0,
    max_entries_per_commit: u64 = 0,
    total_wait_ns: u64 = 0,
    total_coalesce_ns: u64 = 0,
    total_txn_open_ns: u64 = 0,
    total_put_ns: u64 = 0,
    total_commit_ns: u64 = 0,
    inner_segment_syncs: u64 = 0,
    inner_index_syncs: u64 = 0,
    post_commit_segment_syncs: u64 = 0,
    post_commit_index_syncs: u64 = 0,
};

pub const TxnId = extern struct {
    bytes: [16]u8 = @splat(0),
};

pub const TxnStatus = enum(u32) {
    pending = 0,
    committed = 1,
    aborted = 2,
};

/// One coarse media/document extraction call. Unit delivery is batched JSON
/// because extraction metadata is naturally textual and heterogeneous; the
/// callback is never invoked once per store operation or index mutation.
/// Stable stages for failures originating in the enrichment compute unit.
pub const LocalQueryDialect = query_abi.LocalQueryDialect;
pub const LocalQueryKind = query_abi.LocalQueryKind;
pub const LocalQueryOperation = query_abi.LocalQueryOperation;
pub const LocalQueryReturnMode = query_abi.LocalQueryReturnMode;
pub const LocalQueryExecutionOptions = query_abi.LocalQueryExecutionOptions;
pub const LocalQueryExecution = query_abi.QueryExecution;
pub const LocalQueryRequest = query_abi.LocalQueryRequest;

/// Process-scoped physical-storage owner. The handle owns shared caches and
/// admission state; individual table/group owners borrow it for their full
/// lifetime. A null context in `OpenRequest` retains the standalone ABI path
/// used by focused C API callers and compatibility tests.
pub const ContextStorageKind = enum(u32) {
    directory = 0,
    lite = 1,
};

pub const ContextRequest = extern struct {
    version: u32 = abi_version,
    storage_kind: ContextStorageKind = .directory,
    no_sync: u8 = 0,
    _reserved0: [7]u8 = @splat(0),
    storage_path: BorrowedBytes = .{},
    auth_storage_path: BorrowedBytes = .{},
};

/// One low-volume engine namespace used by control-plane metadata or durable
/// API sessions. User documents never cross this transaction ABI.
pub const SystemStoreOpenRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    namespace: BorrowedBytes = .{},
};

pub const SystemEntryResult = extern struct {
    key: BorrowedBytes = .{},
    value: BorrowedBytes = .{},
    present: u8 = 0,
    _reserved0: [7]u8 = @splat(0),
};

pub const SystemCursorSeek = enum(u32) {
    first = 0,
    last = 1,
    next = 2,
    previous = 3,
    at_or_after = 4,
    at_or_before = 5,
};

pub const LiteAdoptionRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    namespace: BorrowedBytes = .{},
    identity_table_id: u64 = 0,
    identity_shard_id: u64 = 0,
    identity_range_id: u64 = 0,
};

pub const LiteAdoptionProbeResult = extern struct {
    version: u32 = abi_version,
    is_embedded_artifact: u8 = 0,
    embedded_root_has_user_documents: u8 = 0,
    _reserved0: [2]u8 = @splat(0),
};

pub const ContextMaintenanceOperation = enum(u32) {
    check = 0,
    compact = 1,
    vacuum = 2,
};

pub const ContextMaintenanceStatus = extern struct {
    version: u32 = abi_version,
    check: u8 = 0,
    compact: u8 = 0,
    vacuum: u8 = 0,
    online: u8 = 0,
    asynchronous: u8 = 1,
    has_fsync: u8 = 0,
    fsync: u8 = 0,
    _reserved0: u8 = 0,
    engine: BorrowedBytes = .{},
    format: BorrowedBytes = .{},
};

pub const ContextMaintenanceRequest = extern struct {
    version: u32 = abi_version,
    operation: ContextMaintenanceOperation = .check,
    cancel_token: ?*const anyopaque = null,
};

pub const ContextMaintenanceResult = extern struct {
    version: u32 = abi_version,
    has_valid: u8 = 0,
    valid: u8 = 0,
    _reserved0: [2]u8 = @splat(0),
    /// Static machine-readable issue identifier owned by the kernel.
    issue: BorrowedBytes = .{},
    file_size: u64 = 0,
    valid_prefix_size: u64 = 0,
    reclaimable_bytes: u64 = 0,
    before_size: u64 = 0,
    after_size: u64 = 0,
    reclaimed_bytes: u64 = 0,
    live_file_count: u64 = 0,
    live_bytes: u64 = 0,
    present_mask: u16 = 0,
    _reserved1: [6]u8 = @splat(0),
};

pub const ContextCacheKindStats = extern struct {
    transient_serves: u64 = 0,
    policy_bypasses: u64 = 0,
    peak_used_bytes: u64 = 0,
    hits: u64 = 0,
    misses: u64 = 0,
    inserts: u64 = 0,
    evictions: u64 = 0,
    invalidations: u64 = 0,
    waits: u64 = 0,
    used_bytes: u64 = 0,
};

/// Process-scoped physical cache metrics. These are copied across the ABI in
/// one snapshot so control-plane observability never imports the cache owner.
pub const ContextMetricsResult = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    read_trim_bytes: u64 = 0,
    serving_wal_nodes: u64 = 0,
    serving_wal_pooled_nodes: u64 = 0,
    serving_wal_chunks: u64 = 0,
    serving_wal_replay: u64 = 0,
    serving_wal_pool: u64 = 0,
    lsm_cache_peak_used_bytes: u64 = 0,
    lsm_cache_data_block_used_bytes: u64 = 0,
    lsm_cache_data_block_peak_used_bytes: u64 = 0,
    lsm_cache_used_bytes: u64 = 0,
    lsm_cache_entry_count: u64 = 0,
    lsm_run_state: ContextCacheKindStats = .{},
    lsm_run_table_raw: ContextCacheKindStats = .{},
    lsm_run_table_index: ContextCacheKindStats = .{},
    lsm_run_table_block: ContextCacheKindStats = .{},
    lsm_run_table_physical_block: ContextCacheKindStats = .{},
    /// The context's ResourceManager is the ledger storage owners charge.
    /// Slices are indexed by the manager's slice ordinal.
    resource_memory: ContextResourceBudgetStats = .{},
    resource_slice_count: u32 = 0,
    ordinal_forward: u64 = 0,
    ordinal_reverse: u64 = 0,
    ordinal_limit: u64 = 0,
    ordinal_bypasses: u64 = 0,
    hot_posting: u64 = 0,
    idle_workspace: u64 = 0,
    probe_enabled: u64 = 0,
    probe_live: u64 = 0,
    probe_sampled: u64 = 0,
    scratch_current: [3]u64 = @splat(0),
    scratch_peak: [3]u64 = @splat(0),
    scratch_acquired: [3]u64 = @splat(0),
    scratch_declined: [3]u64 = @splat(0),
    scratch_spills: [3]u64 = @splat(0),
    file_pressured: u64 = 0,
    file_faults: u64 = 0,
    pressure_events: [20]u64 = @splat(0),
    admission_level: u64 = 0,
    file_refaults: u64 = 0,
    posting_blobs: u64 = 0,
    posting_roots: u64 = 0,
    posting_overlays: u64 = 0,
    posting_superseded: u64 = 0,
    probe_origins: [16]u64 = @splat(0),
    origin_missed: u64 = 0,
    probe_sizes: [3]u64 = @splat(0),
    probe_idle_resident: u64 = 0,
    resource_slices: [context_resource_slice_capacity]ContextResourceBudgetStats = @splat(ContextResourceBudgetStats{}),
    /// Generated inside the compiled storage context, independently of SQL
    /// connection issuers and catalog descriptors. Never supplied by a caller.
    execution_instance: [16]u8 = @splat(0),
};

pub const context_resource_slice_capacity: usize = 64;

pub const RelationLifetimeContextAction = enum(u8) { observe = 0, begin_drain = 1, _ };
pub const RelationLifetimeContextRequest = extern struct {
    version: u32 = abi_version,
    action: RelationLifetimeContextAction = .observe,
    _reserved: [3]u8 = @splat(0),
    execution_instance: [16]u8,
};
pub const RelationLifetimeContextResult = extern struct {
    version: u32 = abi_version,
    admission_closed: u8 = 0,
    _reserved: [3]u8 = @splat(0),
    execution_instance: [16]u8 = @splat(0),
    live_owners: u64 = 0,
    opening_owners: u64 = 0,
    failed_closes: u64 = 0,
    clean_digest: [32]u8 = @splat(0),
};

pub const ContextResourceBudgetStats = extern struct {
    requested_bytes: u64 = 0,
    used_bytes: u64 = 0,
    peak_bytes: u64 = 0,
    soft_limit_bytes: u64 = 0,
    hard_limit_bytes: u64 = 0,
    soft_limit_events: u64 = 0,
    hard_limit_rejections: u64 = 0,
    oversized_single_grants: u64 = 0,
    accounting_errors: u64 = 0,

    /// Project aggregate or slice counters without importing the storage
    /// implementation across this ABI. Inapplicable counters remain zero.
    pub fn fromResourceStats(stats: anytype) ContextResourceBudgetStats {
        return .{
            .used_bytes = stats.used_bytes,
            .peak_bytes = stats.peak_bytes,
            .soft_limit_bytes = stats.soft_limit_bytes,
            .hard_limit_bytes = stats.hard_limit_bytes,
            .soft_limit_events = stats.soft_limit_events,
            .hard_limit_rejections = stats.hard_limit_rejections,
            .oversized_single_grants = if (@hasField(@TypeOf(stats), "oversized_single_grants")) stats.oversized_single_grants else 0,
            .requested_bytes = if (@hasField(@TypeOf(stats), "requested_bytes")) stats.requested_bytes else 0,
            .accounting_errors = if (@hasField(@TypeOf(stats), "accounting_errors")) stats.accounting_errors else 0,
        };
    }
};

/// Process-owned data-Raft apply/projection store. Requests are deliberately
/// batch-, snapshot-, and placement-sized; no record or backend primitive
/// crosses this ABI.
pub const DataApplyOpenRequest = extern struct {
    version: u32 = abi_version,
    no_sync: u8 = 0,
    read_only: u8 = 0,
    native_source_delegate: u8 = 0,
    _reserved0: u8 = 0,
    context: ?*anyopaque = null,
    root_dir: BorrowedBytes = .{},
};

/// Local, single-group admission. A distinct entry point prevents an older
/// storage owner from ignoring the credentials and opening plaintext.
pub const ManagedDataApplyOpenRequest = extern struct {
    base: DataApplyOpenRequest,
    require_existing: u8 = 0,
    group_id: u64,
    node_scope: [16]u8,
    keyring_path: BorrowedBytes,
    wrapping_key_id: BorrowedBytes = .{},
};

/// Node-local creation or cold verification of a bound native primary.
pub const NativePrimaryPrepareRequest = extern struct {
    version: u32 = abi_version,
    create: u8,
    context: ?*anyopaque,
    metadata_incarnation: [32]u8,
    root_incarnation: [16]u8,
    group_id: u64,
    table_id: u64,
    shard_id: u64,
    range_id: u64,
    policy_id: [16]u8,
    path: BorrowedBytes,
    keyring_path: BorrowedBytes,
    range_start: BorrowedBytes,
    range_end: BorrowedBytes,
    schema_json: BorrowedBytes,
};

/// Open the exact prepared directory as an ordered data-Raft writer.
pub const NativePrimaryOpenRequest = extern struct {
    primary: NativePrimaryPrepareRequest,
    table_name: BorrowedBytes,
    lsm_root_generation: u64,
};

/// Reopen a native writer under the restore plan from its admitted metadata cut.
pub const NativePrimaryResumeRequest = extern struct {
    writer: NativePrimaryOpenRequest,
    restore_plan_digest: [32]u8,
};

/// Separate symbol and request keep previously compiled owners from accepting
/// a projected store while silently discarding its transfer authority.
pub const ScopedDataApplyOpenRequest = extern struct {
    /// Group zero requests the node-wide store, with the local scope derived
    /// inside the storage owner from the replica root's durable identity. An
    /// empty local keyring for that group selects snapshot protection only.
    managed: ManagedDataApplyOpenRequest,
    snapshot_scope: [16]u8,
    snapshot_keyring_path: BorrowedBytes,
};

/// Private node-local encrypted Lite enrollment. Keys and paths remain
/// borrowed in process. Only the signed result can leave the data node.
pub const ManagedFilePrepareRequest = extern struct {
    version: u32 = abi_version,
    has_selection_generation: u8 = 0,
    context: ?*anyopaque,
    selection_generation: u64 = 0,
    node_id: u64,
    store_id: u64,
    replica_root: BorrowedBytes,
    primary_keyring_registry: BorrowedBytes,
    field_keyring: BorrowedBytes,
    operator_secret: BorrowedBytes,
    ticket: BorrowedBytes,
};

/// Sign from an already mounted file. The caller supplies the exact current
/// ticket and the selection it will publish in its store report.
pub const ManagedFileAcknowledgeRequest = extern struct {
    version: u32 = abi_version,
    selection_generation: u64,
    ticket: BorrowedBytes,
    operator_secret: BorrowedBytes,
};

pub const ManagedFileAuthorizeRowsRequest = extern struct {
    version: u32 = abi_version,
    command: BorrowedBytes,
    token: BorrowedBytes,
};

pub const ManagedFileReadRequest = extern struct {
    version: u32 = abi_version,
    decrypt: u8 = 0,
    token: BorrowedBytes,
    key: BorrowedBytes,
    /// Absolute platform monotonic time. Borrow callbacks only during this
    /// synchronous read. The probe must stay separate from fallible checks.
    execution_deadline_ns: u64 = 0,
    has_execution_deadline: u8 = 0,
    cancellation_ctx: ?*anyopaque = null,
    cancellation_fn: ?CancellationCheckFn = null,
    checkpoint_fn: ?*const fn (?*anyopaque) callconv(.c) Status = null,
};

pub const ManagedFileReadResult = extern struct {
    found: u8 = 0,
    has_private_value: u8 = 0,
    json: OwnedBytes = .{},
    private_value: OwnedBytes = .{},
};

pub const ManagedFileRangeValue = enum(u8) { null, text, integer, boolean, _ };

pub const ManagedFileRangeCondition = extern struct {
    column: BorrowedBytes,
    collation: BorrowedBytes = .{},
    text: BorrowedBytes = .{},
    integer: i64 = 0,
    value: ManagedFileRangeValue = .null,
    comparison: u8,
};

pub const ManagedFileRangeRequest = extern struct {
    version: u32 = abi_version,
    lower_inclusive: u8 = 1,
    upper_inclusive: u8 = 1,
    token: BorrowedBytes,
    lower: BorrowedBytes = .{},
    upper: BorrowedBytes = .{},
    private_columns: ?[*]const BorrowedBytes = null,
    private_count: u32 = 0,
    conditions: ?[*]const ManagedFileRangeCondition = null,
    condition_count: u32 = 0,
    public_primary_keys: ?[*]const BorrowedBytes = null,
    public_primary_key_count: u32 = 0,
    candidate_column: BorrowedBytes = .{},
    candidate_count: u16 = 0,
    candidate_descending: u8 = 0,
    project_public: u8 = 0,
    public_columns: ?[*]const BorrowedBytes = null,
    public_count: u32 = 0,
};

pub const ManagedFileRangePosition = extern struct {
    term: u64 = 0,
    index: u64 = 0,
};

pub const ManagedFileRangeBudget = extern struct {
    version: u32 = abi_version,
    rows: u32,
    records: u32,
    output_bytes: u32,
    target_bytes: u32,
    time_ns: u64,
    token: BorrowedBytes,
};

pub const ManagedFileRangeRow = extern struct {
    key: BorrowedBytes,
    version: u64,
    public_json: BorrowedBytes,
    private_value: BorrowedBytes = .{},
    has_private_value: u8 = 0,
};

pub const ManagedFileRangeWork = extern struct {
    records_examined: u32,
    primary_lookups: u32,
    public_scores: u32,
    projected_bytes: u32,
};

/// All row bytes and work statistics are borrowed for the duration of this callback.
pub const ManagedFileRangeConsumeFn = *const fn (?*anyopaque, ?[*]const ManagedFileRangeRow, u32, u8, *const ManagedFileRangeWork) callconv(.c) Status;

pub const ManagedFileReadVersion = extern struct {
    present: u8 = 0,
    value: u64 = 0,
};

pub const ManagedFileOperationReadRequest = extern struct {
    version: u32 = abi_version,
    token: BorrowedBytes,
    applied_index: u64,
    operation: [72]u8,
};

pub const ManagedFileOperationReadResult = extern struct {
    bytes: [26]u8,
};

pub const ManagedFileApplyRowsRequest = extern struct {
    version: u32 = abi_version,
    term: u64,
    index: u64,
    command: BorrowedBytes,
};

pub const ManagedFileApplyResult = extern struct {
    digest: [32]u8 = @splat(0),
    outcome: u8 = 0,
};

pub const ManagedFileAppliedReceipt = extern struct {
    term: u64 = 0,
    index: u64 = 0,
    proof: ManagedFileApplyResult = .{},
};

pub const ManagedFileArchiveRequest = extern struct {
    version: u32 = abi_version,
    /// Both zero select a primary without an ordered receipt.
    term: u64 = 0,
    index: u64 = 0,
    destination: BorrowedBytes,
    operator_secret: BorrowedBytes,
};

pub const ManagedFileCheckpointRequest = extern struct {
    archive: ManagedFileArchiveRequest,
    group_id: u64,
    cut_term: u64,
    cut_index: u64,
    donor: u64,
    cohort: [32]u8,
    snapshot_scope: [16]u8,
    snapshot_keyring: BorrowedBytes,
};

pub const ManagedFileStageCheckpointRequest = extern struct {
    checkpoint: ManagedFileCheckpointRequest,
    primary_path: BorrowedBytes,
    primary_bytes: u64,
    primary_sha256: [32]u8,
    receipt_proof: ManagedFileApplyResult = .{},
};

/// Internal to the controlled learner handoff. No mounted primary or
/// caller-supplied file key material crosses this boundary.
pub const ManagedFileIncomingRequest = extern struct {
    authorization: BorrowedBytes,
    snapshot_registry: BorrowedBytes,
    root: BorrowedBytes,
    sealed_manifest: BorrowedBytes,
    primary_path: BorrowedBytes,
};

pub const ManagedFileStageRotationRequest = extern struct {
    checkpoint: ManagedFileCheckpointRequest,
    sequence: u64,
    ticket: BorrowedBytes,
    sealed_manifest: BorrowedBytes,
    primary_path: BorrowedBytes,
    file_key_id: BorrowedBytes,
    field_key_id: BorrowedBytes,
};

pub const ManagedFileVerifyCheckpointRequest = extern struct {
    version: u32 = abi_version,
    path: BorrowedBytes,
    operator_secret: BorrowedBytes,
};

pub const ManagedFileVerifyRotationRequest = extern struct {
    checkpoint: ManagedFileVerifyCheckpointRequest,
    file_key_id: BorrowedBytes,
    field_key_id: BorrowedBytes,
};

pub const ManagedFileWrappingDigestRequest = extern struct {
    version: u32 = abi_version,
    operator_secret: BorrowedBytes,
    digest: [32]u8,
};

/// Process-owned metadata-Raft apply/projection store. Projection requests are
/// complete control-plane reads (one list/get/stats operation), never backend
/// cursor or record-level calls.
pub const MetadataApplyOpenRequest = extern struct {
    version: u32 = abi_version,
    no_sync: u8 = 0,
    read_only: u8 = 0,
    /// The native owner must check the backing file before using a borrowed
    /// system store. The control-side store is only an opaque proxy.
    require_protected_borrowed_store: u16 = 0,
    context: ?*anyopaque = null,
    root_dir: BorrowedBytes = .{},
    /// Existing process-owned durable system keyspace. Retained by the callee.
    system_store: ?*anyopaque = null,
};

pub const ManagedMetadataApplyOpenRequest = extern struct {
    base: MetadataApplyOpenRequest,
    create_if_missing: u8 = 0,
    _reserved: [7]u8 = @splat(0),
    owner: BorrowedBytes = .{},
    keyring_path: BorrowedBytes = .{},
};

pub const MetadataApplyBatchRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    group_id: u64 = 0,
    commit_index: u64 = 0,
    entries: BorrowedBytes = .{},
};

pub const MetadataApplyGroupRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    group_id: u64 = 0,
};

/// One bounded replica-local preparation operation. No cursor or native scan
/// handle crosses this boundary. Only step carries a canonical encoded State.
pub const MetadataRelationPublicationRequest = extern struct {
    version: u32 = abi_version,
    operation: enum(u32) { step = 0, cancel = 1, close = 2, expire = 3, _ } = .step,
    group_id: u64 = 0,
    now_ns: u64 = 0,
    expected_state: BorrowedBytes = .{},
};

pub const MetadataRelationPublicationResult = extern struct {
    ready: u8 = 0,
    has_root: u8 = 0,
    _reserved: [6]u8 = @splat(0),
    applied_index: u64 = 0,
    /// Canonical Generation encoding. Zero unless has_root is one.
    root: [30]u8 = @splat(0),
};

pub const MetadataApplySnapshotRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    group_id: u64 = 0,
    commit_index: u64 = 0,
    snapshot: BorrowedBytes = .{},
};

pub const MetadataApplyPrepareSnapshotRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    group_id: u64 = 0,
    applied_index: u64 = 0,
};

pub const MetadataProjectionKind = enum(u32) {
    latest_checkpoint = 0,
    metadata_incarnation = 1,
    split_transitions = 2,
    placement_intents = 3,
    local_placement_intents = 4,
    nodes = 5,
    stores = 6,
    merge_transitions = 7,
    tables = 8,
    table = 9,
    table_transition_fence = 10,
    schema_progress = 11,
    restore_progress = 12,
    replication_source_statuses = 13,
    replication_source_status = 14,
    extension_packages = 15,
    installed_extensions = 16,
    extension_members = 17,
    extension_dependencies = 18,
    shuffle_join_leases = 19,
    ranges = 20,
    reconcile_lease = 21,
    reallocation_request = 22,
    shuffle_join_lease = 23,
    restore_job_rows = 24,
    restore_job_value = 25,
    maintenance_stats = 26,
    runtime_status_protocol_activation_version = 27,
    dense_native_storage_protocol_activation_version = 40,
    placement_version_fences = 28,
    /// Tables and ranges captured from one committed storage snapshot.
    catalog_projection = 29,
    /// Durable metadata authority and applied catalog revision.
    catalog_cursor = 30,
    active_restore_ranges = 31,
    ensure_derived_catalog_indexes = 32,
    rebuild_derived_catalog_indexes = 33,
    extension_lifecycle_delta_applied = 34,
    range = 35,
    table_drop_projection = 36,
    table_create_generation = 37,
    table_restore_admission = 38,
    verify_table_create_projection = 39,
    system_catalog = 41,
    backup_cohort = 63,
    /// Abort-only validation of a proposed initial-FK Raft command.
    fk_initial_create_preflight = 64,
    /// Exact immutable hidden-owner reservation; absent is an ordinary group.
    fk_initial_group_reservation = 65,
    backup_cohort_progress = 43,
    backup_cohorts = 44,
    restore_staging_job = 45,
    restore_staging_owner_job = 46,
    restore_staging_progress = 47,
    restore_staging_receipt = 48,
    provisioning_catalog = 49,
    relational_topology_protocol_activation_version = 50,
    resolve_table_create_identity = 51,
    standalone_command = 52,
    standalone_catalog = 53,
    standalone_revision = 54,
    replace_standalone_catalog = 55,
    flush_ha_outbox = 56,
    apply_ha_record = 57,
    export_ha_checkpoint = 58,
    import_ha_checkpoint = 59,
    migrate_standalone_restore_jobs = 60,
    restore_staging_authority_allowed = 61,
    merge_transition = 62,
    lake_index_lifecycle = 66,
    lake_index_lifecycle_work = 67,
    resolver_namespace_work = 68,
    resolver_namespace_replacement_matches = 69,
    resolver_catalog_read = 70,
    resolver_projection_valid = 71,
    // 88 and 89 are retired. Never reuse projection request numbers.
    /// Opaque binary AFSC bytes (empty = absent), unlike JSON projections.
    secret_collection = 42,
    job_state = 72,
    job_state_scan = 73,
    job_owner_count = 74,
    /// Compact lake authority, including an explicit unowned-source record.
    lake_source_owner = 75,
    /// Nonwaiting observation/reconciliation of the shared durable HA outbox.
    poll_ha_outbox = 76,
    catalog_table_projection = 77,
    native_snapshot_rows = 78,
    native_snapshot_capture = 79,
    native_root_producer_cohort = 80,
    native_root_producer_cohort_sealed = 81,
    /// Raw binary schema-publication command; read-only preflight returns JSON
    /// acceptance intent. No ASVI frame is escaped into a JSON envelope.
    schema_validation_preflight = 82,
    verify_query_catalog_indexes = 83,
    catalog_table_definition = 84,
    next_active_range_transition = 85,
    shard_placement_intents = 86,
    raft_snapshot_policy = 87,
};

pub const MetadataHABindRequest = extern struct {
    version: u32 = abi_version,
    _reserved: u32 = 0,
    /// Checked runtime_callback_abi Port; borrowed until rebind or close.
    port: ?*const anyopaque = null,
};

pub extern fn antfly_metadata_apply_store_copy_ha_checkpoint(store: ?*anyopaque, donor: ?*anyopaque) callconv(.c) Status;
pub extern fn antfly_metadata_apply_store_bind_ha(store: ?*anyopaque, request: *const MetadataHABindRequest) callconv(.c) Status;

pub const MetadataProjectionRequest = extern struct {
    version: u32 = abi_version,
    kind: MetadataProjectionKind = .latest_checkpoint,
    group_id: u64 = 0,
    arg0: u64 = 0,
    arg1: u64 = 0,
    key: BorrowedBytes = .{},
    /// Borrowed for this synchronous projection call. Deadlines use the
    /// platform monotonic clock after conversion by the importing facade.
    control: ControlledJsonOperationRequest = .{},
    /// Resolver and identity reads only. Borrowed synchronously, never
    /// retained by the provider or encoded in the request JSON.
    captured_ctx: ?*anyopaque = null,
    captured_fn: ?*const fn (?*anyopaque) callconv(.c) void = null,
};

pub const MetadataProjectionSignalKind = enum(u32) {
    table = 0,
    range = 1,
    store = 2,
    placement_intent = 3,
    reconcile_lease = 4,
    shuffle_join_lease = 5,
    split_transition = 6,
    merge_transition = 7,
    schema_progress = 8,
    restore_progress = 9,
    restore_job = 10,
    replication_source_status = 11,
    metadata_incarnation = 12,
};

pub const MetadataProjectionSignal = extern struct {
    store_reports_changed: u8 = 1,
    store_runtime_changed: u8 = 1,
    has_store_group_ids: u8 = 0,
    _report_reserved: u8 = 0,
    store_group_ids: ?[*]const u64 = null,
    store_group_ids_len: usize = 0,
    kind: MetadataProjectionSignalKind = .table,
    _reserved0: u32 = 0,
    metadata_group_id: u64 = 0,
    table_name: BorrowedBytes = .{},
    table_id: u64 = 0,
    group_id: u64 = 0,
    store_id: u64 = 0,
    node_id: u64 = 0,
};

pub const MetadataProjectionSignalFn = *const fn (
    context: ?*anyopaque,
    signal: *const MetadataProjectionSignal,
) callconv(.c) void;

pub const MetadataCommittedKeySignalFn = *const fn (
    context: ?*anyopaque,
    metadata_group_id: u64,
    key: BorrowedBytes,
) callconv(.c) void;

pub const MetadataProjectionCommitBarrierFn = *const fn (
    context: ?*anyopaque,
) callconv(.c) void;

pub const MetadataListenerRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    context: ?*anyopaque = null,
    projection_fn: ?MetadataProjectionSignalFn = null,
    committed_key_fn: ?MetadataCommittedKeySignalFn = null,
    commit_barrier_kind: MetadataProjectionSignalKind = .table,
    has_commit_barrier_kind: u8 = 0,
    _reserved1: [3]u8 = @splat(0),
    before_projection_commit_fn: ?MetadataProjectionCommitBarrierFn = null,
    after_projection_commit_fn: ?MetadataProjectionCommitBarrierFn = null,
};

/// One complete local replica-root provisioning round. The JSON envelope owns
/// the hosted group IDs plus projected table/range records; all physical DB,
/// restore, schema, index, enrichment, and resolver work remains in the kernel.
pub const MetadataReplicaRootReconcileRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    context: ?*anyopaque = null,
    replica_root_dir: BorrowedBytes = .{},
    metadata_group_id: u64 = 0,
    request_json: BorrowedBytes = .{},
};

pub const MetadataProvisionSummary = extern struct {
    groups_considered: u64 = 0,
    dbs_opened: u64 = 0,
    indexes_added: u64 = 0,
    indexes_removed: u64 = 0,
    indexes_pending: u64 = 0,
    enrichments_added: u64 = 0,
    enrichments_updated: u64 = 0,
    enrichments_removed: u64 = 0,
    resolvers_added: u64 = 0,
    resolvers_updated: u64 = 0,
    resolvers_removed: u64 = 0,
};

pub const DataApplyBatchRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    group_id: u64 = 0,
    commit_index: u64 = 0,
    entries: BorrowedBytes = .{},
};

/// Inspect or publish one committed identified data entry. The serialized
/// Raft apply lane owns the entry between these two calls.
pub const DataApplyIdentifiedRequest = extern struct {
    version: u32 = abi_version,
    operation: u8 = 0,
    result: [5]u8 = @splat(0),
    _reserved: [6]u8 = @splat(0),
    group_id: u64 = 0,
    term: u64 = 0,
    index: u64 = 0,
    entry: BorrowedBytes = .{},
};

pub const DataApplyIdentifiedResult = extern struct {
    version: u32 = abi_version,
    decision: u8 = 0,
    result: [5]u8 = @splat(0),
    _reserved: [2]u8 = @splat(0),
};

pub const DataApplySnapshotRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    group_id: u64 = 0,
    commit_index: u64 = 0,
    snapshot: BorrowedBytes = .{},
};

pub const DataApplyPrepareSnapshotRequest = extern struct {
    pub const retain_source_history: u32 = 1;
    pub const quepaxa_portable_native: u32 = 2;

    version: u32 = abi_version,
    flags: u32 = 0,
    group_id: u64 = 0,
    applied_index: u64 = 0,
};

pub const DataApplyStageCohortRequest = extern struct {
    version: u32 = abi_version,
    group_id: u64,
    term: u64,
    index: u64,
    projection: BorrowedBytes,
    projection_bytes: u64,
    projection_sha256: [32]u8,
};

pub const DataApplyPreparedSnapshotResult = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    path: OwnedBytes = .{},
    size: u64 = 0,
    application_manifest: OwnedBytes = .{},
};

pub const DataApplyGroupRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    group_id: u64 = 0,
};

pub const DataApplyGroupsRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    group_ids: ?[*]const u64 = null,
    group_count: u64 = 0,

    pub fn slice(self: DataApplyGroupsRequest) ?[]const u64 {
        if (self.group_count == 0) return &.{};
        const ptr = self.group_ids orelse return null;
        return ptr[0..@intCast(self.group_count)];
    }
};

pub const DataApplyLatestResult = extern struct {
    version: u32 = abi_version,
    present: u8 = 0,
    _reserved0: [3]u8 = .{ 0, 0, 0 },
    commit_index: u64 = 0,
    entry_count: u64 = 0,
    normal_entry_count: u64 = 0,
    admin_entry_count: u64 = 0,
    last_entry_term: u64 = 0,
    last_entry_index: u64 = 0,
};

pub const DataApplyProjectionKind = enum(u32) {
    observe_split_control = 0,
    current_range = 1,
    group_state_page = 2,
    split_deltas_page = 3,
    capture_verified_handoff_metadata = 4,
    current_merge_source = 5,
    current_merge_receiver = 6,
    group_state_keys_page = 7,
    topology_rejection = 8,
    merge_membership = 9,
    /// Raw retained normal entry; after_sequence=index, through_sequence=term.
    committed_normal_entry = 10,
    quepaxa_work_assignment = 11,
    /// after_sequence=cut, through_sequence=completed apply, after_key=plan digest.
    verify_raft_return_receipts = 12,
    /// after_key=bounded return receipt lookup envelope.
    raft_return_receipt = 13,
    /// Verify the same receipt set and the published native primary.
    /// Managed transfer hosts require after_key=plan || approved receipt digest.
    verify_native_raft_return = 14,
    /// after_sequence=cut, after_key=approved import origin.
    verify_native_raft_import = 15,
    observe_batch_admission = 16,
    /// after_sequence=index, through_sequence=term, after_key=exact projected entry.
    statement_route = 17,
    /// Read the installed cut after log compaction. Never authorizes apply.
    statement_baseline = 18,
    /// Validate prospective handoff at next position without changing state.
    check_statement_successor = 19,
    /// Recheck the exact retained entry and return its validated split lineage.
    statement_predecessor = 20,
    /// The two borrowed ranges carry the bounded ciphertext and its
    /// witness. after_sequence is the cut, after_key the approval metadata.
    prepare_native_return = 21,
    /// Recheck a staged image against cut, term and
    /// after_key=plan || approved receipt digest.
    verify_staged_native_return = 22,
    /// after_sequence=accepted compact index, through_sequence=snapshot index.
    compact_snapshot_history = 23,
    /// Exact term, index and encoded entry of rejected ordinary rows.
    reject_statement_rows = 24,
};

/// The former reserved word selects the verified directory policy. Ordinary
/// snapshots leave the cut, plan and expected receipts zero.
pub const DataApplyCheckpointKind = enum(u32) {
    native_return = 0,
    directory = 1,
    _,
};

/// Borrowed synchronously while checking a protected Raft checkpoint.
/// The reader reports EOF with zero and failure with a count above capacity.
pub const DataApplyReturnCheckpoint = extern struct {
    version: u32 = abi_version,
    kind: DataApplyCheckpointKind = .native_return,
    group_id: u64,
    cut: u64,
    plan: [32]u8,
    expected_receipts: [32]u8,
    index: u64,
    term: u64,
    payload_len: u64,
    manifest: BorrowedBytes,
    context: ?*anyopaque,
    read: ?*const fn (?*anyopaque, [*]u8, usize) callconv(.c) usize,
};

/// One bounded projection read. Fields unused by `kind` must remain zero.
/// Variable-sized results use the versioned binary projection-wire contract.
pub const DataApplyProjectionRequest = extern struct {
    version: u32 = abi_version,
    kind: DataApplyProjectionKind = .observe_split_control,
    group_id: u64 = 0,
    after_sequence: u64 = 0,
    through_sequence: u64 = 0,
    max_entries: u64 = 0,
    max_bytes: u64 = 0,
    expected: DataApplyLatestResult = .{},
    root_incarnation_le: [16]u8 = @splat(0),
    range_start: BorrowedBytes = .{},
    range_end: BorrowedBytes = .{},
    after_key: BorrowedBytes = .{},
};

pub const DataApplyReconcileState = enum(u32) {
    advanced = 0,
    reconciled = 1,
    handoff = 2,
};

/// Reconcile one authoritative resident table owner into its data-Raft
/// projection. Both physical owners stay inside the compiled kernel.
pub const DataApplyReconcileRequest = extern struct {
    version: u32 = abi_version,
    capture_handoff: u8 = 0,
    _reserved0: [3]u8 = @splat(0),
    group_id: u64 = 0,
    max_page_entries: u64 = 0,
    max_page_bytes: u64 = 0,
    expected: DataApplyLatestResult = .{},
};

pub const DataApplyReconcileResult = extern struct {
    version: u32 = abi_version,
    state: DataApplyReconcileState = .advanced,
    handoff_metadata: OwnedBytes = .{},
};

/// One complete local range-transition phase. The distributed runtime owns
/// admission, ordering, and metadata decisions; the compiled storage kernel
/// owns every physical DB and data-Raft projection operation for the phase.
pub const LocalTransitionAction = enum(u32) {
    observe_split = 0,
    prepare_split_source = 1,
    start_split_source = 2,
    bootstrap_split_destination = 3,
    catch_up_split_destination = 4,
    finalize_split_source = 5,
    rollback_split = 6,
    observe_merge = 7,
    accept_merge_receiver = 8,
    catch_up_merge_receiver = 9,
    finalize_merge = 10,
    rollback_merge = 11,
};

pub const LocalTransitionPhase = enum(u32) {
    prepare = 0,
    bootstrap_peer = 1,
    replay_deltas = 2,
    cutover_ready = 3,
    finalized = 4,
    rolling_back = 5,
    rolled_back = 6,
};

pub const LocalTransitionResultKind = enum(u32) {
    none = 0,
    split = 1,
    merge = 2,
};

/// Complete immutable table and identity contract for one synchronous phase.
/// `primary_owner` is the split source or merge donor; `secondary_owner` is
/// the split destination or merge receiver.
pub const LocalTransitionRequest = extern struct {
    version: u32 = abi_version,
    action: LocalTransitionAction = .observe_split,
    transition_id: u64 = 0,
    attempt_epoch: u64 = 0,
    primary_group_id: u64 = 0,
    secondary_group_id: u64 = 0,
    table_id: u64 = 0,
    source_identity_shard_id: u64 = 0,
    source_identity_range_id: u64 = 0,
    target_identity_shard_id: u64 = 0,
    target_identity_range_id: u64 = 0,
    allow_doc_identity_reassignment: u8 = 0,
    has_source_range_end: u8 = 0,
    _reserved0: [6]u8 = @splat(0),
    table_name: BorrowedBytes = .{},
    schema_json: BorrowedBytes = .{},
    indexes_json: BorrowedBytes = .{},
    split_key: BorrowedBytes = .{},
    source_range_end: BorrowedBytes = .{},
};

/// Scalar transition observation. Variable-size state remains kernel-owned;
/// the control plane receives only the facts needed by its state machine.
pub const LocalTransitionResult = extern struct {
    version: u32 = abi_version,
    kind: LocalTransitionResultKind = .none,
    phase: LocalTransitionPhase = .prepare,
    has_source_split_phase: u8 = 0,
    source_split_phase: u8 = 0,
    bootstrapped: u8 = 0,
    replay_required: u8 = 0,
    replay_caught_up: u8 = 0,
    cutover_ready: u8 = 0,
    peer_ready_for_reads: u8 = 0,
    receiver_accepts_donor_range: u8 = 0,
    allow_doc_identity_reassignment: u8 = 0,
    _reserved0: [6]u8 = @splat(0),
    primary_group_id: u64 = 0,
    secondary_group_id: u64 = 0,
    primary_delta_sequence: u64 = 0,
    secondary_delta_sequence: u64 = 0,
    receiver_identity_table_id: u64 = 0,
    receiver_identity_shard_id: u64 = 0,
    receiver_identity_range_id: u64 = 0,
};

pub const TransactionRecoveryResolveFn = *const fn (
    ?*anyopaque,
    *const TxnId,
    BorrowedBytes,
    TxnStatus,
    u64,
) callconv(.c) Status;
/// External resolution carries the canonical fixed-width decision admission.
pub const TransactionRecoveryResolveExternalFn = *const fn (
    ?*anyopaque,
    *const TxnId,
    BorrowedBytes,
    TxnStatus,
    u64,
    BorrowedBytes,
) callconv(.c) Status;
pub const TransactionRecoveryOwnsFn = *const fn (?*anyopaque, BorrowedBytes) callconv(.c) u8;
pub const TransactionRecoveryAcknowledgeFn = *const fn (
    ?*anyopaque,
    *const TxnId,
    BorrowedBytes,
    BorrowedBytes,
) callconv(.c) Status;
pub const TransactionRecoveryAcknowledgeManyFn = *const fn (
    ?*anyopaque,
    *const TxnId,
    BorrowedBytes,
    ?[*]const BorrowedBytes,
    usize,
) callconv(.c) Status;
pub const TransactionRecoveryCleanupFn = *const fn (
    ?*anyopaque,
    *const TxnId,
    BorrowedBytes,
    u64,
    u64,
) callconv(.c) Status;

/// Distributed control callbacks retained by a live owner for transaction
/// recovery. Callback byte slices are borrowed only for each synchronous call.
pub const TransactionRecoveryCompletionFn = *const fn (?*anyopaque, BorrowedBytes) callconv(.c) Status;
/// On success a null context skips the record. Otherwise mutation callbacks
/// receive the scoped context until close_scope_fn releases it.
pub const TransactionRecoveryOpenScopeFn = *const fn (?*anyopaque, u64, BorrowedBytes, *?*anyopaque) callconv(.c) Status;
pub const TransactionRecoveryCloseScopeFn = *const fn (*anyopaque) callconv(.c) void;

pub const TransactionRecoveryConfig = extern struct {
    enabled: u8 = 0,
    lease_owned: u8 = 0,
    replicated_metadata: u8 = 0,
    _reserved0: u8 = 0,
    _reserved1: u32 = 0,
    interval_ms: u64 = 30_000,
    cutoff_ns: u64 = 5 * 60 * 1_000_000_000,
    callback_ctx: ?*anyopaque = null,
    owner_id: BorrowedBytes = .{},
    resolve_participant_fn: ?TransactionRecoveryResolveFn = null,
    owns_recovery_fn: ?TransactionRecoveryOwnsFn = null,
    acknowledge_participant_fn: ?TransactionRecoveryAcknowledgeFn = null,
    acknowledge_participants_fn: ?TransactionRecoveryAcknowledgeManyFn = null,
    cleanup_transaction_fn: ?TransactionRecoveryCleanupFn = null,
    resolve_external_participant_fn: ?TransactionRecoveryResolveExternalFn = null,
    enqueue_completion_fn: ?TransactionRecoveryCompletionFn = null,
    completion_ctx: ?*anyopaque = null,
    open_scope_fn: ?TransactionRecoveryOpenScopeFn = null,
    close_scope_fn: ?TransactionRecoveryCloseScopeFn = null,
    // Separate context survives replacement of callback_ctx by a scoped
    // recovery owner. Both arguments are borrowed only during submission.
    timeline_ctx: ?*anyopaque = null,
    enqueue_timeline_fn: ?*const fn (?*anyopaque, *const StatementParticipantRequest, *const StatementParticipantResult, u64) callconv(.c) Status = null,
};

/// One candidate entity borrowed for a synchronous resolution callback.
/// The consumer must copy either byte slice before returning if it retains it.
pub const ResolutionCandidateConsumeFn = *const fn (
    ?*anyopaque,
    BorrowedBytes,
    BorrowedBytes,
) callconv(.c) Status;
pub const ResolutionCandidateGetFn = *const fn (
    ?*anyopaque,
    BorrowedBytes,
    BorrowedBytes,
    ?*anyopaque,
    ResolutionCandidateConsumeFn,
) callconv(.c) Status;
pub const ResolutionCandidateScanPrefixFn = *const fn (
    ?*anyopaque,
    BorrowedBytes,
    BorrowedBytes,
    u64,
    ?*anyopaque,
    ResolutionCandidateConsumeFn,
) callconv(.c) Status;
pub const ResolutionCandidateNearestFn = *const fn (
    ?*anyopaque,
    BorrowedBytes,
    BorrowedBytes,
    ?[*]const f32,
    u64,
    u64,
    ?*anyopaque,
    ResolutionCandidateConsumeFn,
) callconv(.c) Status;

pub const ResolutionCandidateGetManyFn = *const fn (?*anyopaque, BorrowedBytes, ?[*]const BorrowedBytes, u64, ?*anyopaque, ResolutionCandidateConsumeFn) callconv(.c) Status;
pub const ResolutionCandidateBeginBatchFn = *const fn (?*anyopaque, ?[*]const BorrowedBytes, u64, *ResolutionCandidateConfig) callconv(.c) Status;
pub const ResolutionCandidateBoundTableFn = *const fn (?*anyopaque, BorrowedBytes, *BorrowedBytes) callconv(.c) Status;
pub const ResolutionCandidateReleaseFn = *const fn (?*anyopaque) callconv(.c) void;

pub const ResolutionCandidateConfig = extern struct {
    /// Same-toolchain native view, guarded by a runtime TypeContract before
    /// reconstruction. Retains batching, binding, adjudication, and caches.
    /// Source callbacks and context must outlive every opened owner and batch.
    native_view: BorrowedBytes = .{},
    native_view_contract: BorrowedBytes = .{},
    callback_ctx: ?*anyopaque = null,
    get_fn: ?ResolutionCandidateGetFn = null,
    scan_prefix_fn: ?ResolutionCandidateScanPrefixFn = null,
    nearest_fn: ?ResolutionCandidateNearestFn = null,
    get_many_fn: ?ResolutionCandidateGetManyFn = null,
    begin_batch_fn: ?ResolutionCandidateBeginBatchFn = null,
    /// Borrowed until the batch release callback; never retained past it.
    bound_table_fn: ?ResolutionCandidateBoundTableFn = null,
    release_fn: ?ResolutionCandidateReleaseFn = null,
};

pub const EntityUpsert = extern struct {
    table: BorrowedBytes = .{},
    storage_table: BorrowedBytes = .{},
    key: BorrowedBytes = .{},
    doc_json: BorrowedBytes = .{},
    delete: u8 = 0,
    skip_if_missing: u8 = 0,
};
pub const EntityUpsertFn = *const fn (
    ?*anyopaque,
    BorrowedBytes,
    BorrowedBytes,
    BorrowedBytes,
) callconv(.c) Status;
pub const EntityUpsertBatchFn = *const fn (
    ?*anyopaque,
    ?[*]const EntityUpsert,
    u64,
) callconv(.c) Status;

pub const EntitySupportsCurationFn = *const fn (?*anyopaque, *u8) callconv(.c) Status;

pub const EntitySinkConfig = extern struct {
    callback_ctx: ?*anyopaque = null,
    upsert_fn: ?EntityUpsertFn = null,
    upsert_batch_fn: ?EntityUpsertBatchFn = null,
    supports_curation_fn: ?EntitySupportsCurationFn = null,
    acquire_work_fn: ?*const fn (?*anyopaque, u64, *ArtifactWorkToken) callconv(.c) Status = null,
    upsert_owned_batch_fn: ?*const fn (?*anyopaque, u64, BorrowedBytes, BorrowedBytes, *const ArtifactWorkToken, ?[*]const EntityUpsert, u64) callconv(.c) Status = null,
};

pub const PromotionOwnerFn = *const fn (?*anyopaque, u64) callconv(.c) u8;

/// Distributed resolution/promotion callbacks retained by a live owner. All
/// bytes are borrowed only for a synchronous callback; no allocator crosses
/// the compiled-storage boundary.
pub const NativeAuthorityFn = *const fn (?*const anyopaque) callconv(.c) u8;

pub const coordinated_ttl_page_capacity = 128;
pub const CoordinatedTtlCandidate = extern struct {
    key: BorrowedBytes,
    row_version: u64,
    ttl_timestamp_ns: u64,
    expected_content_digest: [32]u8,
};
pub const CoordinatedTtlRequest = extern struct {
    table_id: u64,
    group_id: u64,
    schema_version: u32,
    ttl_duration_ns: u64,
    ttl_field: BorrowedBytes,
    observed_at_unix_ns: u64,
    grace_period_ns: u64,
    candidates: ?[*]const CoordinatedTtlCandidate,
    candidate_count: u32,
};
/// Synchronous bounded ownership transfer, not the expiration transaction.
/// Zero accepts the page. Any other value leaves it eligible for retry.
/// The receiver must clone all borrowed bytes before returning acceptance.
pub const CoordinatedTtlEnqueueFn = *const fn (?*anyopaque, *const CoordinatedTtlRequest) callconv(.c) u8;

/// Receives one response of a context call; bytes are borrowed for the
/// duration of the callback only.
pub const ContextConsumeFn = *const fn (?*anyopaque, BorrowedBytes) callconv(.c) Status;
/// One context-dependency host operation (see storage/db/context_host_json.zig
/// for `op` and the JSON request/response shapes) for the owner of
/// `group_id`/`table_name`. Must not reenter the owner synchronously except
/// for `propose`, which returns once the command applied on this replica.
pub const ContextCallFn = *const fn (
    ctx: ?*anyopaque,
    op: u32,
    group_id: u64,
    table_name: BorrowedBytes,
    request: BorrowedBytes,
    consume_ctx: ?*anyopaque,
    consume: ContextConsumeFn,
) callconv(.c) Status;

pub const ContextHooksConfig = extern struct {
    callback_ctx: ?*anyopaque = null,
    call_fn: ?ContextCallFn = null,
};

pub const ArtifactDispatchReceipt = extern struct {
    pub const State = enum(u8) { active, abandoned, ordered, upload, _ };
    pub const Applied = extern struct {
        index: u64 = 0,
        term: u64 = 0,
    };
    pub const Observation = extern struct {
        index: u64 = 0,
        term: u64 = 0,
        state: State = .active,

        pub fn resolvedBy(self: Observation, applied: Applied) bool {
            // Advancing through the index settles the attempt regardless of
            // which entry won. An applied higher-term prefix also rules out
            // an older suffix even when it ends before the old index.
            return self.index != 0 and applied.index != 0 and (applied.index >= self.index or
                (self.term != 0 and applied.term > self.term));
        }
    };

    ctx: ?*anyopaque = null,
    observe_fn: ?*const fn (?*anyopaque, *Observation) callconv(.c) void = null,
    release_fn: ?*const fn (?*anyopaque) callconv(.c) void = null,

    pub fn observe(self: ArtifactDispatchReceipt) ?Observation {
        const callback = self.observe_fn orelse return null;
        var observation: Observation = .{};
        callback(self.ctx, &observation);
        return observation;
    }

    pub fn abandoned(self: ArtifactDispatchReceipt) bool {
        const observed = self.observe() orelse return false;
        return observed.state == .abandoned;
    }

    pub fn release(self: ArtifactDispatchReceipt) void {
        if (self.release_fn) |callback| callback(self.ctx);
    }
};

/// Opaque shard work authority captured by the host before production.
/// An all-zero value signals that the host supplied no token.
pub const ArtifactWorkToken = [104]u8;
pub const ArtifactWorkHooks = extern struct {
    acquire: ?*const fn (?*anyopaque, u64, *ArtifactWorkToken) callconv(.c) Status = null,
    enqueue: ?*const fn (?*anyopaque, u64, *const [24]u8, BorrowedBytes, *const ArtifactWorkToken, *ArtifactDispatchReceipt) callconv(.c) Status = null,
};

pub const RuntimeHooksConfig = extern struct {
    /// Borrowed until close joins the owner's workers. Only the registry
    /// advances this word, and only for this exact installed descriptor.
    artifact_catalog_revision: ?*const u64 = null,
    artifact_publication_ctx: ?*anyopaque = null,
    /// Zero means queue admission only. Native producers must observe their
    /// durable receipt before reporting output or coverage as complete.
    artifact_publication_enqueue_fn: ?*const fn (?*anyopaque, u64, *const [24]u8, BorrowedBytes) callconv(.c) Status = null,
    /// Returns an owned handle to this exact queue attempt. It does not
    /// certify ordered apply. A null handle leaves the result unknown.
    artifact_publication_enqueue_tracked_fn: ?*const fn (?*anyopaque, u64, *const [24]u8, BorrowedBytes, *ArtifactDispatchReceipt) callconv(.c) Status = null,
    /// Nonblocking local Raft apply watermark for the dispatcher's group.
    artifact_publication_applied_fn: ?*const fn (?*anyopaque, u64, *ArtifactDispatchReceipt.Applied) callconv(.c) void = null,
    native_authority_ctx: ?*const anyopaque = null,
    native_authority_fn: ?NativeAuthorityFn = null,
    resolution_candidates: ResolutionCandidateConfig = .{},
    entity_sink: EntitySinkConfig = .{},
    promotion_owner_ctx: ?*anyopaque = null,
    promotion_owner_fn: ?PromotionOwnerFn = null,
    coordinated_ttl_ctx: ?*anyopaque = null,
    coordinated_ttl_enqueue_fn: ?CoordinatedTtlEnqueueFn = null,
    /// Context-source dependencies across groups and tables (Raft owners).
    context: ContextHooksConfig = .{},
    artifact_work: ArtifactWorkHooks = .{},
    context_replication: BorrowedBytes = .{},
    context_replication_contract: BorrowedBytes = .{},
};

/// Unspecified legacy callers retain the persisted table policy. Explicit
/// policies are installed before loading indexes and checked against disk.
pub const DenseEmbeddingStorage = enum(u32) {
    persisted = 0,
    primary_lsm = 1,
    vector_store = 2,
    _,
};

/// One synchronous committed target advance, before write acknowledgement.
/// Names and JSON are borrowed for this call only; the callback must not
/// reenter the owner. Empty JSON means unknown scope; `[]` means known empty.
/// Allocation failure must deliver unknown scope, never drop the fence.
/// The context remains borrowed until owner close has drained its callbacks.
pub const TargetAdvanceFn = *const fn (
    ctx: ?*anyopaque,
    table_name: BorrowedBytes,
    group_id: u64,
    sequence: u64,
    has_sequence: u8,
    identities_json: BorrowedBytes,
) callconv(.c) void;

/// Schedules a status observation; it must not reenter the owner. No target
/// debt is created for receiver-local completion or runtime-only changes.
pub const StatusChangedFn = *const fn (
    ctx: ?*anyopaque,
    table_name: BorrowedBytes,
) callconv(.c) void;

/// Record a group for audit without reentering storage. Only a new durable
/// repair can supersede an existing audit or its backoff.
pub const RepairDebtFn = *const fn (
    ctx: ?*anyopaque,
    table_name: BorrowedBytes,
    group_id: u64,
    created: u8,
) callconv(.c) void;

pub const TargetObserver = extern struct {
    ctx: ?*anyopaque = null,
    notify: ?TargetAdvanceFn = null,
    status_changed: ?StatusChangedFn = null,
    repair_debt: ?RepairDebtFn = null,

    pub fn active(self: TargetObserver) bool {
        return self.notify != null or self.status_changed != null or self.repair_debt != null;
    }
};

pub const RestoreAdmission = extern struct {
    required: u8 = 0,
    _reserved: [7]u8 = @splat(0),
    backup_id: BorrowedBytes = .{},
    location: BorrowedBytes = .{},
    snapshot_path: BorrowedBytes = .{},
    artifact_sha256: BorrowedBytes = .{},
    native_manifest_size_bytes: u64 = 0,
    native_manifest_sha256: BorrowedBytes = .{},
};

pub const OwnerCatalogMode = enum(u8) {
    descriptor = 0,
    /// Existing durable catalog only, unpublished and without autonomous
    /// replay/derived workers. No schema/index/bootstrap hints are accepted.
    durable_only = 1,
    /// Signed metadata Boot recovery, with an exact old primary stamp and no
    /// autonomous producer/replay workers. Ordinary opens cannot set its guard.
    lifetime_recovery = 2,
    _,
};

pub const OpeningLookup = *const fn (?*anyopaque, *const JsonOperationRequest, *VersionedOwnedBytes) callconv(.c) Status;

pub const OpeningLookupObserver = extern struct {
    ctx: ?*anyopaque = null,
    // A null function withdraws the capability and drains its borrowers
    // synchronously before the opening owner's stack frame can unwind.
    change: ?*const fn (?*anyopaque, ?*anyopaque, ?OpeningLookup) callconv(.c) void = null,
};

pub const OpenRequest = extern struct {
    pub const GraphReplay = extern struct {
        term: u64,
        index: u64,
        covered: u8 = 0,
    };

    version: u32 = abi_version,
    _reserved0: u32 = 0,
    context: ?*anyopaque = null,
    path: BorrowedBytes = .{},
    table_name: BorrowedBytes = .{},
    group_id: u64 = 0,
    lsm_root_generation: u64 = 0,
    has_identity_namespace: u8 = 0,
    _reserved1: [7]u8 = @splat(0),
    identity_table_id: u64 = 0,
    identity_shard_id: u64 = 0,
    identity_range_id: u64 = 0,
    schema_json: BorrowedBytes = .{},
    indexes_json: BorrowedBytes = .{},
    dense_embedding_storage: DenseEmbeddingStorage = .persisted,
    /// Metadata-bound local lifetime and real host/boot admission. These are
    /// private native-owner fields, never public row-request options.
    sql_persistence_json: BorrowedBytes = .{},
    sql_persistence_context_json: BorrowedBytes = .{},
    persistence_boot_json: BorrowedBytes = .{},
    /// Exact private metadata-authorized hidden owner bootstrap. Never set by
    /// ordinary public catalog opens; durable scope is checked before adoption.
    restore_bootstrap_json: BorrowedBytes = .{},
    initial_child_bootstrap_json: BorrowedBytes = .{},
    restore_cancel_recovery: u8 = 0,
    restore_ha_replay: u8 = 0,
    /// Immutable native ownership domain; not inferred from the first row or
    /// from a caller-supplied source control request. 1 = Raft, 2 = native.
    online_source_authority: u8 = 1,
    /// This owner is being opened to apply an entry whose catalog descriptor
    /// may predate the configuration already persisted by this replica.
    /// 2 additionally prepares missing graph indexes for exact mutation replay.
    historical_raft_apply: u8 = 0,
    /// Exact ordered graph replay, borrowed through open. A covered entry
    /// still goes through ordered apply for its original outcome.
    graph_replay: ?*GraphReplay = null,
    /// Optional result: the physical owner opened for exact topology control
    /// while current-catalog index reconciliation remains fence-deferred.
    owner_catalog_deferred_out: ?*u8 = null,
    /// Set when a current descriptor names a graph that could not yet be installed.
    missing_graph_index_out: ?*u8 = null,
    catalog_mode: OwnerCatalogMode = .descriptor,
    /// This shard derives LEANN graph changes from its ordered log.
    replicated_leann: u8 = 0,
    _restore_reserved: [2]u8 = @splat(0),
    target_observer: TargetObserver = .{},
    transaction_recovery: TransactionRecoveryConfig = .{},
    runtime_hooks: RuntimeHooksConfig = .{},
    has_initial_range: u8 = 0,
    initial_range_start: BorrowedBytes = .{},
    initial_range_end: BorrowedBytes = .{},
    initial_range_control: ControlledJsonOperationRequest = .{},
    restore: RestoreAdmission = .{},
    /// Immutable owner-local verifier for authenticated, statement-scoped
    /// row-policy principal proofs. Absent for Lite and legacy runtimes, which
    /// must reject active-policy reads and writes rather than assume a role.
    /// Dedicated SQL preparation USER grant verifier; never public RLS auth.
    sql_preparation_secret: BorrowedBytes = .{},
    sql_preparation_issuer: BorrowedBytes = .{},
    row_policy_authority_secret: BorrowedBytes = .{},
    row_policy_authority_issuer: BorrowedBytes = .{},
    opening_lookup: OpeningLookupObserver = .{},
};

pub const JsonOperationRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    table_name: BorrowedBytes = .{},
    request_json: BorrowedBytes = .{},
};

pub const StatementParticipantRequest = extern struct {
    version: u32 = abi_version,
    table_name: BorrowedBytes = .{},
    group_id: u64,
    lineage: [16]u8,
    domain: [16]u8,
    id: [16]u8,
    /// Borrowed output for local visibility waits only. Participant results
    /// also cross peers, where an owner-local journal offset is meaningless.
    local_replay_sequence: ?*u64 = null,
    /// Separate from peer-roster proofs. Only logical is returned for
    /// this branch. Borrowed for the duration of the synchronous call.
    external_authority: ?*const [88]u8 = null,
    /// Optional local-only result. A peer's pending phase cannot attest
    /// to this owner's producer, intent and retention state.
    ordinary_begin: ?*u8 = null,
};

pub const StatementParticipantResult = extern struct {
    /// Identical validation for local ABI and authenticated peer replies.
    pub fn validate(self: *const @This(), group_id: u64) !void {
        const std = @import("std");
        if (self.phase == .absent) {
            if (!std.meta.eql(self.*, @This(){})) return error.InvalidTimelineDecision;
            return;
        }
        if (self.count > self.groups.len or self.ordinal >= self.count or self.groups[self.ordinal] != group_id or self.timestamp == 0 or self.certified > 1) return error.InvalidTimelineDecision;
        if (self.created_at != 0 and self.phase != .begun and self.phase != .prepared) return error.InvalidTimelineDecision;
        if (self.certified != 0 and (self.ordinal != 0 or (self.phase != .committed and self.phase != .aborted))) return error.InvalidTimelineDecision;
        if (self.retired > 1 or (self.retired != 0 and
            ((self.ordinal == 0 and self.certified == 0) or (self.phase != .committed and self.phase != .aborted)))) return error.InvalidTimelineDecision;
        for (self.groups[0..self.count], 0..) |member, i| {
            if (member == 0 or std.mem.indexOfScalar(u64, self.groups[0..i], member) != null) return error.InvalidTimelineDecision;
        }
        for (self.groups[self.count..]) |member| if (member != 0) return error.InvalidTimelineDecision;
        const explicit = self.crossTable();
        var distinct = false;
        for (&self.lineages, 0..) |*lineage, i| {
            const present = !std.mem.allEqual(u8, lineage, 0);
            if (present != (explicit and i < self.count)) return error.InvalidTimelineDecision;
            if (present and !std.meta.eql(lineage.*, self.lineages[0])) distinct = true;
        }
        if (explicit and !distinct) return error.InvalidTimelineDecision;
        const instant = std.mem.readInt(u128, &self.logical, .big);
        switch (self.phase) {
            .prepared, .committed => if (instant == 0 or instant == std.math.maxInt(u128)) return error.InvalidTimelineDecision,
            .begun, .aborted => if (instant != 0) return error.InvalidTimelineDecision,
            else => return error.InvalidTimelineDecision,
        }
    }

    pub fn crossTable(self: *const @This()) bool {
        return !@import("std").mem.allEqual(u8, &self.lineages[0], 0);
    }

    pub fn requireLineage(self: *const @This(), group: u64, local: [16]u8) !void {
        try self.validate(group);
        if (self.crossTable() and !@import("std").meta.eql(self.lineages[self.ordinal], local))
            return error.InvalidTimelineOwner;
    }

    pub fn sameRoster(self: *const @This(), other: anytype) bool {
        const std = @import("std");
        return self.count == other.count and std.mem.eql(u64, &self.groups, &other.groups) and
            std.mem.eql(u8, std.mem.asBytes(&self.lineages), std.mem.asBytes(&other.lineages));
    }

    pub const Phase = enum(u32) { absent, begun, prepared, committed, aborted, _ };

    phase: Phase = .absent,
    ordinal: u32 = 0,
    count: u32 = 0,
    certified: u32 = 0,
    retired: u32 = 0,
    groups: [64]u64 = @splat(0),
    /// All zero for a roster in the receiving table's own timeline.
    lineages: [64][16]u8 = @splat(@splat(0)),
    timestamp: u64 = 0,
    logical: [16]u8 = @splat(0),
    created_at: u64 = 0,
};

pub extern fn antfly_storage_owner_statement_participant(owner: ?*anyopaque, request: *const StatementParticipantRequest, result: *StatementParticipantResult) callconv(.c) Status;

pub const StatementProgressRequest = extern struct {
    version: u32 = abi_version,
    operation: enum(u32) { binding, probe, install, verify_install, predecessor, replay_probe, check_successor, row_clock, history_probe, _ } = .binding,
    table_name: BorrowedBytes = .{},
    group_id: u64 = 0,
    lineage: [16]u8 = @splat(0),
    domain: [16]u8 = @splat(0),
    term: u64 = 0,
    index: u64 = 0,
    predecessor: u64 = 0,
    baseline: [16]u8 = @splat(0),
    bounds: [32]u8 = @splat(0),
    client_key: ?*const [32]u8 = null,
};

/// row_clock returns the last committed row time in last. All receipt and
/// close fields stay zero so it cannot pass ordinary progress validation.
pub const StatementProgressResult = extern struct {
    root: [16]u8 = @splat(0),
    table_id: u64 = 0,
    shard_id: u64 = 0,
    range_id: u64 = 0,
    term: u64 = 0,
    index: u64 = 0,
    last: [16]u8 = @splat(0),
    closed: [16]u8 = @splat(0),
    client_history: [33]u8 = @splat(0),
};

/// A transition probe may return a sealed head. Keep the ordinary
/// progress ABI unchanged so a writer cannot mistake it for admission.
pub const StatementParentResult = extern struct {
    progress: StatementProgressResult = .{},
    plan: [32]u8 = @splat(0),
    bounds: [32]u8 = @splat(0),
    copy: [32]u8 = @splat(0),
    drain: [16]u8 = @splat(0),
};

/// Internal Raft apply boundary. The host authenticates the complete
/// transition cover. The mounted owner validates its own evidence again.
pub const StatementSuccessorRequest = extern struct {
    header: StatementProgressRequest = .{},
    count: u32 = 0,
    // One-based retained parent slot. Zero denotes a split endpoint.
    retained: u32 = 0,
    parents: [2]Parent = @splat(.{}),
    copy: Copy = .{},
    producer: Producer = .{},

    // Present only for the source. An empty end means an unbounded parent.
    split_key: BorrowedBytes = .{},
    original_end: BorrowedBytes = .{},

    pub const Producer = extern struct {
        transition: u64 = 0,
        table: u64 = 0,
        donor_group: u64 = 0,
        receiver_group: u64 = 0,
        donor_shard: u64 = 0,
        donor_range: u64 = 0,
        receiver_shard: u64 = 0,
        receiver_range: u64 = 0,
    };

    pub const Parent = extern struct {
        domain: [16]u8 = @splat(0),
        term: u64 = 0,
        index: u64 = 0,
        last: [16]u8 = @splat(0),
        closed: [16]u8 = @splat(0),
        plan: [32]u8 = @splat(0),
        bounds: [32]u8 = @splat(0),
        copy: [32]u8 = @splat(0),
    };
    pub const Copy = extern struct {
        transition: u64 = 0,
        attempt: u64 = 0,
        source: u64 = 0,
        destination: u64 = 0,
        sequence: u64 = 0,
    };
};

pub extern fn antfly_storage_owner_statement_successor(owner: ?*anyopaque, request: *const StatementSuccessorRequest, result: *StatementProgressResult) callconv(.c) Status;

pub extern fn antfly_storage_owner_statement_parent(owner: ?*anyopaque, request: *const StatementProgressRequest, result: *StatementParentResult) callconv(.c) Status;

pub extern fn antfly_storage_owner_statement_progress(owner: ?*anyopaque, request: *const StatementProgressRequest, result: *StatementProgressResult) callconv(.c) Status;

/// Internal ordered apply only. The fence comes from the descriptor
/// lease at this position, independently of the replicated stamp.
pub const StatementAtRaftEntryRequest = extern struct {
    /// Only the isolated storage executor may request bounded writer
    /// admission. All other entry request types still require zero.
    pub const worker_flag: u32 = 1;
    entry: ReplicatedBatchAtRaftEntryRequest = .{},
    fence_json: BorrowedBytes = .{},
    stamp: [128]u8 = @splat(0),
    /// Optional borrowed output. Zero for metadata and duplicate delivery.
    local_row_commit: ?*[16]u8 = null,
    client: ?*const ClientReceipt = null,

    pub const ClientReceipt = extern struct { key: [32]u8, digest: [32]u8 };
};

pub extern fn antfly_storage_owner_statement_at_raft_entry(owner: ?*anyopaque, request: *const StatementAtRaftEntryRequest) callconv(.c) Status;

/// One committed data-Raft mutation. The log identity is persisted atomically
/// with the document mutation so replay after a crash is idempotent even for
/// non-idempotent transforms and transaction state transitions.
pub const ReplicatedBatchAtRaftEntryRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    table_name: BorrowedBytes = .{},
    request_json: BorrowedBytes = .{},
    raft_term: u64 = 0,
    raft_index: u64 = 0,
};

pub const TimestampedBatchAtRaftEntryRequest = extern struct {
    entry: ReplicatedBatchAtRaftEntryRequest = .{},
    committed_at_ns: i64 = 0,
};

pub extern fn antfly_storage_owner_timestamped_batch_at_raft_entry(owner: ?*anyopaque, request: *const TimestampedBatchAtRaftEntryRequest) callconv(.c) Status;

/// Metadata-authorized hidden-child control on a native owner. This is a
/// local operation receipt, never a data-Raft entry or source watermark.
pub const NativeInitialChildControlRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    table_name: BorrowedBytes = .{},
    request_json: BorrowedBytes = .{},
    operation_term: u64 = 0,
    operation_index: u64 = 0,
};

pub const NativeFkGenerationControlRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    table_name: BorrowedBytes = .{},
    request_json: BorrowedBytes = .{},
};

/// Private compiled-owner entry point. The receiving server independently
/// obtains metadata permission; this bounded observation is read-only and
/// contains only facts from one actual Raft owner snapshot.
pub const RaftIndexOwnerObservationRequest = extern struct {
    pub const operation: u32 = 1;
    version: u32 = abi_version,
    table_name: BorrowedBytes = .{},
    identity_json: BorrowedBytes = .{},
    control: ControlledJsonOperationRequest = .{},
};

pub extern fn antfly_storage_owner_raft_index_observation_json(
    owner: ?*anyopaque,
    request: *const RaftIndexOwnerObservationRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

/// Private compiled-owner entry point. The receiving server independently
/// authenticates the coordinator and obtains a fresh metadata owner decision.
/// Admission supplies raw immutable inputs; physical IDs are chosen locally.
pub const NativeIndexOwnerOperation = enum(u32) { admit = 1, fence = 2, reserve = 3, inspect = 4, receipt = 5, cancel_intent = 6, cancel_cleanup = 7, cancel_gc_page = 8, cancel_admit = 9, cancel_fence = 10, cancel_reserve = 11, cancel_inspect = 12, cancel_claim_gc_page = 13, claims = 14, build = 15, source = 16, consume = 17, install = 18, release = 19, cancel_complete = 20, cancel_release = 21, _ };

/// Read-only preparation; accepts raw bounded immutable inputs, not physical
/// IDs or caller positions. The result neither reserves nor admits a job.
pub const RaftIndexOwnerPreparationRequest = extern struct {
    pub const operation: u32 = 2;
    version: u32 = abi_version,
    table_name: BorrowedBytes = .{},
    admission_json: BorrowedBytes = .{},
    manifest: BorrowedBytes = .{},
    control: ControlledJsonOperationRequest = .{},
};

pub extern fn antfly_storage_owner_raft_index_preparation_json(
    owner: ?*anyopaque,
    request: *const RaftIndexOwnerPreparationRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;
/// Read-only bounded page preparation or retained progress. No apply cut or
/// permission bit crosses this boundary; consensus proposal is server-owned.
pub const RaftIndexOwnerBuildRequest = extern struct {
    pub const operation: u32 = 3;
    version: u32 = abi_version,
    prepare: u32 = 1,
    table_name: BorrowedBytes = .{},
    request_json: BorrowedBytes = .{},
    /// Mode 2 performs a bounded root-local audit; only its receiving server
    /// supplies this local signing-root scope, never a public RPC body.
    audit_root_json: BorrowedBytes = .{},
    control: ControlledJsonOperationRequest = .{},
};
pub extern fn antfly_storage_owner_raft_index_build_json(
    owner: ?*anyopaque,
    request: *const RaftIndexOwnerBuildRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;
pub const RaftIndexOwnerSourceRequest = extern struct {
    pub const operation: u32 = 4;
    version: u32 = abi_version,
    consumed_only: u8 = 0,
    _reserved: [3]u8 = @splat(0),
    table_name: BorrowedBytes = .{},
    identity_json: BorrowedBytes = .{},
    control: ControlledJsonOperationRequest = .{},
};
pub extern fn antfly_storage_owner_raft_index_source_json(
    owner: ?*anyopaque,
    request: *const RaftIndexOwnerSourceRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;
pub const RaftIndexOwnerClaimsRequest = extern struct {
    pub const operation: u32 = 5;
    version: u32 = abi_version,
    table_name: BorrowedBytes = .{},
    command_json: BorrowedBytes = .{},
    control: ControlledJsonOperationRequest = .{},
};
pub extern fn antfly_storage_owner_raft_index_claims_json(
    owner: ?*anyopaque,
    request: *const RaftIndexOwnerClaimsRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;
pub const RaftIndexOwnerLifecycleRequest = extern struct {
    pub const operation: u32 = 6;
    version: u32 = abi_version,
    prepare: u32 = 1,
    table_name: BorrowedBytes = .{},
    request_json: BorrowedBytes = .{},
    audit_root_json: BorrowedBytes = .{},
    control: ControlledJsonOperationRequest = .{},
};
pub extern fn antfly_storage_owner_raft_index_lifecycle_json(owner: ?*anyopaque, request: *const RaftIndexOwnerLifecycleRequest, out_response: *OwnedBytes, out_failure: *FailureIdentity) callconv(.c) Status;

pub const NativeIndexOwnerControlRequest = extern struct {
    version: u32 = abi_version,
    operation: NativeIndexOwnerOperation,
    table_name: BorrowedBytes = .{},
    request_json: BorrowedBytes = .{},
    /// Raw immutable inputs for admission; bounded host-selected AuditRoot
    /// JSON for validation/installation. Remote callers never select this filesystem scope.
    manifest: BorrowedBytes = .{},
    /// Used by bounded build/source/consume/install operations; callbacks are never retained.
    control: ControlledJsonOperationRequest = .{},
};

pub const RaftIndexOwnerCancellationRequest = extern struct {
    pub const operation: u32 = 7;
    version: u32 = abi_version,
    prepare: u32 = 1,
    table_name: BorrowedBytes = .{},
    request_json: BorrowedBytes = .{},
    control: ControlledJsonOperationRequest = .{},
};
pub extern fn antfly_storage_owner_raft_index_cancellation_json(owner: ?*anyopaque, request: *const RaftIndexOwnerCancellationRequest, out_response: *OwnedBytes, out_failure: *FailureIdentity) callconv(.c) Status;

pub extern fn antfly_storage_owner_native_index_control_json(
    owner: ?*anyopaque,
    request: *const NativeIndexOwnerControlRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

/// Trusted committed-entry ingress only. Command bytes carry no position;
/// term/index are supplied by the applying state machine, never ordinary RPC.
pub const RaftSchemaOwnerApplyRequest = extern struct {
    pub const operation: u32 = 3;
    version: u32 = abi_version,
    _reserved: u32 = 0,
    table_name: BorrowedBytes = .{},
    command: BorrowedBytes = .{},
    term: u64 = 0,
    index: u64 = 0,
    control: ControlledJsonOperationRequest = .{},
};
pub extern fn antfly_storage_owner_apply_raft_schema_control(
    owner: ?*anyopaque,
    request: *const RaftSchemaOwnerApplyRequest,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

/// Control-lane preparation owns all retained command data and pins the exact
/// owner generation. Only one outstanding preparation per owner is admitted.
/// Call destroy on the control lane BEFORE closing/releasing that owner. The
/// prepare request's callbacks are borrowed only for the prepare invocation.
pub const RaftSchemaOwnerPreparationResult = extern struct {
    version: u32 = abi_version,
    _reserved: u32 = 0,
    prepared: ?*anyopaque = null,
    root_generation: u64 = 0,
    physical_root_incarnation_le: [16]u8 = @splat(0),
};
pub extern fn antfly_storage_owner_prepare_raft_schema_control(
    owner: ?*anyopaque,
    request: *const RaftSchemaOwnerApplyRequest,
    out_prepared: *RaftSchemaOwnerPreparationResult,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

pub const RaftSchemaOwnerPreparedApplyRequest = extern struct {
    pub const operation: u32 = 4;
    version: u32 = abi_version,
    _reserved: u32 = 0,
    prepared: ?*anyopaque = null,
    /// Must match the actual committed entry used for preparation. A ticket
    /// cannot be rebound to a different entry, owner, or physical generation.
    term: u64 = 0,
    index: u64 = 0,
    control: ControlledJsonOperationRequest = .{},
};
pub extern fn antfly_storage_owner_apply_prepared_raft_schema_control(
    owner: ?*anyopaque,
    request: *const RaftSchemaOwnerPreparedApplyRequest,
    out_failure: *FailureIdentity,
) callconv(.c) Status;
/// Idempotent for stale/foreign IDs. Waits for entered apply invocations;
/// potentially large prepared-buffer destruction never runs on node progress.
pub extern fn antfly_storage_owner_destroy_raft_schema_preparation(prepared: ?*anyopaque) callconv(.c) void;

/// Read-only native schema progress. No caller-selected root, receipt position,
/// publication flag or opaque mutation payload is accepted by this port.
pub const NativeSchemaOwnerObservationRequest = extern struct {
    version: u32 = abi_version,
    table_name: BorrowedBytes = .{},
    binding_json: BorrowedBytes = .{},
    control: ControlledJsonOperationRequest = .{},
};
pub extern fn antfly_storage_owner_native_schema_observation_json(
    owner: ?*anyopaque,
    request: *const NativeSchemaOwnerObservationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

/// Actual committed owner observation; no request watermark or root identity.
/// ABI 98 also decodes the terminal schema-publication release control.
pub const RaftSchemaOwnerObservationRequest = extern struct {
    pub const operation: u32 = 8;
    version: u32 = abi_version,
    table_name: BorrowedBytes = .{},
    binding_json: BorrowedBytes = .{},
    control: ControlledJsonOperationRequest = .{},
};
pub extern fn antfly_storage_owner_raft_schema_observation_json(
    owner: ?*anyopaque,
    request: *const RaftSchemaOwnerObservationRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

/// Trusted native owner control. Descriptor and raw immutable payload are
/// separate so schema-sized inputs never become JSON/base64 byte arrays.
/// Empty page payload asks the owner to prepare one bounded page locally.
pub const NativeSchemaOwnerControlRequest = extern struct {
    pub const operation: u32 = 9;
    version: u32 = abi_version,
    records: u32 = 1024,
    time_ns: u64 = 5_000_000,
    table_name: BorrowedBytes = .{},
    descriptor_json: BorrowedBytes = .{},
    payload: BorrowedBytes = .{},
    control: ControlledJsonOperationRequest = .{},
};
/// Read-only independently compiled candidate and actual owner cut. Raw ASVI
/// inputs are separate from the bounded descriptor, never JSON/base64 arrays.
pub const SchemaOwnerPreparationRequest = extern struct {
    pub const operation: u32 = 10;
    version: u32 = abi_version,
    table_name: BorrowedBytes = .{},
    descriptor_json: BorrowedBytes = .{},
    inputs: BorrowedBytes = .{},
    control: ControlledJsonOperationRequest = .{},
};
/// Read-only preparation of a deterministic Raft page/debt command. No term,
/// index, row payload or caller-selected commit position is accepted.
pub const SchemaOwnerProposalRequest = extern struct {
    pub const operation: u32 = 12;
    version: u32 = abi_version,
    records: u32 = 1024,
    time_ns: u64 = 5_000_000,
    table_name: BorrowedBytes = .{},
    descriptor_json: BorrowedBytes = .{},
    control: ControlledJsonOperationRequest = .{},
};
pub const SchemaOwnerProposalResult = extern struct {
    version: u32 = abi_version,
    _reserved: u32 = 0,
    root_generation: u64 = 0,
    physical_root_incarnation_le: [16]u8 = @splat(0),
    /// Owned raw ASVR bytes, not JSON/base64. Empty means reconciliation has
    /// no outstanding page; the caller must reobserve, never invent progress.
    command: OwnedBytes = .{},
};
pub extern fn antfly_storage_owner_prepare_schema_proposal(
    owner: ?*anyopaque,
    request: *const SchemaOwnerProposalRequest,
    out_response: *SchemaOwnerProposalResult,
    out_failure: *FailureIdentity,
) callconv(.c) Status;
pub extern fn antfly_storage_owner_schema_preparation_json(
    owner: ?*anyopaque,
    request: *const SchemaOwnerPreparationRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;
/// Bounded full-image audit. Only the trusted owner adapter selects the local
/// signing root; raw immutable inputs never become JSON/base64 byte arrays.
pub const SchemaOwnerAuditRequest = extern struct {
    pub const operation: u32 = 11;
    version: u32 = abi_version,
    records: u32 = 1024,
    time_ns: u64 = 5_000_000,
    table_name: BorrowedBytes = .{},
    binding_json: BorrowedBytes = .{},
    inputs: BorrowedBytes = .{},
    signing_root_dir: BorrowedBytes = .{},
    signing_root_incarnation_le: [16]u8 = @splat(0),
    control: ControlledJsonOperationRequest = .{},
};
pub extern fn antfly_storage_owner_schema_audit_json(
    owner: ?*anyopaque,
    request: *const SchemaOwnerAuditRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_native_schema_control_json(
    owner: ?*anyopaque,
    request: *const NativeSchemaOwnerControlRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_native_fk_generation_control_json(
    owner: ?*anyopaque,
    request: *const NativeFkGenerationControlRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

/// Complete offline HA-seed operations that must remain beside physical DB
/// restore/validation code. Values are append-only because they are recorded
/// in `FailureIdentity.operation` for cross-unit diagnostics.
pub const HASeedOperation = enum(u32) {
    activate = 100,
    validate_activated_generation = 101,
    prune_activated_generations = 102,
};

/// Private owner discovery is physical metadata, not public catalog routing.
pub const HiddenRestoreRequest = extern struct {
    version: u32 = abi_version,
    operation: enum(u32) {
        read_bootstrap = 0,
        capture_snapshot = 1,
        capture_public_snapshot = 2,
        read_initial_child = 3,
        cancel_initial_child_retirement = 4,
        inspect_native_root = 5,
        replace_native_empty = 6,
        /// The snapshot token is a canonical binary initial FK retirement
        /// ticket. Never accept a namespace alone, even for a missing table.
        inspect_initial_child_retirement = 7,
        /// Returns the exact stored restore cursor bytes for a live encrypted
        /// native primary, or an empty buffer before admission.
        read_native_progress = 8,
    },
    context: ?*anyopaque = null,
    path: BorrowedBytes = .{},
    table_name: BorrowedBytes = .{},
    table_id: u64 = 0,
    scope: [32]u8 = @splat(0),
    snapshot_token: BorrowedBytes = .{},
    destination_root: BorrowedBytes = .{},
    native_inspection_json: BorrowedBytes = .{},
    native_image_json: BorrowedBytes = .{},
};

pub extern fn antfly_storage_owner_hidden_restore_json(owner: ?*anyopaque, request: *const HiddenRestoreRequest, out_result: *OwnedBytes) Status;

/// The request JSON is borrowed for one synchronous coarse operation. Its
/// schema is the corresponding `storage/hot_standby/seed_activation.zig` request type;
/// no allocator, Zig error union, or storage handle crosses the ABI.
pub const HASeedJsonRequest = extern struct {
    version: u32 = abi_version,
    operation: HASeedOperation,
    request_json: BorrowedBytes = .{},
};

pub const HASeedValidationResult = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    checkpoint_lsn: u64 = 0,
};

/// One already-merged hit borrowed for a synchronous coarse aggregation
/// operation. The kernel reads `stored_data` only for the duration of the call.
pub const AggregationHit = extern struct {
    stored_data: BorrowedBytes = .{},
};

/// Complete aggregation fold input. Expected semantic failures are returned
/// as distinct `Status` values; `internal` is reserved for unexpected defects.
pub const AggregationRequest = extern struct {
    version: u32 = abi_version,
    total_hits: u32 = 0,
    aggregations_json: BorrowedBytes = .{},
    context_json: BorrowedBytes = .{},
    hits: ?[*]const AggregationHit = null,
    hit_count: u64 = 0,
    execution_deadline_ns: u64 = 0,
    has_execution_deadline: u8 = 0,
    cancellation_ctx: ?*anyopaque = null,
    cancellation_fn: ?CancellationCheckFn = null,
};

/// Synchronous coarse dispatch of one generated document-artifact child range.
/// The JSON bytes are borrowed only for the callback and encode the value-only
/// child-range batch contract. Returning an error leaves the provider's durable
/// outbox entry intact so a later batch can retry it.
pub const DocumentChildRangeDispatchFn = *const fn (
    ?*anyopaque,
    u64,
    BorrowedBytes,
) callconv(.c) Status;

pub const BatchJsonOperationRequest = extern struct {
    version: u32 = abi_version,
    receipt_only: u32 = 0,
    table_name: BorrowedBytes = .{},
    request_json: BorrowedBytes = .{},
    document_child_range_dispatch_ctx: ?*anyopaque = null,
    document_child_range_dispatch_fn: ?DocumentChildRangeDispatchFn = null,
    client: ?*const StatementAtRaftEntryRequest.ClientReceipt = null,
    cancellation_ctx: ?*anyopaque = null,
    cancellation_fn: ?CancellationCheckFn = null,
};

/// Synchronous ordinary-document transport. Payload bytes stay with the
/// caller; the provider owns descriptor scratch and the returned response.
/// Advanced/internal commands continue to use their existing operation APIs.
pub const BorrowedDocumentWrite = extern struct {
    key: BorrowedBytes,
    document_json: BorrowedBytes,
};

pub const BorrowedDocumentBatchRequest = extern struct {
    version: u32 = abi_version,
    sync_level: enum(u32) { propose = 0, write = 1, full_text = 2, enrichments = 3, full_index = 4, _ } = .write,
    table_name: BorrowedBytes = .{},
    writes: ?[*]const BorrowedDocumentWrite = null,
    write_count: u64 = 0,
    deletes: ?[*]const BorrowedBytes = null,
    delete_count: u64 = 0,
    timestamp_ns: u64 = 0,
};

pub const BorrowedBatchOperation = enum(u32) {
    validate = 0x42420001,
    commit = 0x42420002,
    response = 0x42420003,
};

/// Replace the catalog-owned physical schema/index contract on one resident
/// group owner. Both byte slices are borrowed for this synchronous call.
pub const ConfigureRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    table_name: BorrowedBytes = .{},
    schema_json: BorrowedBytes = .{},
    indexes_json: BorrowedBytes = .{},
};

pub const ReconcileState = enum(u32) {
    complete = 0,
    repair_pending = 1,
    busy = 2,
    degraded = 3,
    restore_repair_pending = 4,
};

/// Advance one bounded schema/index/restore desired-state quantum. The target
/// index is optional; an empty slice reconciles the complete table contract.
/// A staged request requires a successful publication callback before any
/// mutation. Older owners reject this request version before inspecting it.
pub const staged_reconcile_version = abi_version ^ 0x4000_0000;
/// A shared inspection must never fall through to ordinary configuration.
pub const inspect_reconcile_version = abi_version ^ 0x2000_0000;
/// Never let a backup-only drain fall through to ordinary index repair.
pub const backup_repair_version = abi_version ^ 0x1000_0000;

pub const ReconcileRequest = extern struct {
    version: u32 = abi_version,
    advance_index_repair: u8 = 0,
    repair_only: u8 = 0,
    _reserved0: [2]u8 = .{ 0, 0 },
    table_name: BorrowedBytes = .{},
    schema_json: BorrowedBytes = .{},
    indexes_json: BorrowedBytes = .{},
    target_index_name: BorrowedBytes = .{},
    repair_controls: RepairControls = .{},
};

/// Borrowed for one synchronous repair call. Callback state is never retained
/// by the physical owner; durable progress belongs to the repair intent.
pub const RepairControls = extern struct {
    context: ?*anyopaque = null,
    cancelled: ?CancellationCheckFn = null,
    yield_requested: ?CancellationCheckFn = null,
    activation_allowed: ?CancellationCheckFn = null,
    owner_epoch: u64 = 0,
    capacity_domain_lo: u64 = 0,
    capacity_domain_hi: u64 = 0,
    estimated_candidate_bytes: u64 = 0,
    max_activation_gap_sequences: u64 = 200,
    max_convergence_rounds: u32 = 32,
    replica_local_only: u8 = 0,
    max_activation_pause_ms: u64 = 250,
};

pub const ReconcileResult = extern struct {
    version: u32 = abi_version,
    state: ReconcileState = .complete,
    indexes_added: u64 = 0,
    indexes_removed: u64 = 0,
    indexes_pending: u64 = 0,
    repair_discovered: u64 = 0,
    repair_attempted: u64 = 0,
    repair_repaired: u64 = 0,
    repair_remaining: u64 = 0,
    repair_terminal: u64 = 0,
    repair_paused: u64 = 0,
    repair_busy: u64 = 0,
    repair_disk_waits: u64 = 0,
    repair_continuation: u64 = 0,
    next_retry_at_ms: u64 = 0,
    restore_repair_attempted: u64 = 0,
    restore_repair_progressed: u64 = 0,
    restore_repair_pending: u64 = 0,
};

/// A distinct version keeps older owners from acknowledging an ordinary
/// write probe without validating the queued producer's catalog authority.
/// request_json contains only the bounded publication Authority.
pub const plan_admission_version = abi_version ^ 0x1000_0000;

pub const WriteAdmissionRequest = extern struct {
    version: u32 = abi_version,
    /// Ordinary document inputs must enter after producer authority is
    /// active. Pressure-only probes, catalog work and replay leave this zero.
    document_input: u32 = 0,
    table_name: BorrowedBytes = .{},
    /// Empty probes return the compiled owner's grouping capability without
    /// serializing or parsing ordinary writes on tables that have no groups.
    request_json: BorrowedBytes = .{},
    execution_deadline_ns: u64 = 0,
    has_execution_deadline: u8 = 0,
    cancellation_ctx: ?*anyopaque = null,
    cancellation_fn: ?CancellationCheckFn = null,
};

pub const TableRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    table_name: BorrowedBytes = .{},
};

/// Whole-DB maintenance operations. Each invocation crosses the compiled
/// boundary once and performs at most one bounded storage quantum.
pub const MaintenanceAction = enum(u32) {
    inspect = 0,
    inspect_best_effort = 1,
    lsm_step = 2,
    lsm_step_best_effort = 3,
    dense_posting_idle = 4,
    prepare_ha_seed_snapshot = 5,
    publish_dense_checkpoints = 6,
    vector_block_idle = 7,
    capture_ha_seed_snapshot = 8,
};

pub const MaintenanceRequest = extern struct {
    version: u32 = abi_version,
    action: u32 = @backingInt(MaintenanceAction.inspect),
    table_name: BorrowedBytes = .{},
    deadline_ns: u64 = 0,
    snapshot_token: BorrowedBytes = .{},
    destination_root: BorrowedBytes = .{},
};

pub const MaintenanceResult = extern struct {
    published: u64 = 0,
    busy: u8 = 0,
    deferred: u8 = 0,
    version: u32 = abi_version,
    progressed: u8 = 0,
    has_next_wake_delay: u8 = 0,
    _reserved0: [2]u8 = @splat(0),
    dense_steps: u64 = 0,
    dense_scanned: u64 = 0,
    maintenance_score: u64 = 0,
    next_wake_delay_ns: u64 = 0,
};

pub const max_retention_participants_bytes: usize = 1024 * 1024;
pub const TransactionStatusRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    table_name: BorrowedBytes = .{},
    txn_id: TxnId = .{},
    /// Private exact existing-participant owner, fixed canonical 88 bytes.
    external_owner: BorrowedBytes = .{},
    include_retention: u32 = 0,
    _reserved1: u32 = 0,
    retention_group_id: u64 = 0,
    retention_native_pin: BorrowedBytes = .{},
};

pub const TransactionStatusResult = extern struct {
    version: u32 = abi_version,
    status: TxnStatus = .pending,
    retention_included: u32 = 0,
    coordinator: u32 = 0,
    prepared: u32 = 0,
    intents_resolved: u32 = 0,
    participant_count: u32 = 0,
    _reserved0: u32 = 0,
    participants_json: OwnedBytes = .{},
};

pub const BulkProgressPhase = enum(u32) {
    begin = 0,
    split = 1,
    publish = 2,
    complete = 3,
};

pub const BulkProgress = extern struct {
    phase: BulkProgressPhase,
    _reserved0: u32 = 0,
    publish_window: u64 = 0,
    split_steps: u64 = 0,
    deferred_leaf_splits: u64 = 0,
    elapsed_ns: u64 = 0,
};

pub const BulkProgressFn = *const fn (?*anyopaque, *const BulkProgress) callconv(.c) void;
pub const BulkAdmissionFn = *const fn (?*anyopaque) callconv(.c) Status;

pub const BulkFinishRequest = extern struct {
    version: u32 = abi_version,
    compact: u8 = 1,
    flush: u8 = 0,
    has_max_deferred_l0_runs: u8 = 0,
    has_max_foreground_compaction_input_bytes: u8 = 0,
    has_max_foreground_compaction_ns: u8 = 0,
    has_max_deferred_hbc_leaf_splits_per_publish: u8 = 0,
    has_max_deferred_hbc_leaf_split_members_per_publish: u8 = 0,
    has_bulk_rebuild_hbc_leaf_min_members: u8 = 0,
    _reserved0: [4]u8 = .{ 0, 0, 0, 0 },
    table_name: BorrowedBytes = .{},
    max_deferred_l0_runs: u64 = 0,
    max_foreground_compaction_steps: u64 = 0,
    max_foreground_compaction_input_bytes: u64 = 0,
    max_foreground_compaction_ns: u64 = 0,
    max_deferred_hbc_leaf_splits_per_publish: u64 = 0,
    max_deferred_hbc_leaf_split_members_per_publish: u64 = 0,
    bulk_rebuild_hbc_leaf_min_members: u64 = 0,
    callback_ctx: ?*anyopaque = null,
    progress_fn: ?BulkProgressFn = null,
    admission_fn: ?BulkAdmissionFn = null,
};

pub const SyncLevel = enum(u32) {
    propose = 0,
    write = 1,
    full_text = 2,
    enrichments = 3,
    full_index = 4,
    /// Internal read barrier after an applied quorum ReadState. Requires
    /// a target. This is never an acknowledgement level for mutations.
    quorum_read = 5,
};

/// Fixed visibility target, borrowed across bounded waits. A later slice
/// cannot chase new writes or reuse a target after physical owner replacement.
/// captured=1 retains the source cut; captured=2 retains its accepted publication
/// cut. The owner advances that phase atomically before yielding its lease.
pub const SyncTarget = extern struct {
    root_incarnation_le: [16]u8 = @splat(0),
    sequence: u64 = 0,
    deadline_ns: u64 = 0,
    captured: u8 = 0,

    /// An applied owner may have supplied its exact source sequence. Never
    /// reset the deadline or the publication cut when a lease yields.
    pub fn capture(self: *@This(), root: u128, head: u64, deadline: u64) !void {
        const mem = @import("std").mem;
        const expected = mem.readInt(u128, &self.root_incarnation_le, .little);
        if (self.captured > 2 or ((self.captured != 0 or self.sequence != 0 or expected != 0) and expected != root))
            return error.StorageKernelOwnerStaleDescriptor;
        if (self.captured != 0) return;
        if (self.sequence != 0 and (root == 0 or self.sequence > head)) return error.StorageKernelOwnerStaleDescriptor;
        mem.writeInt(u128, &self.root_incarnation_le, root, .little);
        if (self.sequence == 0) self.sequence = head;
        self.deadline_ns = deadline;
        self.captured = 1;
    }
};

pub const SyncRequest = extern struct {
    target: ?*SyncTarget = null,
    cancellation_ctx: ?*anyopaque = null,
    cancellation_fn: ?CancellationCheckFn = null,
    version: u32 = abi_version,
    sync_level: u32 = @backingInt(SyncLevel.write),
    table_name: BorrowedBytes = .{},
};

/// Borrowed logical HA record. The scalar values intentionally mirror the
/// versioned HA envelope without exposing a storage-owned Zig enum or layout
/// across the compiled boundary.
pub const HAReplicationRecordRequest = extern struct {
    version: u32 = abi_version,
    flags: u32 = 0,
    table_name: BorrowedBytes = .{},
    record_kind: u16 = 0,
    payload_codec: u16 = 0,
    _reserved0: u32 = 0,
    cluster_id: u64 = 0,
    shard_id: u64 = 0,
    table_id: u64 = 0,
    timeline_id: u64 = 0,
    epoch: u64 = 0,
    lsn: u64 = 0,
    previous_lsn: u64 = 0,
    commit_timestamp_ns: i64 = 0,
    payload: BorrowedBytes = .{},
};

pub const BackupFormat = enum(u32) {
    native = 0,
    portable = 1,
};

/// Materialize one complete local shard backup through the resident owner.
/// The caller retains reservation, remote transport, and manifest publication;
/// all byte slices are borrowed only for this synchronous operation.
pub const BackupRequest = extern struct {
    version: u32 = abi_version,
    format: u32 = @backingInt(BackupFormat.native),
    table_name: BorrowedBytes = .{},
    backup_root: BorrowedBytes = .{},
    backup_id: BorrowedBytes = .{},
    cohort_json: BorrowedBytes = .{},
    sealed_handle_json: BorrowedBytes = .{},
    execution_deadline_ns: u64 = 0,
    has_execution_deadline: u8 = 0,
    cancellation_ctx: ?*anyopaque = null,
    cancellation_fn: ?CancellationCheckFn = null,
};

pub const BackupPinReclaimRequest = extern struct {
    control: ControlledJsonOperationRequest,
    replica_root: BorrowedBytes,
    group_id: u64,
};

/// Pin the exact qualified receipt. A zero term and index select an empty
/// primary receipt. The storage owner must outlive the returned handle.
pub const NativePrimaryBackupPinRequest = extern struct {
    version: u32 = abi_version,
    table_name: BorrowedBytes = .{},
    document_term: u64 = 0,
    document_index: u64 = 0,
};

/// Destination and wrapping keyring are local operator paths.
pub const NativePrimaryBackupWriteRequest = extern struct {
    version: u32 = abi_version,
    backup_id: BorrowedBytes = .{},
    output_path: BorrowedBytes = .{},
    wrapping_keyring_path: BorrowedBytes = .{},
    execution_deadline_ns: u64 = @import("std").math.maxInt(u64),
    cancellation_ctx: ?*anyopaque = null,
    cancellation_fn: ?CancellationCheckFn = null,
};

pub const NativePrimaryBackupArtifact = extern struct {
    size_bytes: u64 = 0,
    sha256: [32]u8 = @splat(0),
};

pub const SnapshotPrepareRequest = extern struct {
    version: u32 = abi_version,
    /// Formerly reserved. Zero retains the local Raft projection layout.
    replicated_leann: u32 = 0,
    path: BorrowedBytes = .{},
    table_name: BorrowedBytes = .{},
    group_id: u64 = 0,
    lsm_root_generation: u64 = 0,
    identity_table_id: u64 = 0,
    identity_shard_id: u64 = 0,
    identity_range_id: u64 = 0,
    schema_json: BorrowedBytes = .{},
    indexes_json: BorrowedBytes = .{},
    encoded_snapshot: BorrowedBytes = .{},
    projection_store: ?*anyopaque = null,
    expected_applied_index: u64 = 0,
    // Trusted local context and catalog bounds, independent of transfer bytes.
    raft_context: ?*anyopaque = null,
    range_start: BorrowedBytes = .{},
    range_end: BorrowedBytes = .{},
};

pub const QuePaxaEnrollmentPrepareRequest = extern struct {
    snapshot: SnapshotPrepareRequest,
    context: ?*anyopaque = null,
    range_start: BorrowedBytes = .{},
    range_end: BorrowedBytes = .{},
    witness: BorrowedBytes = .{},
    committed_term: u64 = 0,
};

/// Coarse local backup-restore request. The manifest is a complete JSON value
/// and every byte slice is borrowed for the synchronous prepare/reconcile call.
pub const RestorePrepareRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    cancellation_ctx: ?*anyopaque = null,
    cancellation_fn: ?CancellationCheckFn = null,
    path: BorrowedBytes = .{},
    table_name: BorrowedBytes = .{},
    group_id: u64 = 0,
    lsm_root_generation: u64 = 0,
    has_identity_namespace: u8 = 0,
    _reserved1: [7]u8 = @splat(0),
    identity_table_id: u64 = 0,
    identity_shard_id: u64 = 0,
    identity_range_id: u64 = 0,
    backup_root: BorrowedBytes = .{},
    backup_id: BorrowedBytes = .{},
    artifact_backup_id: BorrowedBytes = .{},
    source_identity: BorrowedBytes = .{},
    snapshot_path: BorrowedBytes = .{},
    expected_artifact_size_bytes: u64 = 0,
    expected_artifact_sha256: BorrowedBytes = .{},
    expected_native_manifest_size_bytes: u64 = 0,
    expected_native_manifest_sha256: BorrowedBytes = .{},
    manifest_json: BorrowedBytes = .{},
    /// Process-local capability. Never serialized with the backup manifest.
    context: ?*anyopaque = null,
};

/// Complete Raft replica restore bootstrap. Configuration and secret-store
/// handles are borrowed opaque process-local capabilities for this synchronous
/// call; all restore materialization remains inside the compiled storage unit.
pub const RestoreBootstrapRequest = extern struct {
    version: u32 = abi_version,
    _reserved0: u32 = 0,
    replica_root_dir: BorrowedBytes = .{},
    group_id: u64 = 0,
    backup_id: BorrowedBytes = .{},
    artifact_backup_id: BorrowedBytes = .{},
    location: BorrowedBytes = .{},
    snapshot_path: BorrowedBytes = .{},
    connection: BorrowedBytes = .{},
    artifact_size_bytes: u64 = 0,
    artifact_sha256: BorrowedBytes = .{},
    native_manifest_size_bytes: u64 = 0,
    native_manifest_sha256: BorrowedBytes = .{},
    required_capability: BorrowedBytes = .{},
    secret_store: ?*anyopaque = null,
    node_config: ?*const anyopaque = null,
    destination_table_name: BorrowedBytes = .{},
    destination_table_id: u64 = 0,
    destination_shard_id: u64 = 0,
    destination_range_id: u64 = 0,
    context: ?*anyopaque = null,
};

pub const RestorePrepareState = enum(u32) {
    prepared = 0,
    already_imported = 1,
};

pub const RestorePrepareResult = extern struct {
    version: u32 = abi_version,
    state: RestorePrepareState = .prepared,
    snapshot: ?*anyopaque = null,
};

pub const SnapshotPublishResult = extern struct {
    durability_uncertain: u8 = 0,
    _reserved0: [7]u8 = @splat(0),
};

/// JSON operation with synchronous local execution controls. The cancellation
/// callback and its opaque context remain borrowed for the duration of the
/// call; neither is retained by the storage owner.
pub const ControlledJsonOperationRequest = query_abi.ControlledJsonOperationRequest;

/// Prepare one scoped restore step inside an already leased physical owner.
/// The response contains at most one encoded batch, never applies it. The
/// controller must commit it through the normal Raft/standalone write path.
pub const RestoreOwnerControlRequest = extern struct {
    control: ControlledJsonOperationRequest = .{},
    source_byte_budget: u64 = 1024 * 1024,
    secret_store: ?*anyopaque = null,
    node_config: ?*const anyopaque = null,
};
pub extern fn antfly_storage_owner_restore_control_json(
    owner: ?*anyopaque,
    request: *const RestoreOwnerControlRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

/// Search-specific scalars and borrowed execution controls. Keep controls out
/// of JSON: process-local callbacks and absolute monotonic deadlines must not
/// be lost or reconstructed as a fresh timeout at a compiled boundary.
pub const QueryOperationRequest = query_abi.QueryOperationRequest;
pub const query_request_version = query_abi.query_request_version;

pub const ArtifactOperation = enum(u32) {
    corrupt_embedding = 0,
    reprocess_document = 1,
    reprocess_document_range = 2,
    list_repair_issues = 3,
    repair_issues = 4,
    update_child_range_placement = 5,
    apply_child_range_batch = 6,
};

pub const CancellationCheckFn = query_abi.CancellationCheckFn;

/// One complete artifact mutation, reprocessing, or repair operation. The JSON
/// payload is the same coarse request shape used by the internal HTTP routes.
/// Cancellation is borrowed for the synchronous call and is never retained.
pub const ArtifactOperationRequest = extern struct {
    version: u32 = abi_version,
    operation: u32 = @backingInt(ArtifactOperation.reprocess_document),
    table_name: BorrowedBytes = .{},
    request_json: BorrowedBytes = .{},
    cancellation_ctx: ?*anyopaque = null,
    cancellation_fn: ?CancellationCheckFn = null,
    defer_durable_index_repair_execution: u8 = 0,
    _reserved0: [7]u8 = @splat(0),
};

pub extern fn antfly_storage_context_create(
    request: *const ContextRequest,
    out_context: *?*anyopaque,
) callconv(.c) Status;

/// Returns `busy` while any owner still borrows the context. Null destruction
/// is idempotent and succeeds.
pub extern fn antfly_storage_context_destroy(context: ?*anyopaque) callconv(.c) Status;
/// Interrupt optional physical maintenance before the context owner joins its workers.
/// Internal linked-kernel edge notification. A null callback detaches
/// the matching target synchronously before the consumer may be destroyed.
pub extern fn antfly_storage_context_checkpoint_relay(context: ?*anyopaque, target: *anyopaque, wake: ?*const fn (*anyopaque) callconv(.c) void) callconv(.c) Status;
pub extern fn antfly_storage_context_trim_during_queries(context: ?*anyopaque) callconv(.c) u64;
pub extern fn antfly_storage_context_stop_physical_maintenance(context: ?*anyopaque) callconv(.c) void;

/// Attaches the process inference runtime borrowed by storage-owned managed
/// enrichment workers. Attachment is allowed only before table owners open.
pub extern fn antfly_storage_context_attach_inference_provider(
    context: ?*anyopaque,
    inference_handle: ?*anyopaque,
) callconv(.c) Status;

/// Borrows the runtime secret facade until context destruction. Configure before
/// opening any table owner; the caller retains ownership and controls its lifetime.
pub extern fn antfly_storage_context_configure_secrets(context: ?*anyopaque, store: ?*anyopaque) callconv(.c) Status;
pub extern fn antfly_storage_context_configure_table_directory_keys(context: ?*anyopaque, root: BorrowedBytes, keyring: BorrowedBytes) callconv(.c) Status;
pub extern fn antfly_storage_context_configure_raft_table_directory_keys(context: ?*anyopaque, root: BorrowedBytes, keyring: BorrowedBytes) callconv(.c) Status;
pub extern fn antfly_storage_context_configure_native_queries(context: ?*anyopaque, setup: BorrowedBytes) callconv(.c) Status;

/// Copies the node-level default inference endpoint and credential that
/// storage-owned enrichment inherits when an index names neither. The key is
/// kept as given (normally a `${secret:...}` reference) and resolved through
/// the configured secret facade per request. Configure before opening any
/// table owner; empty values clear the defaults.
pub extern fn antfly_storage_context_configure_inference_defaults(context: ?*anyopaque, api_url: BorrowedBytes, api_key: BorrowedBytes) callconv(.c) Status;
pub extern fn antfly_storage_context_configure_inference_connections(context: ?*anyopaque, connections: ?*const anyopaque) callconv(.c) Status;

/// Replaces the context-owned remote-content security snapshot before any
/// table owner opens. The payload is a ContentSecurityConfig JSON object.
pub extern fn antfly_storage_context_configure_remote_content_security(
    context: ?*anyopaque,
    security_json: BorrowedBytes,
) callconv(.c) Status;

pub extern fn antfly_storage_context_metrics(
    context: ?*anyopaque,
    out_result: *ContextMetricsResult,
) callconv(.c) Status;
pub extern fn antfly_storage_context_relation_lifetime(context: ?*anyopaque, request: *const RelationLifetimeContextRequest, out_result: *RelationLifetimeContextResult) callconv(.c) Status;
pub extern fn antfly_storage_owner_close_fallible(owner: ?*anyopaque) callconv(.c) Status;

/// Retires process-wide decoded storage state after an atomic generation
/// replacement. Existing borrowers remain valid; subsequent owners must load
/// the newly published filesystem generation.
pub extern fn antfly_storage_context_invalidate_caches(context: ?*anyopaque) callconv(.c) Status;

pub extern fn antfly_storage_context_system_store_open(
    context: ?*anyopaque,
    request: *const SystemStoreOpenRequest,
    out_store: *?*anyopaque,
) callconv(.c) Status;

pub extern fn antfly_storage_system_store_close(store: ?*anyopaque) callconv(.c) void;
pub extern fn antfly_storage_system_store_sync(store: ?*anyopaque, force: u8) callconv(.c) Status;
pub extern fn antfly_storage_system_store_begin_read(store: ?*anyopaque, out_txn: *?*anyopaque) callconv(.c) Status;
pub extern fn antfly_storage_system_store_begin_current_scan(store: ?*anyopaque, out_txn: *?*anyopaque) callconv(.c) Status;
pub extern fn antfly_storage_system_store_writes_serialized(store: ?*anyopaque) callconv(.c) u8;
pub extern fn antfly_storage_system_store_begin_write(store: ?*anyopaque, out_txn: *?*anyopaque) callconv(.c) Status;
pub extern fn antfly_storage_system_read_get(txn: ?*anyopaque, key: BorrowedBytes, out_value: *BorrowedBytes) callconv(.c) Status;
pub extern fn antfly_storage_system_read_open_cursor(txn: ?*anyopaque, out_cursor: *?*anyopaque) callconv(.c) Status;
pub extern fn antfly_storage_system_read_abort(txn: ?*anyopaque) callconv(.c) void;
pub extern fn antfly_storage_system_current_scan_open_cursor(txn: ?*anyopaque, out_cursor: *?*anyopaque) callconv(.c) Status;
pub extern fn antfly_storage_system_current_scan_abort(txn: ?*anyopaque) callconv(.c) void;
pub extern fn antfly_storage_system_write_get(txn: ?*anyopaque, key: BorrowedBytes, out_value: *BorrowedBytes) callconv(.c) Status;
pub extern fn antfly_storage_system_write_put(txn: ?*anyopaque, key: BorrowedBytes, value: BorrowedBytes) callconv(.c) Status;
pub extern fn antfly_storage_system_write_delete(txn: ?*anyopaque, key: BorrowedBytes) callconv(.c) Status;
/// Cursor borrows the write transaction and must close before commit or abort.
pub extern fn antfly_storage_system_write_open_cursor(txn: ?*anyopaque, out_cursor: *?*anyopaque) callconv(.c) Status;
pub extern fn antfly_storage_system_write_commit(txn: ?*anyopaque) callconv(.c) Status;
pub extern fn antfly_storage_system_write_abort(txn: ?*anyopaque) callconv(.c) void;
pub extern fn antfly_storage_system_cursor_move(
    cursor: ?*anyopaque,
    operation: SystemCursorSeek,
    key: BorrowedBytes,
    out_entry: *SystemEntryResult,
) callconv(.c) Status;
pub extern fn antfly_storage_system_cursor_close(cursor: ?*anyopaque) callconv(.c) void;

pub extern fn antfly_storage_context_lite_adoption_probe(
    context: ?*anyopaque,
    out_result: *LiteAdoptionProbeResult,
) callconv(.c) Status;
pub extern fn antfly_storage_context_lite_adopt_and_verify(
    context: ?*anyopaque,
    request: *const LiteAdoptionRequest,
) callconv(.c) Status;
pub extern fn antfly_storage_context_lite_mark_standalone(context: ?*anyopaque) callconv(.c) Status;
pub extern fn antfly_storage_context_maintenance_status(
    context: ?*anyopaque,
    out_result: *ContextMaintenanceStatus,
) callconv(.c) Status;
pub extern fn antfly_storage_context_maintenance_run(
    context: ?*anyopaque,
    request: *const ContextMaintenanceRequest,
    out_result: *ContextMaintenanceResult,
) callconv(.c) Status;

pub extern fn antfly_metadata_apply_store_open(
    request: *const MetadataApplyOpenRequest,
    out_store: *?*anyopaque,
) callconv(.c) Status;
pub extern fn antfly_metadata_apply_store_open_managed(
    request: *const ManagedMetadataApplyOpenRequest,
    out_store: *?*anyopaque,
) callconv(.c) Status;
pub extern fn antfly_metadata_apply_store_close(store: ?*anyopaque) callconv(.c) void;
pub extern fn antfly_metadata_apply_store_relation_publication(
    store: ?*anyopaque,
    request: *const MetadataRelationPublicationRequest,
    out_result: *MetadataRelationPublicationResult,
) callconv(.c) Status;
pub extern fn antfly_metadata_apply_store_apply_batch(
    store: ?*anyopaque,
    request: *const MetadataApplyBatchRequest,
) callconv(.c) Status;
pub extern fn antfly_metadata_apply_store_enroll_quepaxa_group(
    store: ?*anyopaque,
    request: *const MetadataApplyGroupRequest,
) callconv(.c) Status;
pub extern fn antfly_metadata_apply_store_apply_quepaxa_entry(
    store: ?*anyopaque,
    request: *const MetadataApplyBatchRequest,
    prior: *const [32]u8,
    next: *const [32]u8,
) callconv(.c) Status;
pub extern fn antfly_metadata_apply_store_build_snapshot(
    store: ?*anyopaque,
    request: *const MetadataApplyGroupRequest,
    out_snapshot: *OwnedBytes,
) callconv(.c) Status;
pub extern fn antfly_metadata_apply_store_install_quepaxa_snapshot(
    store: ?*anyopaque,
    request: *const MetadataApplySnapshotRequest,
    prior: ?*const [32]u8,
    next: *const [32]u8,
) callconv(.c) Status;
pub extern fn antfly_metadata_apply_store_install_snapshot(
    store: ?*anyopaque,
    request: *const MetadataApplySnapshotRequest,
) callconv(.c) Status;
pub extern fn antfly_metadata_apply_store_prepare_snapshot(
    store: ?*anyopaque,
    request: *const MetadataApplyPrepareSnapshotRequest,
    out_prepared: *?*anyopaque,
) callconv(.c) Status;
pub extern fn antfly_metadata_apply_prepared_snapshot_materialize(
    prepared: ?*anyopaque,
    out_snapshot: *OwnedBytes,
) callconv(.c) Status;
pub extern fn antfly_metadata_apply_prepared_snapshot_cancel(prepared: ?*anyopaque) callconv(.c) Status;
pub extern fn antfly_metadata_apply_prepared_snapshot_destroy(prepared: ?*anyopaque) callconv(.c) void;
pub extern fn antfly_metadata_apply_store_projection(
    store: ?*anyopaque,
    request: *const MetadataProjectionRequest,
    out_json: *OwnedBytes,
) callconv(.c) Status;
/// Stored receipts may exceed one Raft frame after a bounded splice.
pub const metadata_session_max_value_bytes = (32 << 20) + (64 << 10);
pub const MetadataSessionReadOperation = enum(u32) { get, first, last, next, prev, seek_at_or_after, seek_at_or_before, get_range, count_prefix, prefix_page, probe_prefix };
pub const MetadataSessionReadRequest = extern struct {
    version: u32 = abi_version,
    operation: MetadataSessionReadOperation,
    key: BorrowedBytes = .{},
    offset: u64 = 0,
    length: u32 = 0,
};
/// A retained, namespace-scoped metadata read. Concrete transactions remain
/// kernel-owned; cursor replies are binary key-length/key/value envelopes.
pub extern fn antfly_metadata_session_read_open(store: ?*anyopaque, request: *const MetadataApplyGroupRequest, out_read: *?*anyopaque) callconv(.c) Status;
pub extern fn antfly_metadata_session_read_invoke(read: ?*anyopaque, request: *const MetadataSessionReadRequest, out_value: *OwnedBytes) callconv(.c) Status;
pub extern fn antfly_metadata_session_read_close(read: ?*anyopaque) callconv(.c) void;
pub extern fn antfly_metadata_session_cursor_open(read: ?*anyopaque, out_cursor: *?*anyopaque) callconv(.c) Status;
pub extern fn antfly_metadata_session_cursor_invoke(cursor: ?*anyopaque, request: *const MetadataSessionReadRequest, out_value: *OwnedBytes) callconv(.c) Status;
pub extern fn antfly_metadata_session_cursor_close(cursor: ?*anyopaque) callconv(.c) void;

pub extern fn antfly_metadata_apply_store_add_listeners(
    store: ?*anyopaque,
    request: *const MetadataListenerRequest,
    out_registration_id: *u64,
) callconv(.c) Status;
/// Returning true proves all callbacks for this registration have drained.
pub extern fn antfly_metadata_apply_store_remove_listeners(
    store: ?*anyopaque,
    registration_id: u64,
) callconv(.c) u8;
pub extern fn antfly_metadata_reconcile_replica_root(
    request: *const MetadataReplicaRootReconcileRequest,
    out_summary: *MetadataProvisionSummary,
) callconv(.c) Status;

pub extern fn antfly_data_apply_store_open(
    request: *const DataApplyOpenRequest,
    out_store: *?*anyopaque,
) callconv(.c) Status;

pub extern fn antfly_data_apply_store_open_managed(
    request: *const ManagedDataApplyOpenRequest,
    out_store: *?*anyopaque,
) callconv(.c) Status;

pub extern fn antfly_native_primary_prepare(
    request: *const NativePrimaryPrepareRequest,
) callconv(.c) Status;

pub extern fn antfly_native_primary_resume(
    request: *const NativePrimaryResumeRequest,
    out_owner: *?*anyopaque,
) Status;

pub extern fn antfly_native_primary_open(
    request: *const NativePrimaryOpenRequest,
    out_owner: *?*anyopaque,
) callconv(.c) Status;

pub extern fn antfly_data_apply_store_open_scoped(
    request: *const ScopedDataApplyOpenRequest,
    out_store: *?*anyopaque,
) callconv(.c) Status;

pub extern fn antfly_managed_file_prepare(
    request: *const ManagedFilePrepareRequest,
    out_receipt: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_managed_file_open(
    request: *const ManagedFilePrepareRequest,
    out_owner: *?*anyopaque,
) callconv(.c) Status;

pub extern fn antfly_managed_file_open_with_grant(
    request: *const ManagedFilePrepareRequest,
    grant_secret: BorrowedBytes,
    out_owner: *?*anyopaque,
) callconv(.c) Status;

pub extern fn antfly_managed_file_open_checkpoint(
    request: *const ManagedFilePrepareRequest,
    checkpoint_path: BorrowedBytes,
    grant_secret: BorrowedBytes,
    out_owner: *?*anyopaque,
) callconv(.c) Status;

pub extern fn antfly_managed_file_acknowledge(
    owner: ?*anyopaque,
    request: *const ManagedFileAcknowledgeRequest,
    out_receipt: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_managed_file_advance_grant(owner: ?*anyopaque, revision: u64) callconv(.c) Status;

pub extern fn antfly_managed_file_authorize_rows(
    owner: ?*anyopaque,
    request: *const ManagedFileAuthorizeRowsRequest,
) callconv(.c) Status;

pub extern fn antfly_managed_file_apply_rows(
    owner: ?*anyopaque,
    request: *const ManagedFileApplyRowsRequest,
) callconv(.c) Status;

pub extern fn antfly_managed_file_apply_versioned_rows(
    owner: ?*anyopaque,
    request: *const ManagedFileApplyRowsRequest,
    durable_applied: u64,
    out_result: *ManagedFileApplyResult,
) callconv(.c) Status;

pub extern fn antfly_managed_file_applied_receipt(
    owner: ?*anyopaque,
    out_receipt: *ManagedFileAppliedReceipt,
) callconv(.c) Status;

pub extern fn antfly_managed_file_copy_archive(
    owner: ?*anyopaque,
    request: *const ManagedFileArchiveRequest,
) callconv(.c) Status;

pub extern fn antfly_managed_file_export_checkpoint(
    owner: ?*anyopaque,
    request: *const ManagedFileCheckpointRequest,
) callconv(.c) Status;

pub extern fn antfly_managed_file_stage_checkpoint(
    owner: ?*anyopaque,
    request: *const ManagedFileStageCheckpointRequest,
) callconv(.c) Status;

pub extern fn antfly_managed_file_stage_inherited_checkpoint(
    owner: ?*anyopaque,
    request: *const ManagedFileStageCheckpointRequest,
    wrapping_digest: *const [32]u8,
) callconv(.c) Status;

pub extern fn antfly_managed_file_import_learner(
    request: *const ManagedFilePrepareRequest,
    incoming: *const ManagedFileIncomingRequest,
) callconv(.c) Status;

pub extern fn antfly_managed_file_stage_rotation(
    owner: ?*anyopaque,
    request: *const ManagedFileStageRotationRequest,
) callconv(.c) Status;

pub extern fn antfly_managed_file_verify_checkpoint(
    owner: ?*anyopaque,
    request: *const ManagedFileVerifyCheckpointRequest,
    out_receipt: *ManagedFileAppliedReceipt,
) callconv(.c) Status;

pub extern fn antfly_managed_file_verify_inherited_checkpoint(
    owner: ?*anyopaque,
    request: *const ManagedFileVerifyCheckpointRequest,
    wrapping_digest: *const [32]u8,
    out_receipt: *ManagedFileAppliedReceipt,
) callconv(.c) Status;

pub extern fn antfly_managed_file_verify_rotation(
    owner: ?*anyopaque,
    request: *const ManagedFileVerifyRotationRequest,
    out_receipt: *ManagedFileAppliedReceipt,
) callconv(.c) Status;

pub extern fn antfly_managed_file_require_wrapping_digest(
    owner: ?*anyopaque,
    request: *const ManagedFileWrappingDigestRequest,
) callconv(.c) Status;

pub extern fn antfly_managed_file_read(
    owner: ?*anyopaque,
    request: *const ManagedFileReadRequest,
    out_row: *ManagedFileReadResult,
) callconv(.c) Status;

pub extern fn antfly_managed_file_read_versioned(
    owner: ?*anyopaque,
    request: *const ManagedFileReadRequest,
    out_row: *ManagedFileReadResult,
    out_version: *ManagedFileReadVersion,
) callconv(.c) Status;

pub extern fn antfly_managed_file_read_result_destroy(out_row: *ManagedFileReadResult) callconv(.c) void;

pub extern fn antfly_managed_file_open_range(
    owner: ?*anyopaque,
    request: *const ManagedFileRangeRequest,
    out_cursor: *?*anyopaque,
) callconv(.c) Status;

pub extern fn antfly_managed_file_range_position(
    cursor: ?*anyopaque,
    out_position: *ManagedFileRangePosition,
) callconv(.c) Status;

pub extern fn antfly_managed_file_range_next(
    cursor: ?*anyopaque,
    request: *const ManagedFileRangeBudget,
    context: ?*anyopaque,
    consume: ManagedFileRangeConsumeFn,
) callconv(.c) Status;

pub extern fn antfly_managed_file_range_close(cursor: ?*anyopaque) callconv(.c) void;

pub extern fn antfly_managed_file_read_operation(
    owner: ?*anyopaque,
    request: *const ManagedFileOperationReadRequest,
    result: *ManagedFileOperationReadResult,
) callconv(.c) Status;

pub extern fn antfly_managed_file_close(owner: ?*anyopaque) callconv(.c) void;

pub extern fn antfly_data_apply_store_close(store: ?*anyopaque) callconv(.c) void;

pub extern fn antfly_data_apply_store_apply_batch(
    store: ?*anyopaque,
    request: *const DataApplyBatchRequest,
) callconv(.c) Status;

pub extern fn antfly_data_apply_store_identified_entry(
    store: ?*anyopaque,
    request: *const DataApplyIdentifiedRequest,
    out_result: *DataApplyIdentifiedResult,
) callconv(.c) Status;

pub extern fn antfly_data_apply_store_build_snapshot(
    store: ?*anyopaque,
    request: *const DataApplyGroupRequest,
    out_snapshot: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_data_apply_store_install_snapshot(
    store: ?*anyopaque,
    request: *const DataApplySnapshotRequest,
) callconv(.c) Status;

pub extern fn antfly_data_apply_store_stage_cohort(
    store: ?*anyopaque,
    request: *const DataApplyStageCohortRequest,
) callconv(.c) Status;

pub extern fn antfly_data_apply_store_prepare_snapshot(
    store: ?*anyopaque,
    request: *const DataApplyPrepareSnapshotRequest,
    out_prepared: *?*anyopaque,
) callconv(.c) Status;

pub extern fn antfly_data_apply_store_pin_snapshot(
    store: ?*anyopaque,
    request: *const DataApplyPrepareSnapshotRequest,
    out_prepared: *?*anyopaque,
) callconv(.c) Status;

pub extern fn antfly_data_apply_prepared_snapshot_requires_native(prepared: ?*anyopaque) callconv(.c) bool;
pub extern fn antfly_data_apply_prepared_snapshot_attach_native(prepared: ?*anyopaque, capture: ?*anyopaque) callconv(.c) Status;

pub extern fn antfly_data_apply_prepared_snapshot_materialize(
    prepared: ?*anyopaque,
    out_result: *DataApplyPreparedSnapshotResult,
) callconv(.c) Status;

pub extern fn antfly_data_apply_prepared_snapshot_cancel(
    prepared: ?*anyopaque,
) callconv(.c) Status;

pub extern fn antfly_data_apply_prepared_snapshot_destroy(
    prepared: ?*anyopaque,
) callconv(.c) void;

pub extern fn antfly_data_apply_store_latest(
    store: ?*anyopaque,
    request: *const DataApplyGroupRequest,
    out_result: *DataApplyLatestResult,
) callconv(.c) Status;

pub extern fn antfly_data_apply_store_latest_for_transition(
    store: ?*anyopaque,
    request: *const DataApplyGroupRequest,
    out_result: *DataApplyLatestResult,
) callconv(.c) Status;

pub extern fn antfly_data_apply_store_raft_batch_protocol_version(
    store: ?*anyopaque,
    request: *const DataApplyGroupRequest,
    out_version: *u16,
) callconv(.c) Status;

pub extern fn antfly_data_apply_verify_return_checkpoint(store: ?*anyopaque, request: *const DataApplyReturnCheckpoint) callconv(.c) Status;
/// Read the batch floor and legacy admission in one storage transaction.
/// A zero admission byte forbids an ordinary proposal at this prefix.
pub extern fn antfly_data_apply_store_legacy_batch_admission(
    store: ?*anyopaque,
    request: *const DataApplyGroupRequest,
    out_version: *u16,
    out_admitted: *u8,
) callconv(.c) Status;

pub extern fn antfly_data_apply_store_projection(
    store: ?*anyopaque,
    request: *const DataApplyProjectionRequest,
    out_result: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_data_apply_store_reconcile_owner(
    store: ?*anyopaque,
    owner: ?*anyopaque,
    request: *const DataApplyReconcileRequest,
    out_result: *DataApplyReconcileResult,
) callconv(.c) Status;

pub extern fn antfly_data_apply_store_retain_groups(
    store: ?*anyopaque,
    request: *const DataApplyGroupsRequest,
) callconv(.c) Status;

pub extern fn antfly_data_apply_store_begin_group_transition(
    store: ?*anyopaque,
    request: *const DataApplyGroupsRequest,
    out_transition: *?*anyopaque,
) callconv(.c) Status;

pub extern fn antfly_data_apply_store_commit_group_transition(
    transition: ?*anyopaque,
) callconv(.c) Status;

pub extern fn antfly_data_apply_store_abort_group_transition(
    transition: ?*anyopaque,
) callconv(.c) Status;

pub extern fn antfly_data_apply_store_destroy_group_transition(
    transition: ?*anyopaque,
) callconv(.c) void;

pub extern fn antfly_storage_owner_local_transition(
    primary_owner: ?*anyopaque,
    secondary_owner: ?*anyopaque,
    apply_store: ?*anyopaque,
    request: *const LocalTransitionRequest,
    out_result: *LocalTransitionResult,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_open(
    request: *const OpenRequest,
    out_owner: *?*anyopaque,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_close(owner: ?*anyopaque) callconv(.c) void;

pub extern fn antfly_storage_hot_standby_seed_activate_json(
    request: *const HASeedJsonRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

pub extern fn antfly_storage_hot_standby_seed_validate_json(
    request: *const HASeedJsonRequest,
    out_result: *HASeedValidationResult,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

pub extern fn antfly_storage_hot_standby_seed_prune_json(
    request: *const HASeedJsonRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_configure(
    owner: ?*anyopaque,
    request: *const ConfigureRequest,
) callconv(.c) Status;

/// The table has grouped enrichment sources (request JSON is validated).
pub const write_admission_has_groups: u8 = 1;
/// The table has enrichment field mappings (`seed: {field, ...}`): any
/// document write may carry artifact seeds (#1791).
pub const write_admission_has_seed_mappings: u8 = 2;

pub extern fn antfly_storage_owner_reconcile(
    owner: ?*anyopaque,
    request: *const ReconcileRequest,
    out_result: *ReconcileResult,
) callconv(.c) Status;

/// Checks the resident owner's complete write-admission policy before a
/// distributed leader commits work to Raft. A busy result means the write is
/// currently backpressured and must not be proposed. `out_flags` carries
/// `write_admission_has_groups` and `write_admission_has_seed_mappings`.
pub extern fn antfly_storage_owner_preflight_write_admission(
    owner: ?*anyopaque,
    request: *const WriteAdmissionRequest,
    out_flags: *u8,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_prepare_enrichments(
    owner: ?*anyopaque,
    request: *const WriteAdmissionRequest,
    out_command: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_find_median_key(
    owner: ?*anyopaque,
    request: *const TableRequest,
    out_key: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_bulk_begin(
    owner: ?*anyopaque,
    request: *const TableRequest,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_bulk_finish(
    owner: ?*anyopaque,
    request: *const BulkFinishRequest,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_bulk_abort(
    owner: ?*anyopaque,
    request: *const TableRequest,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_batch_json(
    owner: ?*anyopaque,
    request: *const BatchJsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_batch_borrowed_documents(
    owner: ?*anyopaque,
    request: *const BorrowedDocumentBatchRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_replicated_batch_json(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_replicated_batch_at_raft_entry_json(
    owner: ?*anyopaque,
    request: *const ReplicatedBatchAtRaftEntryRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

/// Additive source-plan operations reuse the stable JSON headers. Only trusted
/// native-owner callers may invoke them after qualifying the physical root.
pub extern fn antfly_storage_owner_native_source_plan_control(owner: ?*anyopaque, request: *const JsonOperationRequest, out_response: *OwnedBytes) callconv(.c) Status;
pub extern fn antfly_storage_owner_ordered_source_plan_control(owner: ?*anyopaque, request: *const ReplicatedBatchAtRaftEntryRequest, out_response: *OwnedBytes) callconv(.c) Status;
pub extern fn antfly_storage_owner_ordered_source_scope_control(owner: ?*anyopaque, request: *const ReplicatedBatchAtRaftEntryRequest, out_response: *OwnedBytes) callconv(.c) Status;
pub extern fn antfly_storage_owner_ordered_source_scope_outcome(owner: ?*anyopaque, request: *const JsonOperationRequest, out_response: *OwnedBytes) callconv(.c) Status;
pub extern fn antfly_storage_owner_ordered_legacy_terminal_resolution(owner: ?*anyopaque, request: *const ReplicatedBatchAtRaftEntryRequest, out_response: *OwnedBytes) callconv(.c) Status;
pub extern fn antfly_storage_owner_ordered_source_producer_closure(owner: ?*anyopaque, request: *const ReplicatedBatchAtRaftEntryRequest, out_response: *OwnedBytes) callconv(.c) Status;
pub extern fn antfly_storage_owner_ordered_source_retirement(owner: ?*anyopaque, request: *const ReplicatedBatchAtRaftEntryRequest, out_response: *OwnedBytes) callconv(.c) Status;
pub extern fn antfly_storage_owner_source_retirement_outcome(owner: ?*anyopaque, request: *const JsonOperationRequest, out_response: *OwnedBytes) callconv(.c) Status;
pub extern fn antfly_storage_owner_legacy_recovery_inventory(owner: ?*anyopaque, request: *const JsonOperationRequest, out_response: *OwnedBytes) callconv(.c) Status;
pub extern fn antfly_storage_owner_legacy_terminal_outcome(owner: ?*anyopaque, request: *const JsonOperationRequest, out_response: *OwnedBytes) callconv(.c) Status;
pub extern fn antfly_storage_owner_source_producer_closure_observation(owner: ?*anyopaque, request: *const JsonOperationRequest, out_response: *OwnedBytes) callconv(.c) Status;
pub extern fn antfly_storage_owner_source_scope_observation(owner: ?*anyopaque, request: *const JsonOperationRequest, out_response: *OwnedBytes) callconv(.c) Status;
pub extern fn antfly_storage_owner_source_checkpoint_observation(owner: ?*anyopaque, request: *const JsonOperationRequest, out_response: *OwnedBytes) callconv(.c) Status;
pub extern fn antfly_storage_owner_source_plan_observation(owner: ?*anyopaque, request: *const JsonOperationRequest, out_response: *OwnedBytes) callconv(.c) Status;
pub extern fn antfly_storage_owner_source_plan_chunk(owner: ?*anyopaque, request: *const JsonOperationRequest, out_response: *OwnedBytes) callconv(.c) Status;
pub extern fn antfly_storage_owner_ordered_source_plan_outcome(owner: ?*anyopaque, request: *const JsonOperationRequest, out_response: *OwnedBytes) callconv(.c) Status;

/// Private committed retention command. Uses the same immutable entry identity
/// header; its request/response JSON are typed history command/outcome values.
pub extern fn antfly_storage_owner_ordered_history_control_json(
    owner: ?*anyopaque,
    request: *const ReplicatedBatchAtRaftEntryRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

/// Read-only exact outcome lookup; request and response are bounded typed JSON.
pub extern fn antfly_storage_owner_ordered_history_outcome(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

/// Read-only native/ordered lease observation, bound to the exact request.
pub extern fn antfly_storage_owner_history_grant(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

/// Coherent retained coordinator record/admission read; owned bounded JSON.
pub extern fn antfly_storage_owner_history_decision(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

/// Read-only native completion admission preconditions at the actual root.
pub extern fn antfly_storage_owner_history_admission(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_history_publication(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_history_resolution(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

/// Private page request JSON contains the retained position and required cut;
/// the response is the bounded HPG1 binary page envelope, not JSON.
pub extern fn antfly_storage_owner_artifact_publication_history(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;
pub const SplitImportProgress = extern struct {
    transition_id: u64 = 0,
    attempt_epoch: u64 = 0,
    source_group_id: u64 = 0,
    destination_group_id: u64 = 0,
    sequence: u64 = 0,
    complete: u8 = 0,
    _reserved: [7]u8 = @splat(0),
};

pub extern fn antfly_storage_owner_split_import_progress(
    owner: ?*anyopaque,
    expected_start: BorrowedBytes,
    expected_end: BorrowedBytes,
    out_progress: *SplitImportProgress,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_split_history_policy(
    owner: ?*anyopaque,
    out_response: *OwnedBytes,
) callconv(.c) Status;
pub extern fn antfly_storage_owner_split_history_cut(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;
pub extern fn antfly_storage_owner_merge_history_cut(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;
pub extern fn antfly_storage_owner_ordered_history_page(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;
pub extern fn antfly_storage_owner_ordered_history_bootstrap_page(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_native_initial_child_control_json(
    owner: ?*anyopaque,
    request: *const NativeInitialChildControlRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_transaction_status(
    owner: ?*anyopaque,
    request: *const TransactionStatusRequest,
    out_result: *TransactionStatusResult,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_wait_for_sync(
    owner: ?*anyopaque,
    request: *const SyncRequest,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_apply_hot_standby_replication_record(
    owner: ?*anyopaque,
    request: *const HAReplicationRecordRequest,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_backup_json(
    owner: ?*anyopaque,
    request: *const BackupRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_native_primary_backup_pin(owner: ?*anyopaque, request: *const NativePrimaryBackupPinRequest, out: *?*anyopaque) callconv(.c) Status;
pub extern fn antfly_native_primary_backup_write_afe(pin: ?*anyopaque, request: *const NativePrimaryBackupWriteRequest, artifact: *NativePrimaryBackupArtifact) callconv(.c) Status;
pub extern fn antfly_native_primary_backup_write_afe_with_cipher(pin: ?*anyopaque, request: *const NativePrimaryBackupWriteRequest, cipher: u16, artifact: *NativePrimaryBackupArtifact) callconv(.c) Status;
pub extern fn antfly_native_primary_backup_release(pin: ?*anyopaque) callconv(.c) void;

pub extern fn antfly_storage_owner_backup_pin_control_json(
    owner: ?*anyopaque,
    request: *const ControlledJsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_source_artifact_json(
    owner: ?*anyopaque,
    request: *const ControlledJsonOperationRequest,
    out: *OwnedBytes,
) Status;

pub extern fn antfly_data_apply_store_begin_staged_group(
    store: ?*anyopaque,
    request: *const DataApplyGroupRequest,
    out_transition: *?*anyopaque,
) Status;

pub extern fn antfly_storage_owner_online_merge_io_json(
    owner: ?*anyopaque,
    request: *const ControlledJsonOperationRequest,
    out: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_source_pin_publication_json(
    owner: ?*anyopaque,
    request: *const ControlledJsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_storage_backup_pin_reclaim_json(
    context: ?*anyopaque,
    request: *const BackupPinReclaimRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_storage_snapshot_prepare_import(
    request: *const SnapshotPrepareRequest,
    origin: *const [32]u8,
    out_snapshot: *?*anyopaque,
) callconv(.c) Status;

pub extern fn antfly_storage_snapshot_prepare_quepaxa_enrollment(
    request: *const QuePaxaEnrollmentPrepareRequest,
    out_snapshot: *?*anyopaque,
) callconv(.c) Status;

pub extern fn antfly_storage_snapshot_prepare(
    request: *const SnapshotPrepareRequest,
    out_snapshot: *?*anyopaque,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_snapshot_capture(owner: ?*anyopaque, group_id: u64, through_index: u64, out_capture: *?*anyopaque) callconv(.c) Status;
pub extern fn antfly_storage_snapshot_capture_destroy(capture: ?*anyopaque) callconv(.c) void;
pub extern fn antfly_storage_snapshot_capture_bind_lease(capture: ?*anyopaque, ctx: ?*anyopaque, release: ?*const fn (?*anyopaque) callconv(.c) void) callconv(.c) Status;

pub extern fn antfly_storage_restore_prepare(
    request: *const RestorePrepareRequest,
    out_result: *RestorePrepareResult,
) callconv(.c) Status;

pub extern fn antfly_storage_restore_reconcile(
    request: *const RestorePrepareRequest,
) callconv(.c) Status;

pub extern fn antfly_storage_restore_apply_bootstrap(
    request: *const RestoreBootstrapRequest,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_restore_repair(
    owner: ?*anyopaque,
    request: *const RestorePrepareRequest,
) callconv(.c) Status;

pub extern fn antfly_storage_snapshot_promote(snapshot: ?*anyopaque) callconv(.c) Status;

pub extern fn antfly_storage_snapshot_publish_prepared(
    snapshot: ?*anyopaque,
    out_result: *SnapshotPublishResult,
) callconv(.c) Status;

pub extern fn antfly_storage_snapshot_commit(snapshot: ?*anyopaque) callconv(.c) Status;

pub extern fn antfly_storage_snapshot_rollback(snapshot: ?*anyopaque) callconv(.c) Status;

pub extern fn antfly_storage_snapshot_destroy(snapshot: ?*anyopaque) callconv(.c) void;

pub const antfly_storage_owner_query_json = query_abi.antfly_storage_owner_query_json;

pub extern fn antfly_storage_owner_lookup_json(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *VersionedOwnedBytes,
) callconv(.c) Status;

/// Borrowed for one synchronous scan. Returning zero stops the scan before
/// another row is read. The caller retains its exact callback error locally.
pub const ScanSink = extern struct {
    context: ?*anyopaque,
    start: *const fn (?*anyopaque) callconv(.c) u8,
    write: *const fn (?*anyopaque, BorrowedBytes) callconv(.c) u8,
};

pub extern fn antfly_storage_owner_scan_stream(
    owner: ?*anyopaque,
    request: *const ControlledJsonOperationRequest,
    sink: *const ScanSink,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_scan_ndjson(
    owner: ?*anyopaque,
    request: *const ControlledJsonOperationRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_sql_maintenance_json(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_graph_metric_maintenance_json(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_resolver_operation_json(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_preflight_json(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_text_stats_json(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_algebraic_partials_json(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

/// Computes one complete aggregation fold over already-merged query hits.
/// This remains a single coarse call: the descriptor array and document bytes
/// are borrowed, while the comparatively small context and result are JSON.
pub extern fn antfly_storage_aggregate_json(
    request: *const AggregationRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_graph_expand_json(
    owner: ?*anyopaque,
    request: *const ControlledJsonOperationRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_graph_hydrate_json(
    owner: ?*anyopaque,
    request: *const ControlledJsonOperationRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_graph_edges_json(
    owner: ?*anyopaque,
    request: *const ControlledJsonOperationRequest,
    out_response: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_document_artifact_manifest_json(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_document_artifact_manifests_json(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

/// Versioned, table-wide source ownership migration control. Kept separate
/// from artifact and ANN repair operations because it changes DB authority.
pub extern fn antfly_storage_owner_vector_migration_json(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_artifact_operation_json(
    owner: ?*anyopaque,
    request: *const ArtifactOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_runtime_status_json(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

/// Returns the owner DB's cached or validated dynamic-field capability sets.
/// The response is provider-owned JSON and must be released with the normal
/// owner response destroy operation.
pub extern fn antfly_storage_owner_observed_dynamic_field_capability_sets_json(
    owner: ?*anyopaque,
    request: *const ControlledJsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_restore_state_json(
    owner: ?*anyopaque,
    request: *const JsonOperationRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_text_memory_json(
    owner: ?*anyopaque,
    request: *const TableRequest,
    out_response: *OwnedBytes,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_maintenance(
    owner: ?*anyopaque,
    request: *const MaintenanceRequest,
    out_result: *MaintenanceResult,
) callconv(.c) Status;

pub extern fn antfly_storage_wal_open(
    request: *const WalOpenRequest,
    out_result: *WalOpenResult,
) callconv(.c) Status;

pub extern fn antfly_storage_wal_close(wal: ?*anyopaque) callconv(.c) void;
pub extern fn antfly_storage_wal_abandon(wal: ?*anyopaque) callconv(.c) void;

/// Static append admission; does not reserve space or advance the WAL.
pub extern fn antfly_storage_wal_admit_append_bytes(
    wal: ?*anyopaque,
    version: u32,
    data_len: u64,
) callconv(.c) Status;

pub extern fn antfly_storage_wal_append(
    wal: ?*anyopaque,
    request: *const WalAppendRequest,
    out_result: *WalAppendResult,
) callconv(.c) Status;

pub extern fn antfly_storage_wal_sync(
    wal: ?*anyopaque,
    request: *const WalSyncRequest,
) callconv(.c) Status;

pub extern fn antfly_storage_wal_truncate_prefix(
    wal: ?*anyopaque,
    request: *const WalPositionRequest,
) callconv(.c) Status;

pub extern fn antfly_storage_wal_truncate_suffix(
    wal: ?*anyopaque,
    request: *const WalPositionRequest,
    out_next_lsn: *u64,
) callconv(.c) Status;

pub extern fn antfly_storage_wal_iterate(
    wal: ?*anyopaque,
    request: *const WalScanRequest,
    out_result: *WalScanResult,
) callconv(.c) Status;

pub extern fn antfly_storage_wal_read(
    wal: ?*anyopaque,
    request: *const WalPositionRequest,
    out_result: *WalReadResult,
) callconv(.c) Status;

pub extern fn antfly_storage_wal_stats_snapshot(
    wal: ?*anyopaque,
    out_stats: *WalStats,
) callconv(.c) Status;

pub extern fn antfly_storage_wal_directory_store_id(
    handle: ?*anyopaque,
    version: u32,
    present: *u8,
    store_id: *[16]u8,
) callconv(.c) Status;

pub extern fn antfly_storage_wal_last_lsn(
    wal: ?*anyopaque,
    out_last_lsn: *u64,
) callconv(.c) Status;

pub const antfly_storage_owner_buffer_destroy = query_abi.antfly_storage_owner_buffer_destroy;

pub const antfly_local_query_execute = query_abi.antfly_local_query_execute;
pub const antfly_local_query_buffer_destroy = query_abi.antfly_local_query_buffer_destroy;

pub const MergeArtifactsPageRequest = extern struct {
    version: u32 = abi_version,
    table_name: BorrowedBytes = .{},
    range_start: BorrowedBytes = .{},
    range_end: BorrowedBytes = .{},
    after_key: BorrowedBytes = .{},
};
pub const RelationalTransitionReadRequest = extern struct {
    version: u32 = abi_version,
    table_name: BorrowedBytes = .{},
    request_json: BorrowedBytes = .{},
};
pub const NativePublicationCaptureControlRequest = extern struct {
    pub const operation: u32 = 13;
    version: u32 = abi_version,
    control: ControlledJsonOperationRequest = .{},
};
pub extern fn antfly_storage_owner_native_publication_capture_control(
    owner: ?*anyopaque,
    request: *const NativePublicationCaptureControlRequest,
    out_result: *OwnedBytes,
    out_failure: *FailureIdentity,
) callconv(.c) Status;

pub extern fn antfly_storage_owner_relational_transition_read(
    owner: ?*anyopaque,
    request: *const RelationalTransitionReadRequest,
    out_result: *OwnedBytes,
) callconv(.c) Status;
pub extern fn antfly_storage_owner_merge_artifacts_page(
    owner: ?*anyopaque,
    request: *const MergeArtifactsPageRequest,
    out_result: *OwnedBytes,
) callconv(.c) Status;
pub extern fn antfly_storage_owner_merge_cleanup_keys_page(
    owner: ?*anyopaque,
    request: *const MergeArtifactsPageRequest,
    out_result: *OwnedBytes,
) callconv(.c) Status;

/// Process-wide interactive admission state, owned by physical storage.
/// kind: 0 = embedding, 1 = generation; delta: +1 begin, -1 end, 0 observe.
pub extern fn antfly_storage_interactive_activity(kind: u32, delta: i32) callconv(.c) u32;

pub extern fn antfly_storage_wal_append_idempotent(
    handle: ?*anyopaque,
    request: *const WalIdempotentAppendRequest,
    result: *WalIdempotentAppendResult,
) Status;

/// Snapshot JSON uses an independent version so cache/budget ABI layouts do not change.
pub extern fn antfly_storage_context_pipeline_metrics_json(context: ?*anyopaque, version: u32, out_json: *OwnedBytes) callconv(.c) Status;

test "metadata schema preflight appends after published projection ordinals" {
    const std = @import("std");
    try std.testing.expectEqual(@as(u32, 76), @backingInt(MetadataProjectionKind.poll_ha_outbox));
    try std.testing.expectEqual(@as(u32, 77), @backingInt(MetadataProjectionKind.catalog_table_projection));
    try std.testing.expectEqual(@as(u32, 78), @backingInt(MetadataProjectionKind.native_snapshot_rows));
    try std.testing.expectEqual(@as(u32, 79), @backingInt(MetadataProjectionKind.native_snapshot_capture));
    try std.testing.expectEqual(@as(u32, 80), @backingInt(MetadataProjectionKind.native_root_producer_cohort));
    try std.testing.expectEqual(@as(u32, 81), @backingInt(MetadataProjectionKind.native_root_producer_cohort_sealed));
    try std.testing.expectEqual(@as(u32, 82), @backingInt(MetadataProjectionKind.schema_validation_preflight));
    try std.testing.expectEqual(@as(u32, 84), @backingInt(MetadataProjectionKind.catalog_table_definition));
}

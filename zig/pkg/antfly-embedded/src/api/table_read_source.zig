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

//! Import-facing table read callback contract.
//! Implementations stay in table_reads.zig.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const read_gate = @import("../storage/read_consistency.zig");
const db_types = @import("../storage/db/types.zig");
const runtime_preflight = @import("../storage/db/runtime_preflight.zig");
const dynamic_field_capability = @import("../storage/db/dynamic_field_capability.zig");
const background_text_stats = @import("../storage/db/background_text_stats.zig");
const distributed_stats_mod = @import("../search/distributed_stats.zig");
const query_api = @import("query_response.zig");
const distributed_graph = @import("graph.zig");
const routing = @import("routing_budget.zig");
const runtime_status = @import("runtime_status.zig");
const runtime_callback_abi = @import("../runtime_callback_abi.zig");
const metadata_api = @import("../metadata/catalog_route_contract.zig");
const CancellationToken = @import("antfly_cancellation").CancellationToken;
const visuals = @import("page_visuals.zig");

/// The ordered unit and its visual description are independent publication
/// streams. Catalog admission and the physical child reader must agree on
/// both producers even when one no longer has a current declaration.
pub const HierarchyInputs = struct {
    primary: ?[]const u8,
    companion: ?[]const u8,

    pub fn select(req: db_types.SearchRequest) !?HierarchyInputs {
        const children = req.hierarchy_children orelse return null;
        return .{
            .primary = children.artifact_name orelse children.unit_artifact_name,
            .companion = try visuals.companion(req),
        };
    }

    fn requireAudience(self: HierarchyInputs, req: db_types.SearchRequest) !void {
        const audience = req.recorded_context_audience orelse {
            // An unscoped embedded invocation has no external principal.
            // A scoped coordinator may never omit the producer admission.
            if (req.derived_release != null or req.authorization_filter_query_json.len != 0) return error.Forbidden;
            return;
        };
        try audience.validate();
        if (audience.all_artifacts) return;
        const primary = self.primary orelse return error.Forbidden;
        for ([_]?[]const u8{ primary, self.companion }) |input| {
            const name = input orelse continue;
            for (audience.artifacts) |allowed| {
                if (std.mem.eql(u8, name, allowed)) break;
            } else return error.Forbidden;
        }
    }
};

pub const LookupResponse = struct {
    json: []u8,
    version: u64,
    expected_content_digest: ?[32]u8 = null,
    json_null_fields: []const []const u8 = &.{},

    pub fn deinit(self: *LookupResponse, alloc: std.mem.Allocator) void {
        alloc.free(self.json);
        for (self.json_null_fields) |name| alloc.free(name);
        if (self.json_null_fields.len != 0) alloc.free(self.json_null_fields);
        self.* = undefined;
    }
};

pub const ScanResponse = struct {
    ndjson: []u8,

    pub fn deinit(self: *ScanResponse, alloc: std.mem.Allocator) void {
        alloc.free(self.ndjson);
        self.* = undefined;
    }
};

/// A native typed read view owns its storage snapshot until close. This is an
/// optional provider capability, not a promise inferred from read_index.
pub const RelationalReadView = @import("../storage/relational_read_view.zig").View;

/// Backpressure-aware byte sink for NDJSON scans. `start` is invoked exactly
/// once after routing proves the table exists and before the first byte (also
/// for an empty result). A write error aborts storage iteration immediately.
/// One response budget across every owner and transport chunk. Keep ordinary
/// document scans streaming. Typed rows and authorized pages are bounded.
pub const ScanResponseCapture = struct {
    alloc: std.mem.Allocator,
    bytes: std.ArrayListUnmanaged(u8) = .empty,
    max_bytes: usize,

    pub fn init(alloc: std.mem.Allocator, opts: db_types.ScanOptions) ScanResponseCapture {
        if (opts.isRelational() or opts.row_policy_principal_proof.len != 0) return initProtected(alloc);
        return .{ .alloc = alloc, .max_bytes = std.math.maxInt(usize) };
    }

    /// A credential or filter can require bounded publication even when
    /// there is no signed row-policy proof on the storage request.
    pub fn initProtected(alloc: std.mem.Allocator) ScanResponseCapture {
        return .{ .alloc = alloc, .max_bytes = 16 * 1024 * 1024 };
    }

    pub fn deinit(self: *ScanResponseCapture) void {
        self.bytes.deinit(self.alloc);
    }

    pub fn publish(self: *ScanResponseCapture, downstream: ScanStreamSink) !void {
        try downstream.start();
        if (self.bytes.items.len != 0) try downstream.write(self.bytes.items);
    }

    pub fn append(self: *ScanResponseCapture, bytes: []const u8) !void {
        // Check before growing or copying, including for oversized first chunks.
        if (bytes.len > self.max_bytes -| self.bytes.items.len) return error.RelationalRowsOutputBudgetExceeded;
        try self.bytes.appendSlice(self.alloc, bytes);
    }

    pub fn finish(self: *ScanResponseCapture) !ScanResponse {
        return .{ .ndjson = try self.bytes.toOwnedSlice(self.alloc) };
    }

    pub fn sink(self: *ScanResponseCapture) ScanStreamSink {
        return .{ .context = self, .start_fn = start, .write_fn = write };
    }

    fn start(_: ?*anyopaque) anyerror!void {}

    fn write(raw: ?*anyopaque, bytes: []const u8) anyerror!void {
        const self: *ScanResponseCapture = @ptrCast(@alignCast(raw orelse return error.InvalidArgument));
        try self.append(bytes);
    }
};

pub const ScanStreamSink = @import("../runtime_scan_sink.zig").ScanStreamSink;

pub const ContentHashEntry = struct {
    id: []u8,
    hash: db_types.DocumentContentHash,

    pub fn deinit(self: *ContentHashEntry, alloc: std.mem.Allocator) void {
        alloc.free(self.id);
        self.* = undefined;
    }
};

pub const ContentHashScanResponse = struct {
    entries: []ContentHashEntry,

    pub fn deinit(self: *ContentHashScanResponse, alloc: std.mem.Allocator) void {
        for (self.entries) |*entry| entry.deinit(alloc);
        if (self.entries.len > 0) alloc.free(self.entries);
        self.* = undefined;
    }
};

pub const TextStatsResponse = struct {
    fields: []const distributed_stats_mod.TextFieldStats,

    pub fn deinit(self: *TextStatsResponse, alloc: std.mem.Allocator) void {
        distributed_stats_mod.deinitTextFieldStats(alloc, self.fields);
        self.* = undefined;
    }
};

pub const BackgroundTextStatsResponse = struct {
    background_fields: []const background_text_stats.DistributedBackgroundTextStats,

    pub fn deinit(self: *BackgroundTextStatsResponse, alloc: std.mem.Allocator) void {
        background_text_stats.deinitAll(alloc, self.background_fields);
        self.* = undefined;
    }
};

pub const LsmStorageStats = runtime_status.LsmStorageStats;
pub const ObservedDynamicFieldCapabilitySet = dynamic_field_capability.ObservedDynamicFieldCapabilitySet;
pub const DynamicFieldObservationQuery = dynamic_field_capability.ObservationQuery;

pub const ParsedTextStatsHttpResponse = union(enum) {
    fields: TextStatsResponse,
    background_fields: BackgroundTextStatsResponse,

    pub fn deinit(self: *ParsedTextStatsHttpResponse, alloc: std.mem.Allocator) void {
        switch (self.*) {
            .fields => |*value| value.deinit(alloc),
            .background_fields => |*value| value.deinit(alloc),
        }
        self.* = undefined;
    }
};
/// Request-owned immutable topology plus a read adapter bound to that topology.
pub const RoutingSessionHandle = opaque {};
pub const IncomingGraphRouteCache = opaque {};

pub const JoinReadView = struct {
    /// The statement binding owns this fork until join delivery or rollback.
    join_targets: []RelationalSnapshotTarget = &.{},
    joined_snapshot: ?RelationalStatementSnapshot = null,
    /// Only pre-evaluation owner admission can invalidate the entire binding.
    /// A failed cursor, scoring pass or delivery must never set this.
    admission_topology_changed: bool = false,
    /// Server-owned routing lease; only server adapters interpret this handle.
    routing_session: ?*RoutingSessionHandle = null,
    source: TableReadSource,
    destroy: *const fn (*JoinReadView) void,

    pub fn deinit(self: *JoinReadView) void {
        self.destroy(self);
    }
};
pub const StatementReadFence = @import("../storage/statement_read_fence.zig").Fence;
/// Immutable table metadata borrowed only during a local admission wave.
/// Each returned fence owns its own storage lease and outlives this batch.
pub const StatementDescriptors = struct {
    /// Measured at the admitting source, including failed observations.
    /// No provider identity, policy contents or reader survives in a profile.
    pub const PolicyTiming = struct {
        elapsed_ns: u64 = 0,
        checks: usize = 0,
    };

    /// One authoritative observation per admission wave. The table name is
    /// borrowed for exactly the batch lifetime, like the owner itself.
    reused_projection: bool = false,
    policy: ?struct { owner: *anyopaque, table: []const u8, version: [64]u8 } = null,
    ptr: *anyopaque,
    capture: *const fn (*anyopaque, *anyopaque, std.mem.Allocator, metadata_api.CatalogRouteFence, u64, []const u8, db_types.ScanOptions, read_gate.ReadConsistency) anyerror!?StatementReadFence,
    release: *const fn (*anyopaque) void,
};
pub const FrozenBinding = @import("../storage/db/relational/rows/frozen_contract.zig").Binding;

pub const RelationalStatementScan = struct {
    table: []const u8,
    /// Exact physical generation resolved by the SQL binder.
    table_id: ?u64 = null,
    from: []const u8 = "",
    to: []const u8 = "",
    opts: db_types.ScanOptions,
};
pub const RelationalStatementRead = struct {
    ptr: *anyopaque,
    views: []const RelationalReadView,
    vtable: *const VTable,
    boundary_dispatch: Abi.Dispatch = Abi.local_dispatch,
    pub const OwnerRangeProof = @import("range_read_guards.zig").OwnerRangeProof;
    pub const VTable = struct {
        close: *const fn (*anyopaque) void,
        range_proofs: ?*const fn (*anyopaque, std.mem.Allocator, usize) anyerror![]OwnerRangeProof = null,
    };
    const Abi = @import("../runtime_callback_abi.zig").Boundary(VTable);

    pub fn deinit(self: @This()) void {
        Abi.call("close", self.boundary_dispatch, self.vtable.close, .{self.ptr}) catch unreachable;
    }
    pub fn rangeProofs(self: @This(), alloc: std.mem.Allocator, scan_index: usize) ![]OwnerRangeProof {
        const callback = self.vtable.range_proofs orelse return error.SqlRangeTrackingRequired;
        return Abi.call("range_proofs", self.boundary_dispatch, callback, .{ self.ptr, alloc, scan_index });
    }
};

/// A transaction-scoped, owner-local visibility cut. Unlike a collection of
/// fresh open_relational_read calls, later open() calls fork one immutable
/// storage snapshot. Providers may return this only when writes between opens
/// cannot alter the observed cut. Each returned cursor must be closed before
/// the snapshot, and the SQL transaction must retain its range proofs through
/// the same atomic commit as its mutations.
pub const RelationalStatementSnapshot = struct {
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: Abi.Dispatch = Abi.local_dispatch,
    pub const GraphRead = @import("../storage/statement_read_fence.zig").RetainedGraphRead;
    pub const GuardedRead = struct {
        view: RelationalReadView,
        /// Issued by the authenticated routed owner for this exact delayed
        /// scan, not assembled from a logical table name or a raw counter.
        /// The callback allocates this slice and nested proofs in `alloc`.
        owner_proofs: []const @import("range_read_guards.zig").OwnerRangeProof,
    };
    pub const VTable = struct {
        contains_table: ?*const fn (*anyopaque, u64) bool = null,
        renew: ?*const fn (*anyopaque, ?u64) anyerror!void = null,
        open: *const fn (*anyopaque, std.mem.Allocator, RelationalStatementScan) anyerror!RelationalReadView,
        /// SQL mutation consumers require this stronger entry point. An
        /// owner-local snapshot without a route-fenced commit proof is useful
        /// for read-only scans but is NOT a serializable SQL read set.
        open_guarded: ?*const fn (*anyopaque, std.mem.Allocator, RelationalStatementScan) anyerror!GuardedRead = null,
        /// Adjacency must come from the same retained owner cut as row reads.
        /// Group zero resolves the source key against the captured topology;
        /// it never acquires a replacement storage snapshot.
        graph_page: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, u64, GraphRead.Request) anyerror!GraphRead.Page = null,
        close: *const fn (*anyopaque) void,
    };
    const Abi = @import("../runtime_callback_abi.zig").Boundary(VTable);

    pub fn containsTable(self: @This(), table_id: u64) bool {
        const contains = self.vtable.contains_table orelse return false;
        return Abi.call("contains_table", self.boundary_dispatch, contains, .{ self.ptr, table_id }) catch false;
    }
    pub fn open(self: @This(), alloc: std.mem.Allocator, scan: RelationalStatementScan) !RelationalReadView {
        return Abi.call("open", self.boundary_dispatch, self.vtable.open, .{ self.ptr, alloc, scan });
    }
    pub fn openGuarded(self: @This(), alloc: std.mem.Allocator, scan: RelationalStatementScan) !GuardedRead {
        const callback = self.vtable.open_guarded orelse return error.SqlRangeTrackingRequired;
        const result = try Abi.call("open_guarded", self.boundary_dispatch, callback, .{ self.ptr, alloc, scan });
        errdefer result.view.deinit();
        errdefer {
            for (result.owner_proofs) |owner| alloc.free(owner.proofs);
            alloc.free(result.owner_proofs);
        }
        try @import("range_read_guards.zig").validate(result.owner_proofs);
        return result;
    }
    pub fn renew(self: @This(), deadline_ns: ?u64) !void {
        const callback = self.vtable.renew orelse return;
        return Abi.call("renew", self.boundary_dispatch, callback, .{ self.ptr, deadline_ns });
    }
    pub fn graphPage(self: @This(), alloc: std.mem.Allocator, table: []const u8, group_id: u64, request: GraphRead.Request) !GraphRead.Page {
        try request.check();
        const callback = self.vtable.graph_page orelse return error.SqlStatementSnapshotRequired;
        var page = try Abi.call("graph_page", self.boundary_dispatch, callback, .{ self.ptr, alloc, table, group_id, request });
        errdefer page.deinit(alloc);
        try page.proof.validate();
        try request.check();
        return page;
    }
    pub fn deinit(self: @This()) void {
        Abi.call("close", self.boundary_dispatch, self.vtable.close, .{self.ptr}) catch unreachable;
    }
};

/// Complete native table cohort selected before publishing a transaction cut.
/// Bounds apply to targets and aggregate owners, not to rows in those tables.
pub const RelationalSnapshotTarget = struct {
    relation_owner_minter: ?@import("../common/relation_owner_authority.zig").Minter = null,
    table: []const u8,
    schema_version: u32,
    table_id: ?u64 = null,
    /// Union of graph indexes used by all aliases of this physical table.
    /// Captured under its row fence before the statement cut is published.
    graph_indexes: []const []const u8 = &.{},
    text_index: bool = false,
};

pub const PrivateLookup = @import("private_lookup_controls.zig");

/// Callers retain this value until the synchronous graph operation finishes.
/// The controlled request and route may both borrow the joined cancellation.
pub const GraphAdmission = struct {
    pair: routing.AdmissionCancellation,

    pub fn bind(self: *@This(), group_id: u64, route: *?metadata_api.CatalogRouteFence, input: anytype) !@TypeOf(input) {
        var req = input;
        if (distributed_graph.executionDeadlineFromTimeoutMs(input.timeout_ms)) |limit|
            req.execution_deadline_ns = @min(req.execution_deadline_ns orelse limit, limit);
        self.pair = .{
            .request = req.cancellation orelse .none,
            .admission = if (route.*) |fence| fence.admission_cancellation else .none,
        };
        if (self.pair.admission.ptr != null) req.cancellation = self.pair.token();
        if (route.*) |*fence| {
            if (group_id != fence.route.group_id or (req.topology_epoch != 0 and req.topology_epoch != fence.topology_epoch))
                return error.TopologyChanged;
            const clock: routing.RoutingBudget = .{};
            if (clock.deadlineFrom(.{ .deadline_ns = fence.admission_deadline_ns, .io = fence.admission_deadline_io })) |limit|
                req.execution_deadline_ns = @min(req.execution_deadline_ns orelse limit, limit);
            fence.admission_deadline_ns = req.execution_deadline_ns;
            fence.admission_deadline_io = null;
            fence.admission_cancellation = req.cancellation orelse .none;
        }
        const budget = routing.RouteBudget.fromRequest(req);
        try budget.checkpoint();
        return req;
    }
};

pub const TableReadSource = struct {
    pub fn observeOpeningGroups(self: TableReadSource, table: []const u8, table_id: u64, statuses: *?runtime_status.LocalTableRuntimeStatuses) void {
        const observer = self.opening_observer orelse return;
        const opening = observer.sample(observer.ptr, table, table_id);
        for (opening.slots) |slot| if (slot != null) {
            if (statuses.* == null) statuses.* = .{};
            statuses.*.?.opening = opening;
            return;
        };
    }

    /// Read authoritative generations through the same routed ownership/read
    /// barrier as point reads. Empty is the exact first-range logical key;
    /// transport substitutes a path placeholder only after selecting its owner.
    pub fn integrityCatalog(self: TableReadSource, alloc: std.mem.Allocator, table_name: []const u8) !?LookupResponse {
        return self.lookup(alloc, table_name, "", .{ .relational_integrity_catalog = true }, .read_index);
    }

    pub fn integrityActionPage(self: TableReadSource, alloc: std.mem.Allocator, table_name: []const u8, routing_key: []const u8) !?LookupResponse {
        if (routing_key.len != 32) return error.InvalidArgument;
        return self.lookup(alloc, table_name, routing_key, .{ .relational_integrity_action = true }, .read_index);
    }

    pub fn integrityJobs(self: TableReadSource, alloc: std.mem.Allocator, table_name: []const u8, range_key: []const u8, request_json: []const u8) !?LookupResponse {
        if (request_json.len == 0 or request_json.len > 4096) return error.InvalidArgument;
        return self.lookup(alloc, table_name, range_key, .{ .relational_integrity_jobs_json = request_json }, .read_index);
    }

    pub fn integrityActivation(self: TableReadSource, alloc: std.mem.Allocator, table_name: []const u8, range_key: []const u8, request_json: []const u8) !?LookupResponse {
        if (request_json.len == 0 or request_json.len > 4096) return error.InvalidArgument;
        return self.lookup(alloc, table_name, range_key, .{ .relational_activation_json = request_json }, .read_index);
    }

    pub fn topologyStatus(self: TableReadSource, alloc: std.mem.Allocator, table_name: []const u8, range_key: []const u8, request_json: []const u8) !?LookupResponse {
        return self.lookup(alloc, table_name, range_key, .{ .relational_topology_json = request_json }, .read_index);
    }

    /// Set only by owners/routers enforcing the resolved filter before projection.
    supports_credential_filtered_lookup: bool = false,
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,
    /// Provider guarantees read_index never downgrades to a stale read. Only
    /// such a successful lookup may certify absence to another replica.
    strict_read_index_absence: bool = false,
    // The driving page must share the owner cut with its secondary inputs.
    joined_statement: bool = false,
    // Local diagnostics only. Routed sources forward the same observer.
    opening_observer: ?struct {
        ptr: *anyopaque,
        sample: *const fn (*anyopaque, []const u8, u64) runtime_status.OpeningGroups,
    } = null,

    /// Requires a retained Raft ownership proof, not only a local apply lock.
    remote_statement_fences_safe: bool = false,
    remote_published_prefix: bool = false,
    /// One non-replicated process owns all participating ranges. This
    /// never authorizes a remote capture or a standby read.
    standalone_statement_owner: bool = false,
    /// Retained statement snapshots carry durable native range observations.
    /// Callback availability alone does not certify serializable reads.
    supports_sql_range_guards: bool = false,
    /// A group-local receiver must validate this fence before opening storage.
    /// Only the coordinator may select a different replica for a captured read.
    route_fence: ?metadata_api.CatalogRouteFence = null,

    pub const VTable = struct {
        /// Read-index/topology admission only: no primary lookup, RLS
        /// evaluation, row materialization, or retained mutation fence.
        admit_statement_read_group_local_routed: ?*const fn (*anyopaque, std.mem.Allocator, metadata_api.CatalogRouteFence, u64, []const u8) anyerror!void = null,
        open_cypher_statement: ?*const fn (*anyopaque, std.mem.Allocator, @import("../storage/cypher_read.zig").Statement) anyerror!@import("../storage/cypher_read.zig").Read = null,
        /// First-party routing binds each read to a linearizable policy
        /// observation. The fixed-size return owns its identity across hops.
        privacy_policy_version: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, routing.RoutingBudget) anyerror![64]u8 = null,
        /// Optional owner-local dynamic read set. A distributed router must
        /// not implement this with independently captured shard snapshots.
        open_relational_snapshot_cohort: ?*const fn (*anyopaque, std.mem.Allocator, []const RelationalSnapshotTarget, read_gate.ReadConsistency, ?CancellationToken, ?u64) anyerror!RelationalStatementSnapshot = null,
        open_relational_statement_snapshot: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, u32, read_gate.ReadConsistency, ?CancellationToken, ?u64) anyerror!RelationalStatementSnapshot = null,
        open_relational_statement_snapshot_group_local_routed: ?*const fn (*anyopaque, std.mem.Allocator, metadata_api.CatalogRouteFence, u64, []const u8, read_gate.ReadConsistency, ?CancellationToken, ?u64) anyerror!RelationalStatementSnapshot = null,
        open_relational_statement: ?*const fn (*anyopaque, std.mem.Allocator, []const RelationalStatementScan, read_gate.ReadConsistency) anyerror!RelationalStatementRead = null,
        open_relational_read: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, []const u8, []const u8, db_types.ScanOptions, read_gate.ReadConsistency) anyerror!?RelationalReadView = null,
        open_frozen_relational_span: ?*const fn (*anyopaque, std.mem.Allocator, RelationalStatementScan, []const FrozenBinding) anyerror!RelationalReadView = null,
        open_frozen_relational_read_group_local_routed: ?*const fn (*anyopaque, std.mem.Allocator, metadata_api.CatalogRouteFence, []const u8, FrozenBinding, []const u8, []const u8, db_types.ScanOptions) anyerror!RelationalReadView = null,
        open_relational_read_group_local_routed: ?*const fn (*anyopaque, std.mem.Allocator, metadata_api.CatalogRouteFence, u64, []const u8, []const u8, []const u8, db_types.ScanOptions, read_gate.ReadConsistency) anyerror!?RelationalReadView = null,
        statement_descriptors: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, db_types.ScanOptions, ?*const metadata_api.CatalogRouteFence) anyerror!?StatementDescriptors = null,
        try_statement_read_fence_group_local_routed: ?*const fn (*anyopaque, std.mem.Allocator, metadata_api.CatalogRouteFence, u64, []const u8, db_types.ScanOptions, read_gate.ReadConsistency) anyerror!?StatementReadFence = null,
        acquire_join_view: ?*const fn (*anyopaque, std.mem.Allocator, @import("routing_budget.zig").RouteBudget) anyerror!*JoinReadView = null,

        lookup: *const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            key: []const u8,
            opts: db_types.LookupOptions,
            consistency: read_gate.ReadConsistency,
        ) anyerror!?LookupResponse,
        scan: *const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            from_key: []const u8,
            to_key: []const u8,
            opts: db_types.ScanOptions,
            consistency: read_gate.ReadConsistency,
        ) anyerror!?ScanResponse,
        scan_stream: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            from_key: []const u8,
            to_key: []const u8,
            opts: db_types.ScanOptions,
            consistency: read_gate.ReadConsistency,
            sink: ScanStreamSink,
        ) anyerror!bool = null,
        query: *const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            req: db_types.SearchRequest,
            consistency: read_gate.ReadConsistency,
        ) anyerror!?query_api.QueryResponse,
        query_with_delivery: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            req: db_types.SearchRequest,
            consistency: read_gate.ReadConsistency,
            delivery: ?query_api.Delivery,
        ) anyerror!?query_api.QueryResponse = null,
        preflight_query: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            req: db_types.SearchRequest,
            consistency: read_gate.ReadConsistency,
            max_work: u32,
        ) anyerror!?runtime_preflight.RuntimePreflightSummary = null,
        preflight_query_group_local: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            req: db_types.SearchRequest,
            consistency: read_gate.ReadConsistency,
            max_work: u32,
        ) anyerror!?runtime_preflight.RuntimePreflightSummary = null,
        preflight_query_group_local_routed: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            fence: metadata_api.CatalogRouteFence,
            group_id: u64,
            table_name: []const u8,
            req: db_types.SearchRequest,
            consistency: read_gate.ReadConsistency,
            max_work: u32,
        ) anyerror!?runtime_preflight.RuntimePreflightSummary = null,
        lookup_group_local: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            key: []const u8,
            opts: db_types.LookupOptions,
            consistency: read_gate.ReadConsistency,
        ) anyerror!?LookupResponse = null,
        lookup_group_local_routed: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            fence: metadata_api.CatalogRouteFence,
            group_id: u64,
            table_name: []const u8,
            key: []const u8,
            opts: db_types.LookupOptions,
            consistency: read_gate.ReadConsistency,
        ) anyerror!?LookupResponse = null,
        scan_group_local: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            from_key: []const u8,
            to_key: []const u8,
            opts: db_types.ScanOptions,
            consistency: read_gate.ReadConsistency,
        ) anyerror!?ScanResponse = null,
        scan_group_local_stream: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            from_key: []const u8,
            to_key: []const u8,
            opts: db_types.ScanOptions,
            consistency: read_gate.ReadConsistency,
            sink: ScanStreamSink,
        ) anyerror!bool = null,
        scan_group_local_routed: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            fence: metadata_api.CatalogRouteFence,
            group_id: u64,
            table_name: []const u8,
            from_key: []const u8,
            to_key: []const u8,
            opts: db_types.ScanOptions,
            consistency: read_gate.ReadConsistency,
        ) anyerror!?ScanResponse = null,
        scan_group_local_routed_stream: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            fence: metadata_api.CatalogRouteFence,
            group_id: u64,
            table_name: []const u8,
            from_key: []const u8,
            to_key: []const u8,
            opts: db_types.ScanOptions,
            consistency: read_gate.ReadConsistency,
            sink: ScanStreamSink,
        ) anyerror!bool = null,
        query_group_local: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            req: db_types.SearchRequest,
            consistency: read_gate.ReadConsistency,
        ) anyerror!?query_api.QueryResponse = null,
        query_group_local_routed: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            fence: metadata_api.CatalogRouteFence,
            group_id: u64,
            table_name: []const u8,
            req: db_types.SearchRequest,
            consistency: read_gate.ReadConsistency,
        ) anyerror!?query_api.QueryResponse = null,
        search_result_group_local: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            req: db_types.SearchRequest,
            consistency: read_gate.ReadConsistency,
        ) anyerror!?db_types.SearchResult = null,
        search_result_group_local_routed: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            fence: metadata_api.CatalogRouteFence,
            group_id: u64,
            table_name: []const u8,
            req: db_types.SearchRequest,
            consistency: read_gate.ReadConsistency,
        ) anyerror!?db_types.SearchResult = null,
        text_stats_group_local: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            body: []const u8,
        ) anyerror!?query_api.QueryResponse = null,
        text_stats_group_local_routed: ?*const fn (*anyopaque, std.mem.Allocator, metadata_api.CatalogRouteFence, u64, []const u8, []const u8) anyerror!?query_api.QueryResponse = null,
        algebraic_partials_group_local: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            body: []const u8,
        ) anyerror!?query_api.QueryResponse = null,
        algebraic_partials_group_local_routed: ?*const fn (*anyopaque, std.mem.Allocator, metadata_api.CatalogRouteFence, u64, []const u8, []const u8) anyerror!?query_api.QueryResponse = null,
        join_partition_group_local: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            body: []const u8,
        ) anyerror!?query_api.QueryResponse = null,
        join_rows_group_local: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            body: []const u8,
        ) anyerror!?query_api.QueryResponse = null,
        join_unmatched_group_local: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            body: []const u8,
        ) anyerror!?query_api.QueryResponse = null,
        join_finalize_group_local: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            body: []const u8,
        ) anyerror!?query_api.QueryResponse = null,
        join_partition_group_local_with_timeout: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            body: []const u8,
            timeout_ms: ?u32,
        ) anyerror!?query_api.QueryResponse = null,
        join_rows_group_local_with_timeout: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            body: []const u8,
            timeout_ms: ?u32,
        ) anyerror!?query_api.QueryResponse = null,
        join_unmatched_group_local_with_timeout: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            body: []const u8,
            timeout_ms: ?u32,
        ) anyerror!?query_api.QueryResponse = null,
        join_finalize_group_local_with_timeout: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            body: []const u8,
            timeout_ms: ?u32,
        ) anyerror!?query_api.QueryResponse = null,
        join_partition_group_local_routed_with_timeout: ?*const fn (*anyopaque, std.mem.Allocator, metadata_api.CatalogRouteFence, u64, []const u8, []const u8, ?u32) anyerror!?query_api.QueryResponse = null,
        join_rows_group_local_routed_with_timeout: ?*const fn (*anyopaque, std.mem.Allocator, metadata_api.CatalogRouteFence, u64, []const u8, []const u8, ?u32) anyerror!?query_api.QueryResponse = null,
        join_unmatched_group_local_routed_with_timeout: ?*const fn (*anyopaque, std.mem.Allocator, metadata_api.CatalogRouteFence, u64, []const u8, []const u8, ?u32) anyerror!?query_api.QueryResponse = null,
        join_finalize_group_local_routed_with_timeout: ?*const fn (*anyopaque, std.mem.Allocator, metadata_api.CatalogRouteFence, u64, []const u8, []const u8, ?u32) anyerror!?query_api.QueryResponse = null,
        join_job_state_group_local: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            body: []const u8,
        ) anyerror!?query_api.QueryResponse = null,
        graph_expand_group_local: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            req: distributed_graph.GraphExpandRequest,
            consistency: read_gate.ReadConsistency,
        ) anyerror!?distributed_graph.GraphExpandResponse = null,
        graph_expand_group_local_routed: ?*const fn (*anyopaque, std.mem.Allocator, metadata_api.CatalogRouteFence, u64, []const u8, distributed_graph.GraphExpandRequest, read_gate.ReadConsistency) anyerror!?distributed_graph.GraphExpandResponse = null,
        graph_hydrate_group_local: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            req: distributed_graph.GraphHydrateRequest,
            consistency: read_gate.ReadConsistency,
        ) anyerror!?distributed_graph.GraphHydrateResponse = null,
        graph_hydrate_group_local_routed: ?*const fn (*anyopaque, std.mem.Allocator, metadata_api.CatalogRouteFence, u64, []const u8, distributed_graph.GraphHydrateRequest, read_gate.ReadConsistency) anyerror!?distributed_graph.GraphHydrateResponse = null,
        graph_edges_group_local: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            req: distributed_graph.GraphEdgesRequest,
            consistency: read_gate.ReadConsistency,
        ) anyerror!?distributed_graph.GraphEdgesResponse = null,
        graph_edges_group_local_routed: ?*const fn (*anyopaque, std.mem.Allocator, metadata_api.CatalogRouteFence, u64, []const u8, distributed_graph.GraphEdgesRequest, read_gate.ReadConsistency) anyerror!?distributed_graph.GraphEdgesResponse = null,
        local_runtime_statuses: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
        ) anyerror!?runtime_status.LocalTableRuntimeStatuses = null,
        lsm_storage_stats: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
        ) anyerror!?LsmStorageStats = null,
        observed_dynamic_field_capability_sets: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            observation: DynamicFieldObservationQuery,
        ) anyerror!?[]ObservedDynamicFieldCapabilitySet = null,
        document_artifact_manifest: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            doc_key: []const u8,
            artifact_name: []const u8,
            consistency: read_gate.ReadConsistency,
        ) anyerror!?db_types.DocumentArtifactManifest = null,
        document_artifact_manifest_controlled: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            doc_key: []const u8,
            artifact_name: []const u8,
            consistency: read_gate.ReadConsistency,
            opts: db_types.LookupOptions,
        ) anyerror!?db_types.DocumentArtifactManifest = null,
        document_artifact_manifests: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            doc_key: []const u8,
            consistency: read_gate.ReadConsistency,
            opts: db_types.LookupOptions,
        ) anyerror!?db_types.DocumentArtifactManifestList = null,
        document_artifact_manifest_group_local: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            doc_key: []const u8,
            artifact_name: []const u8,
            consistency: read_gate.ReadConsistency,
        ) anyerror!?db_types.DocumentArtifactManifest = null,
        document_artifact_manifest_group_local_controlled: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            doc_key: []const u8,
            artifact_name: []const u8,
            consistency: read_gate.ReadConsistency,
            opts: db_types.LookupOptions,
        ) anyerror!?db_types.DocumentArtifactManifest = null,
        document_artifact_manifest_group_local_routed: ?*const fn (*anyopaque, std.mem.Allocator, metadata_api.CatalogRouteFence, u64, []const u8, []const u8, []const u8, read_gate.ReadConsistency) anyerror!?db_types.DocumentArtifactManifest = null,
        document_artifact_manifest_group_local_routed_controlled: ?*const fn (*anyopaque, std.mem.Allocator, metadata_api.CatalogRouteFence, u64, []const u8, []const u8, []const u8, read_gate.ReadConsistency, db_types.LookupOptions) anyerror!?db_types.DocumentArtifactManifest = null,
        document_artifact_manifests_group_local: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            table_name: []const u8,
            doc_key: []const u8,
            consistency: read_gate.ReadConsistency,
            opts: db_types.LookupOptions,
        ) anyerror!?db_types.DocumentArtifactManifestList = null,
        document_artifact_manifests_group_local_routed: ?*const fn (*anyopaque, std.mem.Allocator, metadata_api.CatalogRouteFence, u64, []const u8, []const u8, read_gate.ReadConsistency, db_types.LookupOptions) anyerror!?db_types.DocumentArtifactManifestList = null,
        bind_incoming_graph_routes: ?*const fn (
            ptr: *anyopaque,
            cache: *IncomingGraphRouteCache,
        ) void = null,
        /// Immutable publication only. Never opens an owner or asks storage to refresh.
        published_runtime_statuses: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
        ) anyerror!?runtime_status.LocalTableRuntimeStatuses = null,
    };
    const BoundaryAbi = runtime_callback_abi.Boundary(VTable);

    /// The deadline uses native MONOTONIC.
    pub fn privacyPolicyVersion(self: TableReadSource, a: std.mem.Allocator, table: []const u8, deadline: ?u64) ![64]u8 {
        return self.privacyPolicyVersionWithBudget(a, table, .init(deadline));
    }

    pub fn privacyPolicyVersionWithBudget(self: TableReadSource, a: std.mem.Allocator, table: []const u8, budget: routing.RoutingBudget) ![64]u8 {
        const capture = self.vtable.privacy_policy_version orelse return error.PrivacyReadFenceUnavailable;
        try budget.checkpoint();
        const version = try BoundaryAbi.call("privacy_policy_version", self.boundary_dispatch, capture, .{ self.ptr, a, table, budget });
        try budget.checkpoint();
        return version;
    }

    fn privacyFence(self: TableReadSource, a: std.mem.Allocator, table: []const u8, budget: routing.RoutingBudget, expected: ?[64]u8) !?[64]u8 {
        if (self.vtable.privacy_policy_version == null) return expected;
        const current = try self.privacyPolicyVersionWithBudget(a, table, budget);
        if (expected) |prior| if (!std.mem.allEqual(u8, &prior, 0) and !std.mem.eql(u8, &prior, &current)) return error.IndexRebuilding;
        return current;
    }

    fn privacyFenceForRequest(self: TableReadSource, a: std.mem.Allocator, table: []const u8, request: anytype, expected: ?[64]u8) !?[64]u8 {
        return self.privacyFence(a, table, routing.RoutingBudget.fromRequest(request), expected);
    }

    fn rejectProtectedOpaqueRead(self: TableReadSource, a: std.mem.Allocator, table: []const u8, budget: routing.RoutingBudget) !void {
        if (try self.privacyFence(a, table, budget, null)) |version| if (!std.mem.allEqual(u8, &version, 0)) return error.UnsupportedQueryRequest;
    }

    pub fn openRelationalRead(self: TableReadSource, alloc: std.mem.Allocator, table_name: []const u8, from_key: []const u8, to_key: []const u8, opts: db_types.ScanOptions, consistency: read_gate.ReadConsistency) !?RelationalReadView {
        // Group ingress must validate a routed fence. An unfenced callback
        // cannot be used to bypass that contract.
        if (self.route_fence != null) return null;
        const open = self.vtable.open_relational_read orelse return null;
        var fenced = opts;
        fenced.privacy_policy_version = try self.privacyFenceForRequest(alloc, table_name, opts, opts.privacy_policy_version);
        return BoundaryAbi.call("open_relational_read", self.boundary_dispatch, open, .{ self.ptr, alloc, table_name, from_key, to_key, fenced, consistency });
    }

    pub fn openRelationalStatement(self: TableReadSource, alloc: std.mem.Allocator, scans: []const RelationalStatementScan, consistency: read_gate.ReadConsistency) !RelationalStatementRead {
        if (self.route_fence != null) return error.SqlStatementSnapshotRequired;
        const fenced = try alloc.dupe(RelationalStatementScan, scans);
        defer alloc.free(fenced);
        for (fenced) |*scan_request| scan_request.opts.privacy_policy_version = try self.privacyFenceForRequest(alloc, scan_request.table, scan_request.opts, scan_request.opts.privacy_policy_version);
        const callback = self.vtable.open_relational_statement orelse return error.SqlStatementSnapshotRequired;
        return BoundaryAbi.call("open_relational_statement", self.boundary_dispatch, callback, .{ self.ptr, alloc, fenced, consistency });
    }

    /// Providers must capture every target while the entire owner cohort is
    /// fenced. Falling back to independent per-table snapshots is unsafe.
    pub fn openRelationalSnapshotCohort(self: TableReadSource, alloc: std.mem.Allocator, targets: []const RelationalSnapshotTarget, consistency: read_gate.ReadConsistency, cancellation: ?CancellationToken, deadline_ns: ?u64) !RelationalStatementSnapshot {
        if (self.route_fence != null) return error.SqlStatementSnapshotRequired;
        if (targets.len > 256) return error.SqlProgramLimitExceeded;
        const callback = self.vtable.open_relational_snapshot_cohort orelse return error.SqlStatementSnapshotRequired;
        return BoundaryAbi.call("open_relational_snapshot_cohort", self.boundary_dispatch, callback, .{ self.ptr, alloc, targets, consistency, cancellation, deadline_ns });
    }

    pub fn openRelationalStatementSnapshot(self: TableReadSource, alloc: std.mem.Allocator, table: []const u8, schema_version: u32, consistency: read_gate.ReadConsistency, cancellation: ?CancellationToken, deadline_ns: ?u64) !RelationalStatementSnapshot {
        if (self.route_fence != null) return error.SqlStatementSnapshotRequired;
        if (self.vtable.privacy_policy_version != null) {
            const version = try self.privacyPolicyVersionWithBudget(alloc, table, .{ .deadline_ns = deadline_ns, .cancellation = cancellation orelse .none });
            if (!std.mem.allEqual(u8, &version, 0)) return error.UnsupportedSqlExecution;
        }
        const callback = self.vtable.open_relational_statement_snapshot orelse return error.SqlStatementSnapshotRequired;
        return BoundaryAbi.call("open_relational_statement_snapshot", self.boundary_dispatch, callback, .{ self.ptr, alloc, table, schema_version, consistency, cancellation, deadline_ns });
    }

    /// deadline_ns is an absolute platform monotonic deadline for the
    /// snapshot. The route fence may borrow a different clock for admission.
    /// Both limits apply during capture.
    pub fn openRelationalStatementSnapshotGroupLocal(self: TableReadSource, alloc: std.mem.Allocator, group: u64, table: []const u8, consistency: read_gate.ReadConsistency, cancellation: ?CancellationToken, deadline_ns: ?u64) !RelationalStatementSnapshot {
        try self.rejectProtectedOpaqueRead(alloc, table, .{ .deadline_ns = deadline_ns, .cancellation = cancellation orelse .none });
        const fence = self.route_fence orelse return error.CatalogRouteFenceRequired;
        const callback = self.vtable.open_relational_statement_snapshot_group_local_routed orelse return error.SqlStatementSnapshotRequired;
        return BoundaryAbi.call("open_relational_statement_snapshot_group_local_routed", self.boundary_dispatch, callback, .{ self.ptr, alloc, fence, group, table, consistency, cancellation, deadline_ns });
    }

    pub fn openFrozenRelationalSpan(self: TableReadSource, alloc: std.mem.Allocator, input: RelationalStatementScan, bindings: []const FrozenBinding) !RelationalReadView {
        if (self.route_fence != null or input.table_id == null or bindings.len == 0 or bindings.len > 256)
            return error.SqlStatementSnapshotRequired;
        try self.rejectProtectedOpaqueRead(alloc, input.table, .fromRequest(input.opts));
        const open = self.vtable.open_frozen_relational_span orelse return error.SqlStatementSnapshotRequired;
        return BoundaryAbi.call("open_frozen_relational_span", self.boundary_dispatch, open, .{ self.ptr, alloc, input, bindings });
    }

    pub fn openFrozenRelationalReadGroupLocal(self: TableReadSource, alloc: std.mem.Allocator, table: []const u8, binding: FrozenBinding, from: []const u8, to: []const u8, opts: db_types.ScanOptions) !RelationalReadView {
        try self.rejectProtectedOpaqueRead(alloc, table, .fromRequest(opts));
        const fence = self.route_fence orelse return error.CatalogRouteFenceRequired;
        const open = self.vtable.open_frozen_relational_read_group_local_routed orelse return error.SqlStatementSnapshotRequired;
        return BoundaryAbi.call("open_frozen_relational_read_group_local_routed", self.boundary_dispatch, open, .{ self.ptr, alloc, fence, table, binding, from, to, opts });
    }

    pub fn openRelationalReadGroupLocal(self: TableReadSource, alloc: std.mem.Allocator, group: u64, table: []const u8, from: []const u8, to: []const u8, opts: db_types.ScanOptions, consistency: read_gate.ReadConsistency) !?RelationalReadView {
        try self.rejectProtectedOpaqueRead(alloc, table, .fromRequest(opts));
        const fence = self.route_fence orelse return null;
        const open = self.vtable.open_relational_read_group_local_routed orelse return null;
        return BoundaryAbi.call("open_relational_read_group_local_routed", self.boundary_dispatch, open, .{ self.ptr, alloc, fence, group, table, from, to, opts, consistency });
    }

    pub fn acquireJoinView(self: TableReadSource, alloc: std.mem.Allocator, budget: @import("routing_budget.zig").RouteBudget) !?*JoinReadView {
        const acquire = self.vtable.acquire_join_view orelse return null;
        return try BoundaryAbi.call("acquire_join_view", self.boundary_dispatch, acquire, .{ self.ptr, alloc, budget });
    }

    /// Null means temporarily busy, not an unsupported provider. Callers must
    /// release earlier owners before retrying acquisition on any participant.
    pub fn tryStatementReadFenceGroupLocal(self: TableReadSource, alloc: std.mem.Allocator, group: u64, table: []const u8, opts: db_types.ScanOptions, consistency: read_gate.ReadConsistency) !?StatementReadFence {
        return self.tryStatementReadFenceWithDescriptors(alloc, group, table, opts, consistency, null);
    }

    pub fn statementDescriptors(self: TableReadSource, alloc: std.mem.Allocator, table: []const u8, opts: db_types.ScanOptions) !?StatementDescriptors {
        return self.statementDescriptorsAt(alloc, table, opts, null, null);
    }

    /// The borrowed anchor identifies the admitted catalog generation only.
    /// Policy is checked on every acquisition including projection reuse.
    pub fn statementDescriptorsAt(self: TableReadSource, alloc: std.mem.Allocator, table: []const u8, opts: db_types.ScanOptions, anchor: ?*const metadata_api.CatalogRouteFence, timing: ?*StatementDescriptors.PolicyTiming) !?StatementDescriptors {
        const prepare = self.vtable.statement_descriptors orelse return null;
        var descriptors = (try BoundaryAbi.call("statement_descriptors", self.boundary_dispatch, prepare, .{ self.ptr, alloc, table, opts, anchor })) orelse return null;
        errdefer descriptors.release(descriptors.ptr);
        descriptors.policy = null;
        if (self.vtable.privacy_policy_version != null) {
            if (opts.privacy_policy_version) |expected| {
                const clock = @import("antfly_platform").time;
                const start = if (timing != null) clock.monotonicNs() else 0;
                defer if (timing) |sample| {
                    sample.elapsed_ns +|= clock.monotonicNs() -| start;
                    sample.checks +|= 1;
                };
                try self.requireStatementPolicy(alloc, table, expected, .fromRequest(opts));
                descriptors.policy = .{ .owner = self.ptr, .table = table, .version = expected };
            }
        }
        return descriptors;
    }

    /// Unlike an incoming, unbound request, an admitted statement must
    /// distinguish an explicit absence of policy from a missing observation.
    pub fn requireStatementPolicy(self: TableReadSource, alloc: std.mem.Allocator, table: []const u8, expected: [64]u8, budget: routing.RoutingBudget) !void {
        const current = try self.privacyPolicyVersionWithBudget(alloc, table, budget);
        if (!std.mem.eql(u8, &expected, &current)) return error.IndexRebuilding;
    }

    pub fn tryStatementReadFenceWithDescriptors(self: TableReadSource, alloc: std.mem.Allocator, group: u64, table: []const u8, opts: db_types.ScanOptions, consistency: read_gate.ReadConsistency, descriptors: ?StatementDescriptors) !?StatementReadFence {
        var fenced = opts;
        if (if (descriptors) |batch| batch.policy else null) |binding| {
            if (binding.owner != self.ptr or !std.mem.eql(u8, binding.table, table)) return error.TopologyChanged;
            if (!std.meta.eql(opts.privacy_policy_version, @as(?[64]u8, binding.version))) return error.IndexRebuilding;
        } else {
            fenced.privacy_policy_version = try self.privacyFenceForRequest(alloc, table, opts, opts.privacy_policy_version);
        }
        const fence = self.route_fence orelse return error.CatalogRouteFenceRequired;
        if (descriptors) |batch| return batch.capture(batch.ptr, self.ptr, alloc, fence, group, table, fenced, consistency);
        const acquire = self.vtable.try_statement_read_fence_group_local_routed orelse return error.SqlStatementSnapshotRequired;
        return BoundaryAbi.call("try_statement_read_fence_group_local_routed", self.boundary_dispatch, acquire, .{ self.ptr, alloc, fence, group, table, fenced, consistency });
    }
    pub fn openCypherStatement(self: TableReadSource, alloc: std.mem.Allocator, input: @import("../storage/cypher_read.zig").Statement) !@import("../storage/cypher_read.zig").Read {
        const open = self.vtable.open_cypher_statement orelse return error.CypherSnapshotRequired;
        if (self.vtable.privacy_policy_version == null) return BoundaryAbi.call("open_cypher_statement", self.boundary_dispatch, open, .{ self.ptr, alloc, input });
        const tables = try alloc.dupe(@import("../storage/cypher_read.zig").Table, input.tables);
        defer alloc.free(tables);
        for (tables) |*table| table.privacy_policy_version = try self.privacyFence(alloc, table.name, .init(input.deadline_ns), table.privacy_policy_version);
        var fenced = input;
        fenced.tables = tables;
        return BoundaryAbi.call("open_cypher_statement", self.boundary_dispatch, open, .{ self.ptr, alloc, fenced });
    }

    pub fn bindCatalogRouteFenceJson(
        self: *TableReadSource,
        alloc: std.mem.Allocator,
        encoded: []const u8,
        expected_group_id: u64,
        deadline_ns: ?u64,
        cancellation: CancellationToken,
    ) !void {
        if (encoded.len == 0) return;
        var parsed = record_reader.parseFromSlice(metadata_api.CatalogRouteFence, alloc, encoded, .{ .ignore_unknown_fields = false }) catch
            return error.InvalidCatalogRouteFence;
        defer parsed.deinit();
        try parsed.value.validate();
        if (parsed.value.route.group_id != expected_group_id) return error.InvalidCatalogRouteFence;
        parsed.value.admission_deadline_ns = deadline_ns;
        parsed.value.admission_cancellation = cancellation;
        self.route_fence = parsed.value;
    }

    /// Trusted mutation preparation needs genuine primary bytes, not a public
    /// redacted projection. Remote original reads retain main's authenticated
    /// internal-service receiver check; RLS proofs and typed-null flags remain
    /// unchanged. Only primary/observation preimages may select this entrypoint.
    pub fn lookupMutationPreimage(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        key: []const u8,
        opts: db_types.LookupOptions,
    ) !?LookupResponse {
        try @import("mutation_preimage.zig").requireOptions(alloc, opts);
        var original = opts;
        original.privacy_policy_version = try self.privacyFenceForRequest(alloc, table_name, opts, opts.privacy_policy_version);
        original.privacy_original = true;
        return self.lookup(alloc, table_name, key, original, .read_index);
    }

    pub fn lookup(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        key: []const u8,
        opts: db_types.LookupOptions,
        consistency: read_gate.ReadConsistency,
    ) !?LookupResponse {
        const fenced = try self.lookupOptions(alloc, table_name, key, opts);
        return try BoundaryAbi.call("lookup", self.boundary_dispatch, self.vtable.lookup, .{ self.ptr, alloc, table_name, key, fenced, consistency });
    }

    fn lookupOptions(self: TableReadSource, alloc: std.mem.Allocator, table_name: []const u8, key: []const u8, opts: db_types.LookupOptions) !db_types.LookupOptions {
        if (opts.credential_filter_json.len != 0 and !self.supports_credential_filtered_lookup) return error.UnsupportedCredentialFilter;
        var fenced = opts;
        if (!opts.privacy_original and PrivateLookup.classify(key, opts) == null) fenced.privacy_policy_version = try self.privacyFenceForRequest(alloc, table_name, opts, opts.privacy_policy_version);
        return fenced;
    }

    pub fn scan(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        from_key: []const u8,
        to_key: []const u8,
        opts: db_types.ScanOptions,
        consistency: read_gate.ReadConsistency,
    ) !?ScanResponse {
        var fenced = opts;
        if (!opts.privacy_original) fenced.privacy_policy_version = try self.privacyFenceForRequest(alloc, table_name, opts, opts.privacy_policy_version);

        return try BoundaryAbi.call("scan", self.boundary_dispatch, self.vtable.scan, .{ self.ptr, alloc, table_name, from_key, to_key, fenced, consistency });
    }

    pub fn scanStream(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        from_key: []const u8,
        to_key: []const u8,
        opts: db_types.ScanOptions,
        consistency: read_gate.ReadConsistency,
        sink: ScanStreamSink,
    ) !bool {
        var fenced = opts;
        if (!opts.privacy_original) fenced.privacy_policy_version = try self.privacyFenceForRequest(alloc, table_name, opts, opts.privacy_policy_version);

        if (self.vtable.scan_stream) |stream_fn|
            return try BoundaryAbi.call("scan_stream", self.boundary_dispatch, stream_fn, .{ self.ptr, alloc, table_name, from_key, to_key, fenced, consistency, sink });
        var buffered = (try self.scan(alloc, table_name, from_key, to_key, fenced, consistency)) orelse return false;
        defer buffered.deinit(alloc);
        try sink.start();
        try sink.write(buffered.ndjson);
        return true;
    }

    /// Return a compact ordered stream of document identities and canonical
    /// content hashes. The internal wire representation remains an
    /// implementation detail of the routing-aware scan source.
    pub fn scanContentHashes(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        from_key: []const u8,
        to_key: []const u8,
        opts: db_types.ScanOptions,
        consistency: read_gate.ReadConsistency,
    ) !?ContentHashScanResponse {
        var hash_opts = opts;
        hash_opts.include_documents = false;
        hash_opts.fields = &.{};
        hash_opts.include_all_fields = false;
        hash_opts.include_content_hashes = true;

        var scanned = (try self.scan(alloc, table_name, from_key, to_key, hash_opts, consistency)) orelse return null;
        defer scanned.deinit(alloc);

        var entries = std.ArrayListUnmanaged(ContentHashEntry).empty;
        errdefer {
            for (entries.items) |*entry| entry.deinit(alloc);
            entries.deinit(alloc);
        }

        var lines = std.mem.splitScalar(u8, scanned.ndjson, '\n');
        while (lines.next()) |line| {
            if (line.len == 0) continue;
            var parsed = std.json.parseFromSlice(std.json.Value, alloc, line, .{}) catch
                return error.InvalidContentHashScanResponse;
            defer parsed.deinit();
            if (parsed.value != .object) return error.InvalidContentHashScanResponse;
            const id_value = parsed.value.object.get("_id") orelse return error.InvalidContentHashScanResponse;
            const hash_value = parsed.value.object.get("_content_hash") orelse return error.InvalidContentHashScanResponse;
            if (id_value != .string or hash_value != .string) return error.InvalidContentHashScanResponse;
            if (hash_value.string.len != @sizeOf(db_types.DocumentContentHash) * 2) return error.InvalidContentHashScanResponse;

            var digest: db_types.DocumentContentHash = undefined;
            _ = std.fmt.hexToBytes(&digest, hash_value.string) catch
                return error.InvalidContentHashScanResponse;
            if (entries.items.len > 0 and !std.mem.lessThan(u8, entries.items[entries.items.len - 1].id, id_value.string)) {
                return error.InvalidContentHashScanResponse;
            }
            const owned_id = try alloc.dupe(u8, id_value.string);
            errdefer alloc.free(owned_id);
            try entries.append(alloc, .{
                .id = owned_id,
                .hash = digest,
            });
        }
        return .{ .entries = try entries.toOwnedSlice(alloc) };
    }

    fn checkManifestControl(opts: db_types.LookupOptions) !void {
        if (opts.cancellation) |token| if (token.isCancelled()) return error.Cancelled;
        if (opts.execution_deadline_ns) |deadline| if (opts.executionNowNs() >= deadline) return error.DeadlineExceeded;
    }

    pub fn documentArtifactManifestControlled(self: TableReadSource, alloc: std.mem.Allocator, table: []const u8, key: []const u8, artifact: []const u8, consistency: read_gate.ReadConsistency, opts: db_types.LookupOptions) !?db_types.DocumentArtifactManifest {
        try checkManifestControl(opts);
        const call = self.vtable.document_artifact_manifest_controlled orelse {
            if (opts.execution_deadline_ns != null or opts.cancellation != null) return error.StorageReadTemporarilyUnavailable;
            return self.documentArtifactManifest(alloc, table, key, artifact, consistency);
        };
        var result = try BoundaryAbi.call("document_artifact_manifest_controlled", self.boundary_dispatch, call, .{ self.ptr, alloc, table, key, artifact, consistency, opts });
        errdefer if (result) |*value| value.deinit(alloc);
        try checkManifestControl(opts);
        return result;
    }

    pub fn documentArtifactManifestGroupLocalControlled(self: TableReadSource, alloc: std.mem.Allocator, group: u64, table: []const u8, key: []const u8, artifact: []const u8, consistency: read_gate.ReadConsistency, opts: db_types.LookupOptions) !?db_types.DocumentArtifactManifest {
        try checkManifestControl(opts);
        var result = if (self.route_fence) |fence| blk: {
            const call = self.vtable.document_artifact_manifest_group_local_routed_controlled orelse return error.CatalogRouteFenceUnsupported;
            break :blk try BoundaryAbi.call("document_artifact_manifest_group_local_routed_controlled", self.boundary_dispatch, call, .{ self.ptr, alloc, fence, group, table, key, artifact, consistency, opts });
        } else blk: {
            const call = self.vtable.document_artifact_manifest_group_local_controlled orelse {
                if (opts.execution_deadline_ns != null or opts.cancellation != null) return error.StorageReadTemporarilyUnavailable;
                return self.documentArtifactManifestGroupLocal(alloc, group, table, key, artifact, consistency);
            };
            break :blk try BoundaryAbi.call("document_artifact_manifest_group_local_controlled", self.boundary_dispatch, call, .{ self.ptr, alloc, group, table, key, artifact, consistency, opts });
        };
        errdefer if (result) |*value| value.deinit(alloc);
        try checkManifestControl(opts);
        return result;
    }

    pub fn documentArtifactManifest(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        doc_key: []const u8,
        artifact_name: []const u8,
        consistency: read_gate.ReadConsistency,
    ) !?db_types.DocumentArtifactManifest {
        const fn_ptr = self.vtable.document_artifact_manifest orelse return null;
        return try BoundaryAbi.call("document_artifact_manifest", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, table_name, doc_key, artifact_name, consistency });
    }

    pub fn documentArtifactManifestGroupLocal(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        artifact_name: []const u8,
        consistency: read_gate.ReadConsistency,
    ) !?db_types.DocumentArtifactManifest {
        if (self.route_fence) |fence| {
            const routed = self.vtable.document_artifact_manifest_group_local_routed orelse return error.CatalogRouteFenceUnsupported;
            return try BoundaryAbi.call("document_artifact_manifest_group_local_routed", self.boundary_dispatch, routed, .{ self.ptr, alloc, fence, group_id, table_name, doc_key, artifact_name, consistency });
        }
        const fn_ptr = self.vtable.document_artifact_manifest_group_local orelse return null;
        return try BoundaryAbi.call("document_artifact_manifest_group_local", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, group_id, table_name, doc_key, artifact_name, consistency });
    }

    pub fn documentArtifactManifests(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        doc_key: []const u8,
        consistency: read_gate.ReadConsistency,
    ) !?db_types.DocumentArtifactManifestList {
        return self.documentArtifactManifestsControlled(alloc, table_name, doc_key, consistency, .{});
    }

    pub fn documentArtifactManifestsControlled(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        doc_key: []const u8,
        consistency: read_gate.ReadConsistency,
        opts: db_types.LookupOptions,
    ) !?db_types.DocumentArtifactManifestList {
        try checkManifestControl(opts);
        const fn_ptr = self.vtable.document_artifact_manifests orelse return null;
        var result = try BoundaryAbi.call("document_artifact_manifests", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, table_name, doc_key, consistency, opts });
        errdefer if (result) |*list| list.deinit(alloc);
        try checkManifestControl(opts);
        return result;
    }

    pub fn documentArtifactManifestsGroupLocal(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        consistency: read_gate.ReadConsistency,
    ) !?db_types.DocumentArtifactManifestList {
        return self.documentArtifactManifestsGroupLocalControlled(alloc, group_id, table_name, doc_key, consistency, .{});
    }

    pub fn documentArtifactManifestsGroupLocalControlled(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        consistency: read_gate.ReadConsistency,
        opts: db_types.LookupOptions,
    ) !?db_types.DocumentArtifactManifestList {
        try checkManifestControl(opts);
        var result = if (self.route_fence) |fence| blk: {
            const routed = self.vtable.document_artifact_manifests_group_local_routed orelse return error.CatalogRouteFenceUnsupported;
            break :blk try BoundaryAbi.call("document_artifact_manifests_group_local_routed", self.boundary_dispatch, routed, .{ self.ptr, alloc, fence, group_id, table_name, doc_key, consistency, opts });
        } else blk: {
            const fn_ptr = self.vtable.document_artifact_manifests_group_local orelse return null;
            break :blk try BoundaryAbi.call("document_artifact_manifests_group_local", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, group_id, table_name, doc_key, consistency, opts });
        };
        errdefer if (result) |*list| list.deinit(alloc);
        try checkManifestControl(opts);
        return result;
    }

    /// Every page, including a nested cursor prefix, is a new synchronous
    /// read. Guard dispatch and the owned response on either side of the
    /// runtime boundary. A synchronous sink spends its grant at delivery
    /// and cannot be validated a second time after the callback returns.
    fn queryPage(self: TableReadSource, alloc: std.mem.Allocator, table_name: []const u8, req: db_types.SearchRequest, consistency: read_gate.ReadConsistency, delivery: ?query_api.Delivery) !?query_api.QueryResponse {
        const scoped = req.derived_release != null or req.hierarchy_children != null;
        if (scoped) try query_api.checkCoordinator(&req);
        const callback = if (delivery != null) self.vtable.query_with_delivery else null;
        var page = if (callback) |deliver|
            try BoundaryAbi.call("query_with_delivery", self.boundary_dispatch, deliver, .{ self.ptr, alloc, table_name, req, consistency, delivery })
        else
            BoundaryAbi.call("query", self.boundary_dispatch, self.vtable.query, .{ self.ptr, alloc, table_name, req, consistency }) catch |err|
                return if (scoped) query_api.coordinatorFailure(&req, err) else err;
        errdefer if (page) |*value| value.deinit(alloc);
        if (page) |value| if (value.delivered_bytes != null) {
            if (callback == null or value.json.len != 0) return error.QueryDeliveryFailed;
            return page;
        };
        if (scoped) try query_api.checkCoordinator(&req);
        return page;
    }

    // The same routed query path enforces parent authorization, privacy,
    // publication fences and deadlines for both reads. Never use a raw key
    // lookup for the companion. Skip earlier units with identity fields only.
    fn queryVisuals(self: TableReadSource, alloc: std.mem.Allocator, table_name: []const u8, req: db_types.SearchRequest, consistency: read_gate.ReadConsistency, name: []const u8) !?query_api.QueryResponse {
        const invalid = error.InvalidQueryRequest;
        if (!db_types.canonicalHierarchyChildrenRequestIsValid(req) or req.fields.len > 32 or req.field_projection_json.len != 0) return invalid;
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const a = arena.allocator();
        var base = req;
        var fields: std.ArrayList([]const u8) = .empty;
        for (req.fields) |f| {
            if (std.mem.startsWith(u8, f, "visuals:")) continue;
            if (f.len == 0 or f[0] == '-' or std.mem.eql(u8, f, "*")) return invalid;
            try fields.append(a, f);
        }
        for ([_][]const u8{ "unit_id", "provenance.tasks", "provenance.source_sha256", "provenance.page_number", "provenance.page_bbox", "provenance.page_rotation" }) |f| {
            for (fields.items) |existing| {
                if (std.mem.eql(u8, f, existing) or (std.mem.eql(u8, existing, "provenance") and std.mem.startsWith(u8, f, "provenance."))) break;
            } else try fields.append(a, f);
        }
        base.fields = fields.items;
        base.include_stored = true;
        var response = (try self.queryPage(alloc, table_name, base, consistency, null)) orelse return null;
        errdefer response.deinit(alloc);
        if (response.json.len > 16 * 1024 * 1024) return error.QueryCandidateBudgetExceeded;
        const root = try std.json.parseFromSliceLeaky(std.json.Value, a, response.json, .{ .parse_numbers = false });
        const rows = try visuals.hits(root);
        if (rows.len == 0) return response;
        const literal = req.hierarchy_children.?.unit_artifact_name.?;
        const first = try visuals.position(rows[0], literal);
        if (first.ordinal > 10000) return error.QueryCandidateBudgetExceeded;
        var other = base;
        other.hierarchy_children.?.unit_artifact_name = name;
        other.search_after = &.{};
        var skip = first.ordinal;
        var cursor: [2]std.json.Value = undefined;
        while (skip > 0) {
            other.limit = @intCast(@min(skip, 100));
            other.fields = &.{"unit_id"};
            var prefix = (try self.queryPage(alloc, table_name, other, consistency, null)) orelse return error.HierarchyCursorStale;
            defer prefix.deinit(alloc);
            var temp = std.heap.ArenaAllocator.init(alloc);
            defer temp.deinit();
            const part = try visuals.hits(try std.json.parseFromSliceLeaky(std.json.Value, temp.allocator(), prefix.json, .{}));
            if (part.len != other.limit) return error.HierarchyCursorStale;
            const last = part[part.len - 1];
            _ = try visuals.position(last, name);
            for (&cursor, last.object.get("_sort").?.array.items) |*dst, src| dst.* = .{ .string = try a.dupe(u8, src.string) };
            other.search_after = &cursor;
            skip -= part.len;
        }
        other.limit = @intCast(rows.len);
        other.fields = &.{ "unit_id", "text", "provenance.method", "provenance.extraction_status", "provenance.page_number", "provenance.page_bbox", "provenance.page_rotation", "provenance.text_regions", "provenance.source_sha256", "provenance.reader_model", "provenance.reader_revision" };
        var companion = (try self.queryPage(alloc, table_name, other, consistency, null)) orelse return error.HierarchyCursorStale;
        defer companion.deinit(alloc);
        if (companion.json.len > 8 * 1024 * 1024) return error.QueryCandidateBudgetExceeded;
        const images = try visuals.hits(try std.json.parseFromSliceLeaky(std.json.Value, a, companion.json, .{}));
        if (images.len != rows.len) return error.HierarchyCursorStale;
        for (rows, images) |*row, image| try visuals.attach(a, row, image, name);
        const encoded = try std.json.Stringify.valueAlloc(alloc, root, .{});
        alloc.free(response.json);
        response.json = encoded;
        try query_api.checkCoordinator(&req);
        return response;
    }

    pub fn query(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        req: db_types.SearchRequest,
        consistency: read_gate.ReadConsistency,
    ) !?query_api.QueryResponse {
        return self.queryWithDelivery(alloc, table_name, req, consistency, null);
    }

    /// Same admitted read and retry contract, with an optional synchronous
    /// result consumer. Providers without it keep their owned wire response.
    pub fn queryWithDelivery(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        req: db_types.SearchRequest,
        consistency: read_gate.ReadConsistency,
        delivery: ?query_api.Delivery,
    ) !?query_api.QueryResponse {
        var fenced = req;
        const clock = @import("antfly_platform").time;
        const policy_start = clock.monotonicNs();
        fenced.privacy_policy_version = try self.privacyFenceForRequest(alloc, table_name, req, req.privacy_policy_version);
        fenced.telemetry_preparation = req.telemetry_preparation.withIngress(clock.monotonicNs() -| policy_start);
        if (req.remote_snapshot != null) if (fenced.privacy_policy_version) |version| if (!std.mem.allEqual(u8, &version, 0)) return error.UnsupportedQueryRequest;

        if (try HierarchyInputs.select(fenced)) |inputs| {
            try inputs.requireAudience(fenced);
            if (inputs.companion) |name| return self.queryVisuals(alloc, table_name, fenced, consistency, name);
        }
        return self.queryPage(alloc, table_name, fenced, consistency, delivery);
    }

    pub const HydratedDocuments = struct {
        arena: std.heap.ArenaAllocator,
        rows: []const ?[]const u8,
        pub fn deinit(self: *HydratedDocuments) void {
            self.arena.deinit();
        }
    };

    /// Bounded exact-ID hydration through the shared routed query/read fence.
    /// Results align with input IDs; missing records are null. These are data
    /// snapshots, not version/digest tokens for compare-and-swap publication.
    pub fn hydrateDocuments(self: TableReadSource, alloc: std.mem.Allocator, table_name: []const u8, req: db_types.SearchRequest, consistency: read_gate.ReadConsistency) !?HydratedDocuments {
        if (req.document_authority_mode != .lookup or req.query != .match_all or !req.filter_doc_ids_positive or req.filter_doc_ids.len == 0 or req.filter_doc_ids.len > 64 or !req.include_stored or req.limit != req.filter_doc_ids.len) return error.InvalidArgument;
        var response = (try self.query(alloc, table_name, req, consistency)) orelse return null;
        defer response.deinit(alloc);
        if (response.json.len > 32 * 1024 * 1024) return error.OutOfMemory;
        // Typed wrappers borrow exact source bytes, without building a DOM of
        // document payloads. Own the response before releasing the transport.
        const Wire = struct { responses: []const struct { hits: struct { hits: []const struct { _id: []const u8, _source: @import("antfly-json").BorrowedValue } } } };
        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const owned = arena.allocator();
        const parsed = try record_reader.parseFromSliceLeaky(Wire, owned, try owned.dupe(u8, response.json), .{ .ignore_unknown_fields = true });
        if (parsed.responses.len != 1) return error.UnexpectedToken;
        if (parsed.responses[0].hits.hits.len > req.filter_doc_ids.len) return error.UnexpectedToken;
        var seen: std.StringHashMapUnmanaged(void) = .empty;
        defer seen.deinit(alloc);
        const result = try owned.alloc(?[]const u8, req.filter_doc_ids.len);
        @memset(result, null);
        for (parsed.responses[0].hits.hits) |hit| {
            if ((try seen.getOrPut(alloc, hit._id)).found_existing) return error.UnexpectedToken;
            var found = false;
            for (req.filter_doc_ids, result) |id, *out| if (std.mem.eql(u8, id, hit._id)) {
                out.* = hit._source.json;
                found = true;
            };
            if (!found) return error.UnexpectedToken;
        }
        if (req.derived_release != null) try query_api.checkCoordinator(&req);
        return .{ .arena = arena, .rows = result };
    }

    pub fn preflightQuery(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        req: db_types.SearchRequest,
        consistency: read_gate.ReadConsistency,
        max_work: u32,
    ) !?runtime_preflight.RuntimePreflightSummary {
        var fenced = req;
        if (try HierarchyInputs.select(req)) |inputs| try inputs.requireAudience(req);
        fenced.privacy_policy_version = try self.privacyFenceForRequest(alloc, table_name, req, req.privacy_policy_version);
        if (req.remote_snapshot != null) if (fenced.privacy_policy_version) |version| if (!std.mem.allEqual(u8, &version, 0)) return error.UnsupportedQueryRequest;

        const fn_ptr = self.vtable.preflight_query orelse return null;
        if (req.derived_release != null) try query_api.checkCoordinator(&req);
        const summary = BoundaryAbi.call("preflight_query", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, table_name, fenced, consistency, max_work }) catch |err|
            return if (req.derived_release != null) query_api.coordinatorFailure(&req, err) else err;
        errdefer if (summary) |value| value.deinit(alloc);
        if (req.derived_release != null) try query_api.checkCoordinator(&req);
        return summary;
    }

    /// A physical reader gets the same policy and publication membership
    /// on a local call as on the wire. Only the coordinator may access the
    /// borrowed release callback, including during read-only preflight.
    fn groupRequest(self: TableReadSource, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, input: db_types.SearchRequest) !db_types.SearchRequest {
        if (try HierarchyInputs.select(input)) |inputs| try inputs.requireAudience(input);
        var req = query_api.ownerRequest(input);
        req.privacy_policy_version = try self.privacyFenceForRequest(alloc, table_name, req, req.privacy_policy_version);
        if (req.native_query_cut) |cut| if (cut.create) {
            req.native_query_cut = try cut.forGroup(group_id);
        };
        if (input.derived_release != null) try query_api.checkCoordinator(&input);
        return req;
    }

    /// Fanout workers have already detached the coordinator callback. Direct
    /// reads still own it on this stack and must release a late-denied reply.
    fn receiveGroup(
        comptime Reply: type,
        alloc: std.mem.Allocator,
        input: *const db_types.SearchRequest,
        outcome: anyerror!?Reply,
    ) !?Reply {
        if (input.derived_release == null) return outcome;
        var result = outcome catch |err| return query_api.coordinatorFailure(input, err);
        errdefer if (result) |*reply| {
            if (Reply == db_types.SearchResult) reply.deinit() else reply.deinit(alloc);
        };
        try query_api.checkCoordinator(input);
        return result;
    }

    pub fn preflightQueryGroupLocal(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        input: db_types.SearchRequest,
        consistency: read_gate.ReadConsistency,
        max_work: u32,
    ) !?runtime_preflight.RuntimePreflightSummary {
        const req = try self.groupRequest(alloc, group_id, table_name, input);
        if (self.route_fence) |fence| {
            const routed = self.vtable.preflight_query_group_local_routed orelse return error.CatalogRouteFenceUnsupported;
            return receiveGroup(runtime_preflight.RuntimePreflightSummary, alloc, &input, BoundaryAbi.call("preflight_query_group_local_routed", self.boundary_dispatch, routed, .{ self.ptr, alloc, fence, group_id, table_name, req, consistency, max_work }));
        }
        const fn_ptr = self.vtable.preflight_query_group_local orelse return null;
        return receiveGroup(runtime_preflight.RuntimePreflightSummary, alloc, &input, BoundaryAbi.call("preflight_query_group_local", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, group_id, table_name, req, consistency, max_work }));
    }

    /// A fanout already selected its ranges. Resolve the serving replica
    /// under that cut, even when the control key is empty on every shard.
    pub fn lookupCapturedGroup(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        captured: metadata_api.CatalogRouteFence,
        table_name: []const u8,
        key: []const u8,
        opts: db_types.LookupOptions,
        consistency: read_gate.ReadConsistency,
    ) !?LookupResponse {
        try captured.validate();
        try captured.admission_cancellation.check();
        var request = opts;
        if (captured.admission_deadline_ns) |limit| {
            // The caller and the catalog can use different monotonic clocks.
            // A retry or a default lookup option cannot extend the capture.
            if (request.execution_deadline_ns) |deadline| {
                const clock = routing.RouteBudget.fromRequest(request).clock;
                const translated = clock.deadlineFrom(.{ .deadline_ns = limit, .io = captured.admission_deadline_io }).?;
                request.execution_deadline_ns = @min(deadline, translated);
            } else {
                request.execution_deadline_ns = limit;
                request.execution_io = captured.admission_deadline_io;
            }
        }
        const pair: routing.AdmissionCancellation = .{
            .request = request.cancellation orelse .none,
            .admission = captured.admission_cancellation,
        };
        if (pair.admission.ptr != null) request.cancellation = pair.token();
        const group = captured.route.group_id;
        if (self.route_fence) |ingress| {
            if (ingress.metadata_group_id != captured.metadata_group_id or
                !std.meta.eql(ingress.metadata_incarnation, captured.metadata_incarnation) or
                ingress.table_id != captured.table_id or ingress.topology_epoch != captured.topology_epoch or
                !std.meta.eql(ingress.route, captured.route)) return error.TopologyChanged;
            return self.lookupGroupLocal(alloc, group, table_name, key, request, consistency);
        }
        var fence = captured;
        fence.admission_deadline_ns = request.execution_deadline_ns;
        fence.admission_deadline_io = request.execution_io;
        fence.admission_cancellation = request.cancellation orelse .none;
        var local = self;
        if (local.vtable.lookup_group_local_routed != null) {
            // Use the same authenticated path as other private controls.
            // The serving replica receives a local read, never a route request.
            local.route_fence = fence;
            request.route_captured_group = true;
        }
        for (0..2) |attempt| {
            return local.lookupGroupLocal(alloc, group, table_name, key, request, consistency) catch |err| {
                // Discovery cannot supply this process's signing credential.
                // Preserve the public availability result without replaying
                // a local barrier or sending an unsigned remote request.
                if (err == error.InternalServiceSecretMissing) return error.StorageReadTemporarilyUnavailable;
                // Neither an exhausted voter roster nor a timed-out catalog
                // probe proves absence. Allow one more discovery pass for a
                // bounded read with the same fence, deadline and cancellation.
                if (attempt != 0 or (err != error.StorageReadTemporarilyUnavailable and err != error.CatalogRoutingSnapshotTimeout) or
                    consistency != .read_index or !request.retry_remote_read_index or local.route_fence == null or
                    fence.route.execution != .replicated or !PrivateLookup.isCapturedGroupRead(key, request)) return err;
                const limit = request.execution_deadline_ns orelse return err;
                try fence.admission_cancellation.check();
                if (request.executionNowNs() >= limit) return error.Timeout;
                continue;
            };
        }
        unreachable;
    }

    pub fn lookupGroupLocal(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        key: []const u8,
        opts: db_types.LookupOptions,
        consistency: read_gate.ReadConsistency,
    ) !?LookupResponse {
        const fenced_opts = try self.lookupOptions(alloc, table_name, key, opts);
        if (self.route_fence) |fence| {
            const routed = self.vtable.lookup_group_local_routed orelse return error.CatalogRouteFenceUnsupported;
            return try BoundaryAbi.call("lookup_group_local_routed", self.boundary_dispatch, routed, .{ self.ptr, alloc, fence, group_id, table_name, key, fenced_opts, consistency });
        }
        const fn_ptr = self.vtable.lookup_group_local orelse return null;
        return try BoundaryAbi.call("lookup_group_local", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, group_id, table_name, key, fenced_opts, consistency });
    }

    pub fn admitStatementReadGroupLocal(self: TableReadSource, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8) !void {
        const fence = self.route_fence orelse return error.CatalogRouteFenceRequired;
        const admit = self.vtable.admit_statement_read_group_local_routed orelse return error.SqlStatementSnapshotRequired;
        return BoundaryAbi.call("admit_statement_read_group_local_routed", self.boundary_dispatch, admit, .{ self.ptr, alloc, fence, group_id, table_name });
    }

    pub fn scanGroupLocal(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        from_key: []const u8,
        to_key: []const u8,
        opts: db_types.ScanOptions,
        consistency: read_gate.ReadConsistency,
    ) !?ScanResponse {
        var fenced_opts = opts;
        if (!opts.privacy_original) fenced_opts.privacy_policy_version = try self.privacyFenceForRequest(alloc, table_name, opts, opts.privacy_policy_version);
        if (self.route_fence) |fence| {
            const routed = self.vtable.scan_group_local_routed orelse return error.CatalogRouteFenceUnsupported;
            return try BoundaryAbi.call("scan_group_local_routed", self.boundary_dispatch, routed, .{ self.ptr, alloc, fence, group_id, table_name, from_key, to_key, fenced_opts, consistency });
        }
        const fn_ptr = self.vtable.scan_group_local orelse return null;
        return try BoundaryAbi.call("scan_group_local", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, group_id, table_name, from_key, to_key, fenced_opts, consistency });
    }

    pub fn scanGroupLocalStream(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        from_key: []const u8,
        to_key: []const u8,
        opts: db_types.ScanOptions,
        consistency: read_gate.ReadConsistency,
        sink: ScanStreamSink,
    ) !bool {
        var fenced_opts = opts;
        if (!opts.privacy_original) fenced_opts.privacy_policy_version = try self.privacyFenceForRequest(alloc, table_name, opts, opts.privacy_policy_version);
        if (self.route_fence) |fence| {
            if (self.vtable.scan_group_local_routed_stream) |stream_fn|
                return try BoundaryAbi.call("scan_group_local_routed_stream", self.boundary_dispatch, stream_fn, .{ self.ptr, alloc, fence, group_id, table_name, from_key, to_key, fenced_opts, consistency, sink });
        } else if (self.vtable.scan_group_local_stream) |stream_fn| {
            return try BoundaryAbi.call("scan_group_local_stream", self.boundary_dispatch, stream_fn, .{ self.ptr, alloc, group_id, table_name, from_key, to_key, fenced_opts, consistency, sink });
        }
        var buffered = (try self.scanGroupLocal(alloc, group_id, table_name, from_key, to_key, fenced_opts, consistency)) orelse return false;
        defer buffered.deinit(alloc);
        try sink.start();
        try sink.write(buffered.ndjson);
        return true;
    }

    pub fn queryGroupLocal(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        input: db_types.SearchRequest,
        consistency: read_gate.ReadConsistency,
    ) !?query_api.QueryResponse {
        const req = try self.groupRequest(alloc, group_id, table_name, input);
        if (self.route_fence) |fence| {
            const routed = self.vtable.query_group_local_routed orelse return error.CatalogRouteFenceUnsupported;
            return receiveGroup(query_api.QueryResponse, alloc, &input, BoundaryAbi.call("query_group_local_routed", self.boundary_dispatch, routed, .{ self.ptr, alloc, fence, group_id, table_name, req, consistency }));
        }
        const fn_ptr = self.vtable.query_group_local orelse return null;
        return receiveGroup(query_api.QueryResponse, alloc, &input, BoundaryAbi.call("query_group_local", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, group_id, table_name, req, consistency }));
    }

    pub fn searchResultGroupLocal(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        input: db_types.SearchRequest,
        consistency: read_gate.ReadConsistency,
    ) !?db_types.SearchResult {
        const req = try self.groupRequest(alloc, group_id, table_name, input);
        if (self.route_fence) |fence| {
            const routed = self.vtable.search_result_group_local_routed orelse return error.CatalogRouteFenceUnsupported;
            return receiveGroup(db_types.SearchResult, alloc, &input, BoundaryAbi.call("search_result_group_local_routed", self.boundary_dispatch, routed, .{ self.ptr, alloc, fence, group_id, table_name, req, consistency }));
        }
        const fn_ptr = self.vtable.search_result_group_local orelse return null;
        return receiveGroup(db_types.SearchResult, alloc, &input, BoundaryAbi.call("search_result_group_local", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, group_id, table_name, req, consistency }));
    }

    pub fn textStatsGroupLocal(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        input: []const u8,
    ) !?query_api.QueryResponse {
        const bound = try @import("../storage/db/native_query_cut_contract.zig").bindBodyAlloc(alloc, input, group_id);
        defer if (bound) |bytes| alloc.free(bytes);
        const body = bound orelse input;
        if (try self.privacyFence(alloc, table_name, .{}, null)) |version| if (!std.mem.allEqual(u8, &version, 0)) {
            var parsed = try std.json.parseFromSlice(std.json.Value, alloc, body, .{});
            defer parsed.deinit();
            if (parsed.value != .object) return error.InvalidQueryRequest;
            const value = parsed.value.object.get("query_request") orelse parsed.value;
            if (value != .object) return error.InvalidQueryRequest;
            if (value.object.get("_privacy_policy_version")) |asserted| {
                if (asserted != .string or !std.mem.eql(u8, asserted.string, &version)) return error.IndexRebuilding;
            } else if (value.object.contains("_native_cut")) return error.UnsupportedQueryRequest;
            var request = db_types.SearchRequest{ .privacy_policy_version = version };
            if (value.object.get("_native_cut")) |cut| {
                const bytes = try std.json.Stringify.valueAlloc(alloc, cut, .{});
                defer alloc.free(bytes);
                const owned = try record_reader.parseFromSlice(@import("../storage/db/native_query_cut_contract.zig").Request, alloc, bytes, .{});
                defer owned.deinit();
                request.native_query_cut = owned.value;
                var summary = (try self.preflightQueryGroupLocal(alloc, group_id, table_name, request, .read_index, 1)) orelse return error.IndexRebuilding;
                summary.deinit(alloc);
            } else {
                var summary = (try self.preflightQueryGroupLocal(alloc, group_id, table_name, request, .read_index, 1)) orelse return error.IndexRebuilding;
                summary.deinit(alloc);
            }
        };
        if (self.route_fence) |fence| {
            const routed = self.vtable.text_stats_group_local_routed orelse return error.CatalogRouteFenceUnsupported;
            return try BoundaryAbi.call("text_stats_group_local_routed", self.boundary_dispatch, routed, .{ self.ptr, alloc, fence, group_id, table_name, body });
        }
        const fn_ptr = self.vtable.text_stats_group_local orelse return null;
        return try BoundaryAbi.call("text_stats_group_local", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, group_id, table_name, body });
    }

    pub fn algebraicPartialsGroupLocal(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        input: []const u8,
    ) !?query_api.QueryResponse {
        try self.rejectProtectedOpaqueRead(alloc, table_name, .{});
        const bound = try @import("../storage/db/native_query_cut_contract.zig").bindBodyAlloc(alloc, input, group_id);
        defer if (bound) |bytes| alloc.free(bytes);
        const body = bound orelse input;
        if (self.route_fence) |fence| {
            const routed = self.vtable.algebraic_partials_group_local_routed orelse return error.CatalogRouteFenceUnsupported;
            return try BoundaryAbi.call("algebraic_partials_group_local_routed", self.boundary_dispatch, routed, .{ self.ptr, alloc, fence, group_id, table_name, body });
        }
        const fn_ptr = self.vtable.algebraic_partials_group_local orelse return null;
        return try BoundaryAbi.call("algebraic_partials_group_local", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, group_id, table_name, body });
    }

    pub fn requireAlgebraicPartialsGroupLocal(self: TableReadSource, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, input: []const u8) !query_api.QueryResponse {
        if (try self.algebraicPartialsGroupLocal(alloc, group_id, table_name, input)) |response| return response;
        if (self.route_fence == null and self.vtable.algebraic_partials_group_local == null) return error.UnsupportedQueryRequest;
        return error.TableNotFound;
    }

    pub fn joinPartitionGroupLocal(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !?query_api.QueryResponse {
        try self.rejectProtectedOpaqueRead(alloc, table_name, .{});
        if (self.route_fence) |fence| {
            const routed = self.vtable.join_partition_group_local_routed_with_timeout orelse return error.CatalogRouteFenceUnsupported;
            return try BoundaryAbi.call("join_partition_group_local_routed_with_timeout", self.boundary_dispatch, routed, .{ self.ptr, alloc, fence, group_id, table_name, body, null });
        }
        const fn_ptr = self.vtable.join_partition_group_local orelse return null;
        return try BoundaryAbi.call("join_partition_group_local", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, group_id, table_name, body });
    }

    pub fn joinRowsGroupLocal(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !?query_api.QueryResponse {
        try self.rejectProtectedOpaqueRead(alloc, table_name, .{});
        if (self.route_fence) |fence| {
            const routed = self.vtable.join_rows_group_local_routed_with_timeout orelse return error.CatalogRouteFenceUnsupported;
            return try BoundaryAbi.call("join_rows_group_local_routed_with_timeout", self.boundary_dispatch, routed, .{ self.ptr, alloc, fence, group_id, table_name, body, null });
        }
        const fn_ptr = self.vtable.join_rows_group_local orelse return null;
        return try BoundaryAbi.call("join_rows_group_local", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, group_id, table_name, body });
    }

    pub fn joinUnmatchedGroupLocal(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !?query_api.QueryResponse {
        try self.rejectProtectedOpaqueRead(alloc, table_name, .{});
        if (self.route_fence) |fence| {
            const routed = self.vtable.join_unmatched_group_local_routed_with_timeout orelse return error.CatalogRouteFenceUnsupported;
            return try BoundaryAbi.call("join_unmatched_group_local_routed_with_timeout", self.boundary_dispatch, routed, .{ self.ptr, alloc, fence, group_id, table_name, body, null });
        }
        const fn_ptr = self.vtable.join_unmatched_group_local orelse return null;
        return try BoundaryAbi.call("join_unmatched_group_local", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, group_id, table_name, body });
    }

    pub fn joinFinalizeGroupLocal(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !?query_api.QueryResponse {
        if (self.route_fence) |fence| {
            const routed = self.vtable.join_finalize_group_local_routed_with_timeout orelse return error.CatalogRouteFenceUnsupported;
            return try BoundaryAbi.call("join_finalize_group_local_routed_with_timeout", self.boundary_dispatch, routed, .{ self.ptr, alloc, fence, group_id, table_name, body, null });
        }
        const fn_ptr = self.vtable.join_finalize_group_local orelse return null;
        return try BoundaryAbi.call("join_finalize_group_local", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, group_id, table_name, body });
    }

    pub fn joinPartitionGroupLocalWithTimeout(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
    ) !?query_api.QueryResponse {
        try self.rejectProtectedOpaqueRead(alloc, table_name, .{});
        if (self.route_fence) |fence| {
            const routed = self.vtable.join_partition_group_local_routed_with_timeout orelse return error.CatalogRouteFenceUnsupported;
            return try BoundaryAbi.call("join_partition_group_local_routed_with_timeout", self.boundary_dispatch, routed, .{ self.ptr, alloc, fence, group_id, table_name, body, timeout_ms });
        }
        if (self.vtable.join_partition_group_local_with_timeout) |fn_ptr| {
            return try BoundaryAbi.call("join_partition_group_local_with_timeout", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, group_id, table_name, body, timeout_ms });
        }
        if (timeout_ms != null) return error.UnsupportedDeadline;
        return try self.joinPartitionGroupLocal(alloc, group_id, table_name, body);
    }

    pub fn joinRowsGroupLocalWithTimeout(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
    ) !?query_api.QueryResponse {
        try self.rejectProtectedOpaqueRead(alloc, table_name, .{});
        if (self.route_fence) |fence| {
            const routed = self.vtable.join_rows_group_local_routed_with_timeout orelse return error.CatalogRouteFenceUnsupported;
            return try BoundaryAbi.call("join_rows_group_local_routed_with_timeout", self.boundary_dispatch, routed, .{ self.ptr, alloc, fence, group_id, table_name, body, timeout_ms });
        }
        if (self.vtable.join_rows_group_local_with_timeout) |fn_ptr| {
            return try BoundaryAbi.call("join_rows_group_local_with_timeout", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, group_id, table_name, body, timeout_ms });
        }
        if (timeout_ms != null) return error.UnsupportedDeadline;
        return try self.joinRowsGroupLocal(alloc, group_id, table_name, body);
    }

    pub fn joinUnmatchedGroupLocalWithTimeout(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
    ) !?query_api.QueryResponse {
        try self.rejectProtectedOpaqueRead(alloc, table_name, .{});
        if (self.route_fence) |fence| {
            const routed = self.vtable.join_unmatched_group_local_routed_with_timeout orelse return error.CatalogRouteFenceUnsupported;
            return try BoundaryAbi.call("join_unmatched_group_local_routed_with_timeout", self.boundary_dispatch, routed, .{ self.ptr, alloc, fence, group_id, table_name, body, timeout_ms });
        }
        if (self.vtable.join_unmatched_group_local_with_timeout) |fn_ptr| {
            return try BoundaryAbi.call("join_unmatched_group_local_with_timeout", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, group_id, table_name, body, timeout_ms });
        }
        if (timeout_ms != null) return error.UnsupportedDeadline;
        return try self.joinUnmatchedGroupLocal(alloc, group_id, table_name, body);
    }

    pub fn joinFinalizeGroupLocalWithTimeout(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
        timeout_ms: ?u32,
    ) !?query_api.QueryResponse {
        if (self.route_fence) |fence| {
            const routed = self.vtable.join_finalize_group_local_routed_with_timeout orelse return error.CatalogRouteFenceUnsupported;
            return try BoundaryAbi.call("join_finalize_group_local_routed_with_timeout", self.boundary_dispatch, routed, .{ self.ptr, alloc, fence, group_id, table_name, body, timeout_ms });
        }
        if (self.vtable.join_finalize_group_local_with_timeout) |fn_ptr| {
            return try BoundaryAbi.call("join_finalize_group_local_with_timeout", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, group_id, table_name, body, timeout_ms });
        }
        if (timeout_ms != null) return error.UnsupportedDeadline;
        return try self.joinFinalizeGroupLocal(alloc, group_id, table_name, body);
    }

    pub fn joinJobStateGroupLocal(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !?query_api.QueryResponse {
        const fn_ptr = self.vtable.join_job_state_group_local orelse return null;
        return try BoundaryAbi.call("join_job_state_group_local", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, group_id, table_name, body });
    }

    /// Graph calls cross the same synchronous ABI whether the physical
    /// owner is linked, resident or remote. Preserve the earlier cutoff and
    /// both cancellation sources until the response has been handed back.
    fn dispatchGraph(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        input: anytype,
        consistency: read_gate.ReadConsistency,
        comptime method: []const u8,
        comptime Response: type,
    ) !?Response {
        var admission: GraphAdmission = undefined;
        var route = self.route_fence;
        const req = try admission.bind(group_id, &route, input);
        const budget = routing.RouteBudget.fromRequest(req);
        var response: ?Response = if (route) |fence| blk: {
            const name = method ++ "_routed";
            const routed = @field(self.vtable, name) orelse return error.CatalogRouteFenceUnsupported;
            break :blk try BoundaryAbi.call(name, self.boundary_dispatch, routed, .{ self.ptr, alloc, fence, group_id, table_name, req, consistency });
        } else blk: {
            const callback = @field(self.vtable, method) orelse return null;
            break :blk try BoundaryAbi.call(method, self.boundary_dispatch, callback, .{ self.ptr, alloc, group_id, table_name, req, consistency });
        };
        errdefer if (response) |*owned| owned.deinit(alloc);
        try budget.checkpoint();
        return response;
    }

    pub fn graphExpandGroupLocal(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: distributed_graph.GraphExpandRequest,
        consistency: read_gate.ReadConsistency,
    ) !?distributed_graph.GraphExpandResponse {
        return self.dispatchGraph(alloc, group_id, table_name, req, consistency, "graph_expand_group_local", distributed_graph.GraphExpandResponse);
    }

    pub fn graphHydrateGroupLocal(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: distributed_graph.GraphHydrateRequest,
        consistency: read_gate.ReadConsistency,
    ) !?distributed_graph.GraphHydrateResponse {
        return self.dispatchGraph(alloc, group_id, table_name, req, consistency, "graph_hydrate_group_local", distributed_graph.GraphHydrateResponse);
    }

    pub fn graphEdgesGroupLocal(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: distributed_graph.GraphEdgesRequest,
        consistency: read_gate.ReadConsistency,
    ) !?distributed_graph.GraphEdgesResponse {
        return self.dispatchGraph(alloc, group_id, table_name, req, consistency, "graph_edges_group_local", distributed_graph.GraphEdgesResponse);
    }

    pub fn publishedRuntimeStatuses(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        table_name: []const u8,
    ) !?runtime_status.LocalTableRuntimeStatuses {
        const fn_ptr = self.vtable.published_runtime_statuses orelse return null;
        return try BoundaryAbi.call("published_runtime_statuses", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, table_name });
    }

    pub fn localRuntimeStatuses(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        table_name: []const u8,
    ) !?runtime_status.LocalTableRuntimeStatuses {
        const fn_ptr = self.vtable.local_runtime_statuses orelse return null;
        return try BoundaryAbi.call("local_runtime_statuses", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, table_name });
    }

    pub fn lsmStorageStats(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        table_name: []const u8,
    ) !?LsmStorageStats {
        const fn_ptr = self.vtable.lsm_storage_stats orelse return null;
        return try BoundaryAbi.call("lsm_storage_stats", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, table_name });
    }

    pub fn observedDynamicFieldCapabilitySets(
        self: TableReadSource,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        observation: DynamicFieldObservationQuery,
    ) !?[]ObservedDynamicFieldCapabilitySet {
        const fn_ptr = self.vtable.observed_dynamic_field_capability_sets orelse return null;
        return try BoundaryAbi.call("observed_dynamic_field_capability_sets", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, table_name, observation });
    }

    /// Whether this source can authoritatively observe physical typed-column
    /// coverage. Routed metadata gateways intentionally do not: the owning
    /// shard validates coverage again before executing an exact sort.
    pub fn supportsObservedDynamicFieldCapabilitySets(self: TableReadSource) bool {
        return self.vtable.observed_dynamic_field_capability_sets != null;
    }

    pub fn bindIncomingGraphRoutes(
        self: TableReadSource,
        cache: *IncomingGraphRouteCache,
    ) void {
        const bind = self.vtable.bind_incoming_graph_routes orelse return;
        bind(self.ptr, cache);
    }
};

pub const consumer_tests = consumerTests();
fn consumerTests() type {
    if (!@import("builtin").is_test) return struct {};
    const test_owner_root = @import("antfly_source_root");
    if (@hasDecl(test_owner_root, "implementation_tests_only") and test_owner_root.implementation_tests_only) return struct {};
    const Suite = struct {
        test "relational row query integrity controls preserve the empty first range routing key" {
            const Recorder = struct {
                calls: usize = 0,
                fn lookup(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, key: []const u8, opts: db_types.LookupOptions, consistency: read_gate.ReadConsistency) !?LookupResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqualStrings("", key);
                    try std.testing.expectEqual(read_gate.ReadConsistency.read_index, consistency);
                    switch (self.calls) {
                        0 => try std.testing.expect(opts.relational_integrity_catalog),
                        1 => try std.testing.expectEqualStrings("{}", opts.relational_integrity_jobs_json),
                        2 => try std.testing.expectEqualStrings("{\"mode\":\"status\"}", opts.relational_activation_json),
                        3 => try std.testing.expectEqualStrings("{\"mode\":\"identity\"}", opts.relational_topology_json),
                        else => return error.TestUnexpectedResult,
                    }
                    self.calls += 1;
                    return null;
                }
            };
            var recorder: Recorder = .{};
            const source = TableReadSource{ .ptr = &recorder, .vtable = &.{ .lookup = Recorder.lookup, .scan = undefined, .query = undefined } };
            _ = try source.integrityCatalog(std.testing.allocator, "rows");
            _ = try source.integrityJobs(std.testing.allocator, "rows", "", "{}");
            _ = try source.integrityActivation(std.testing.allocator, "rows", "", "{\"mode\":\"status\"}");
            _ = try source.topologyStatus(std.testing.allocator, "rows", "", "{\"mode\":\"identity\"}");
            try std.testing.expectEqual(@as(usize, 4), recorder.calls);
        }

        test "table read source distinguishes unavailable physical capability observation" {
            const Observer = struct {
                fn lookup(
                    _: *anyopaque,
                    _: std.mem.Allocator,
                    _: []const u8,
                    _: []const u8,
                    _: db_types.LookupOptions,
                    _: read_gate.ReadConsistency,
                ) anyerror!?LookupResponse {
                    return null;
                }

                fn scan(
                    _: *anyopaque,
                    _: std.mem.Allocator,
                    _: []const u8,
                    _: []const u8,
                    _: []const u8,
                    _: db_types.ScanOptions,
                    _: read_gate.ReadConsistency,
                ) anyerror!?ScanResponse {
                    return null;
                }

                fn query(
                    _: *anyopaque,
                    _: std.mem.Allocator,
                    _: []const u8,
                    _: db_types.SearchRequest,
                    _: read_gate.ReadConsistency,
                ) anyerror!?query_api.QueryResponse {
                    return null;
                }

                fn observe(
                    _: *anyopaque,
                    _: std.mem.Allocator,
                    _: []const u8,
                    _: DynamicFieldObservationQuery,
                ) !?[]ObservedDynamicFieldCapabilitySet {
                    return &.{};
                }
            };

            const unavailable = TableReadSource{ .ptr = undefined, .vtable = &.{
                .lookup = Observer.lookup,
                .scan = Observer.scan,
                .query = Observer.query,
            } };
            try std.testing.expect(!unavailable.supportsObservedDynamicFieldCapabilitySets());

            const available = TableReadSource{ .ptr = undefined, .vtable = &.{
                .lookup = Observer.lookup,
                .scan = Observer.scan,
                .query = Observer.query,
                .observed_dynamic_field_capability_sets = Observer.observe,
            } };
            try std.testing.expect(available.supportsObservedDynamicFieldCapabilitySets());
        }

        test "catalog route fence dispatch is strict and fail closed" {
            const Fake = struct {
                legacy_calls: usize = 0,
                routed_calls: usize = 0,
                join_legacy_calls: usize = 0,
                join_routed_calls: usize = 0,

                fn lookup(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: db_types.LookupOptions, _: read_gate.ReadConsistency) !?LookupResponse {
                    return null;
                }

                fn scan(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: db_types.ScanOptions, _: read_gate.ReadConsistency) !?ScanResponse {
                    return null;
                }

                fn query(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_types.SearchRequest, _: read_gate.ReadConsistency) !?query_api.QueryResponse {
                    return null;
                }

                fn lookupGroupLocal(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: []const u8, _: db_types.LookupOptions, _: read_gate.ReadConsistency) !?LookupResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.legacy_calls += 1;
                    return null;
                }

                fn lookupGroupLocalRouted(ptr: *anyopaque, _: std.mem.Allocator, fence: metadata_api.CatalogRouteFence, group_id: u64, _: []const u8, _: []const u8, _: db_types.LookupOptions, _: read_gate.ReadConsistency) !?LookupResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(group_id, fence.route.group_id);
                    try std.testing.expectEqual(@as(u64, 17), fence.table_id);
                    self.routed_calls += 1;
                    return null;
                }

                fn joinLegacy(ptr: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: []const u8, _: ?u32) !?query_api.QueryResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.join_legacy_calls += 1;
                    return null;
                }

                fn joinRouted(ptr: *anyopaque, _: std.mem.Allocator, fence: metadata_api.CatalogRouteFence, group_id: u64, _: []const u8, _: []const u8, _: ?u32) !?query_api.QueryResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(group_id, fence.route.group_id);
                    self.join_routed_calls += 1;
                    return null;
                }
            };

            var wire_cancellation = std.atomic.Value(bool).init(false);
            var fence = metadata_api.CatalogRouteFence{
                .metadata_group_id = 3,
                .catalog_revision = 19,
                .table_id = 17,
                .topology_epoch = 23,
                .route = .{
                    .group_id = 29,
                    .range_id = 31,
                    .identity_namespace = .{ .table_id = 17, .shard_id = 37, .range_id = 31 },
                },
            };
            fence.admission_deadline_ns = 999;
            fence.admission_deadline_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io);
            fence.admission_cancellation = CancellationToken.fromAtomic(&wire_cancellation);
            const encoded = try std.json.Stringify.valueAlloc(std.testing.allocator, fence, .{});
            defer std.testing.allocator.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "admission_deadline") == null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "admission_cancellation") == null);

            var fake = Fake{};
            const legacy_vtable = TableReadSource.VTable{
                .lookup = Fake.lookup,
                .scan = Fake.scan,
                .query = Fake.query,
                .lookup_group_local = Fake.lookupGroupLocal,
                .join_partition_group_local_with_timeout = Fake.joinLegacy,
                .join_rows_group_local_with_timeout = Fake.joinLegacy,
                .join_unmatched_group_local_with_timeout = Fake.joinLegacy,
                .join_finalize_group_local_with_timeout = Fake.joinLegacy,
            };
            var source = TableReadSource{ .ptr = &fake, .vtable = &legacy_vtable };
            const ingress_deadline: u64 = 1234;
            try source.bindCatalogRouteFenceJson(std.testing.allocator, encoded, 29, ingress_deadline, CancellationToken.fromAtomic(&wire_cancellation));
            try std.testing.expectEqual(@as(?u64, ingress_deadline), source.route_fence.?.admission_deadline_ns);
            try std.testing.expect(source.route_fence.?.admission_cancellation.ptr == @as(*const anyopaque, @ptrCast(&wire_cancellation)));
            try std.testing.expectError(
                error.CatalogRouteFenceUnsupported,
                source.lookupGroupLocal(std.testing.allocator, 29, "docs", "key", .{}, .stale),
            );
            try std.testing.expectEqual(@as(usize, 0), fake.legacy_calls);
            try std.testing.expectError(
                error.CatalogRouteFenceUnsupported,
                source.joinPartitionGroupLocalWithTimeout(std.testing.allocator, 29, "docs", "{}", 10),
            );
            try std.testing.expectError(
                error.CatalogRouteFenceUnsupported,
                source.joinRowsGroupLocalWithTimeout(std.testing.allocator, 29, "docs", "{}", 10),
            );
            try std.testing.expectError(
                error.CatalogRouteFenceUnsupported,
                source.joinUnmatchedGroupLocalWithTimeout(std.testing.allocator, 29, "docs", "{}", 10),
            );
            try std.testing.expectError(
                error.CatalogRouteFenceUnsupported,
                source.joinFinalizeGroupLocalWithTimeout(std.testing.allocator, 29, "docs", "{}", 10),
            );
            try std.testing.expectEqual(@as(usize, 0), fake.join_legacy_calls);

            const routed_vtable = TableReadSource.VTable{
                .lookup = Fake.lookup,
                .scan = Fake.scan,
                .query = Fake.query,
                .lookup_group_local = Fake.lookupGroupLocal,
                .lookup_group_local_routed = Fake.lookupGroupLocalRouted,
                .join_partition_group_local_with_timeout = Fake.joinLegacy,
                .join_rows_group_local_with_timeout = Fake.joinLegacy,
                .join_unmatched_group_local_with_timeout = Fake.joinLegacy,
                .join_finalize_group_local_with_timeout = Fake.joinLegacy,
                .join_partition_group_local_routed_with_timeout = Fake.joinRouted,
                .join_rows_group_local_routed_with_timeout = Fake.joinRouted,
                .join_unmatched_group_local_routed_with_timeout = Fake.joinRouted,
                .join_finalize_group_local_routed_with_timeout = Fake.joinRouted,
            };
            source.vtable = &routed_vtable;
            try std.testing.expect((try source.lookupGroupLocal(std.testing.allocator, 29, "docs", "key", .{}, .stale)) == null);
            try std.testing.expectEqual(@as(usize, 1), fake.routed_calls);
            try std.testing.expectEqual(@as(usize, 0), fake.legacy_calls);
            try std.testing.expect((try source.joinPartitionGroupLocalWithTimeout(std.testing.allocator, 29, "docs", "{}", 10)) == null);
            try std.testing.expect((try source.joinRowsGroupLocalWithTimeout(std.testing.allocator, 29, "docs", "{}", 10)) == null);
            try std.testing.expect((try source.joinUnmatchedGroupLocalWithTimeout(std.testing.allocator, 29, "docs", "{}", 10)) == null);
            try std.testing.expect((try source.joinFinalizeGroupLocalWithTimeout(std.testing.allocator, 29, "docs", "{}", 10)) == null);
            try std.testing.expectEqual(@as(usize, 4), fake.join_routed_calls);
            try std.testing.expectEqual(@as(usize, 0), fake.join_legacy_calls);

            var wrong_group_source = TableReadSource{ .ptr = &fake, .vtable = &routed_vtable };
            try std.testing.expectError(
                error.InvalidCatalogRouteFence,
                wrong_group_source.bindCatalogRouteFenceJson(std.testing.allocator, encoded, 30, null, .none),
            );
        }
    };
    return Suite;
}
comptime {
    if (@import("builtin").is_test) _ = consumer_tests;
}

test "scan stream preserves chunk backpressure without buffered fallback" {
    const Fake = struct {
        buffered_calls: usize = 0,

        fn lookup(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: db_types.LookupOptions, _: read_gate.ReadConsistency) !?LookupResponse {
            return null;
        }

        fn scan(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: db_types.ScanOptions, _: read_gate.ReadConsistency) !?ScanResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.buffered_calls += 1;
            return null;
        }

        fn scanStream(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: db_types.ScanOptions, _: read_gate.ReadConsistency, sink: ScanStreamSink) !bool {
            try sink.start();
            try sink.write("first\n");
            try sink.write("second\n");
            return true;
        }

        fn query(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_types.SearchRequest, _: read_gate.ReadConsistency) !?query_api.QueryResponse {
            return null;
        }
    };
    const Consumer = struct {
        started: bool = false,
        writes: usize = 0,

        fn start(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw orelse return error.InvalidArgument));
            self.started = true;
        }

        fn write(raw: ?*anyopaque, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw orelse return error.InvalidArgument));
            self.writes += 1;
            if (self.writes == 2) return error.ConsumerStopped;
        }
    };

    var fake = Fake{};
    var consumer = Consumer{};
    const vtable: TableReadSource.VTable = .{
        .lookup = Fake.lookup,
        .scan = Fake.scan,
        .scan_stream = Fake.scanStream,
        .query = Fake.query,
    };
    const source: TableReadSource = .{ .ptr = &fake, .vtable = &vtable };
    try std.testing.expectError(error.ConsumerStopped, source.scanStream(
        std.testing.allocator,
        "docs",
        "",
        "",
        .{},
        .stale,
        .{ .context = &consumer, .start_fn = Consumer.start, .write_fn = Consumer.write },
    ));
    try std.testing.expect(consumer.started);
    try std.testing.expectEqual(@as(usize, 2), consumer.writes);
    try std.testing.expectEqual(@as(usize, 0), fake.buffered_calls);
}

pub const bindNativeCutBodyAlloc = @import("../storage/db/native_query_cut_contract.zig").bindBodyAlloc;

test "graph statements bind privacy versions before capturing owners" {
    const port = @import("../storage/cypher_read.zig");
    const Fixture = struct {
        opens: usize = 0,
        fn version(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: routing.RoutingBudget) ![64]u8 {
            return @splat('a');
        }
        fn open(raw: *anyopaque, _: std.mem.Allocator, input: port.Statement) !port.Read {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.opens += 1;
            try std.testing.expectEqual(@as(usize, 1), input.tables.len);
            try std.testing.expectEqual(@as(?[64]u8, @as([64]u8, @splat('a'))), input.tables[0].privacy_policy_version);
            return error.CypherSnapshotRequired;
        }
        fn lookup(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: db_types.LookupOptions, _: read_gate.ReadConsistency) !?LookupResponse {
            return error.UnexpectedLookup;
        }
        fn scan(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: db_types.ScanOptions, _: read_gate.ReadConsistency) !?ScanResponse {
            return error.UnexpectedScan;
        }
        fn query(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_types.SearchRequest, _: read_gate.ReadConsistency) !?query_api.QueryResponse {
            return error.CypherSnapshotRequired;
        }
    };
    var fixture: Fixture = .{};
    const source: TableReadSource = .{ .ptr = &fixture, .vtable = &.{ .lookup = Fixture.lookup, .scan = Fixture.scan, .query = Fixture.query, .open_cypher_statement = Fixture.open, .privacy_policy_version = Fixture.version } };
    var tables = [_]port.Table{.{ .name = "docs", .table_id = 1, .schema_version = 0 }};
    const input: port.Statement = .{ .catalog_json = "{}", .tables = &tables, .cut_id = @splat('0'), .expires_ms = 1, .ttl_now_ns = 1 };
    try std.testing.expectError(error.CypherSnapshotRequired, source.openCypherStatement(std.testing.allocator, input));
    try std.testing.expectEqual(@as(usize, 1), fixture.opens);
    try std.testing.expect(tables[0].privacy_policy_version == null);
    tables[0].privacy_policy_version = @as([64]u8, @splat('b'));
    try std.testing.expectError(error.IndexRebuilding, source.openCypherStatement(std.testing.allocator, input));
    try std.testing.expectEqual(@as(usize, 1), fixture.opens);
}
pub fn testVisualHierarchy() !void {
    const Fixture = struct {
        revision: ?[]const u8 = "ffffffffffffffffffffffffffffffffffffffff",
        stale: bool = false,
        calls: usize = 0,
        revoke_after: ?usize = null,
        transient: bool = false,

        fn check(ptr: *anyopaque) !void {
            const fixture: *@This() = @ptrCast(@alignCast(ptr));
            if (fixture.revoke_after) |limit| if (fixture.calls >= limit) return error.Forbidden;
        }

        fn lookup(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: db_types.LookupOptions, _: read_gate.ReadConsistency) anyerror!?LookupResponse {
            return null;
        }
        fn scan(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: db_types.ScanOptions, _: read_gate.ReadConsistency) anyerror!?ScanResponse {
            return null;
        }
        fn query(ptr: *anyopaque, a: std.mem.Allocator, _: []const u8, req: db_types.SearchRequest, _: read_gate.ReadConsistency) anyerror!?query_api.QueryResponse {
            const fixture: *@This() = @ptrCast(@alignCast(ptr));
            fixture.calls += 1;
            if (fixture.transient and fixture.revoke_after == fixture.calls) return error.StorageReadTemporarilyUnavailable;
            const name = req.hierarchy_children.?.unit_artifact_name.?;
            const image = std.mem.eql(u8, name, "pictures");
            const ordinal: usize = if (req.derived_release != null and (!image or req.search_after.len != 0)) 1 else 0;
            const token = try @import("../storage/hierarchy_navigation.zig").positionAlloc(a, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", name, 7, ordinal, "fingerprint");
            defer a.free(token);
            const digest: []const u8 = if (fixture.stale and image) "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" else "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
            const method: []const u8 = if (image) "visual_description" else "native";
            const payload: []const u8 = if (image) "disk" else "ABC";
            const unit = .{ .unit_id = "page:000001", .text = payload, .provenance = .{ .method = method, .tasks = .{ .native_text = "completed", .ocr = "partial" }, .page_number = 1, .page_rotation = 0, .page_bbox = .{ 0, 0, 100, 100 }, .source_sha256 = digest, .reader_model = "acme/reader", .reader_revision = fixture.revision, .extraction_status = "completed", .text_regions = .{.{ .bbox = .{ 1, 1, 10, 10 }, .span = .{ 0, 4 } }} } };
            const hit = .{ ._source = unit, ._sort = .{ token, "id" } };
            return .{ .json = try std.json.Stringify.valueAlloc(a, .{ .responses = .{.{ .hits = .{ .hits = .{hit} } }} }, .{}) };
        }
    };
    var fixture = Fixture{};
    const source = TableReadSource{ .ptr = &fixture, .vtable = &.{ .lookup = Fixture.lookup, .scan = Fixture.scan, .query = Fixture.query } };
    const req = db_types.SearchRequest{ .hierarchy_children = .{ .parent_id = "doc", .unit_artifact_name = "pages" }, .return_mode = .unit, .order_by = &.{ .{ .field = "_hierarchy.position" }, .{ .field = "_id" } }, .include_stored = true, .include_all_fields = false, .fields = &.{ "text", "visuals:pictures" }, .limit = 1 };
    const a = std.testing.allocator;
    var result = (try source.queryWithDelivery(a, "docs", req, .read_index, null)).?;
    defer result.deinit(a);
    try std.testing.expect(std.mem.indexOf(u8, result.json, "\"caption\":\"disk\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, result.json, "\"text\":\"ABC\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, result.json, "\"captioning\":\"completed\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, result.json, "\"ocr\":\"partial\"") != null);
    fixture.revision = null;
    var plain = (try source.queryWithDelivery(a, "docs", req, .read_index, null)).?;
    defer plain.deinit(a);
    try std.testing.expect(std.mem.indexOf(u8, plain.json, "\"model\":\"acme/reader\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, plain.json, "\"revision\":null") != null);
    fixture.revision = "malformed";
    try std.testing.expectError(error.InvalidDocumentExtractionState, source.query(a, "docs", req, .read_index));
    fixture.stale = true;
    try std.testing.expectError(error.HierarchyCursorStale, source.query(a, "docs", req, .read_index));

    fixture = .{};
    var guarded = req;
    guarded.derived_release = db_types.SearchRequest.DerivedRelease.init(&fixture, Fixture.check);
    try std.testing.expectError(error.Forbidden, source.query(a, "docs", guarded, .read_index));
    for ([_][]const u8{ "pages", "pictures" }) |partial| {
        guarded.recorded_context_audience = .{ .artifacts = &.{partial}, .allowed_source_ids = &.{} };
        try std.testing.expectError(error.Forbidden, source.query(a, "docs", guarded, .read_index));
    }
    try std.testing.expectEqual(0, fixture.calls);
    guarded.recorded_context_audience = .{ .artifacts = &.{ "pages", "pictures" }, .allowed_source_ids = &.{} };
    var complete = (try source.query(a, "docs", guarded, .read_index)).?;
    defer complete.deinit(a);
    try std.testing.expectEqual(3, fixture.calls);
    try std.testing.expect(std.mem.indexOf(u8, complete.json, "\"caption\":\"disk\"") != null);
    // Revoke after the literal, an identity-only cursor prefix or the
    // companion itself. Partial data and retryable failures stay private.
    for (1..4) |limit| {
        for ([_]bool{ false, true }) |transient| {
            fixture = .{ .revoke_after = limit, .transient = transient };
            try std.testing.expectError(error.Forbidden, source.query(a, "docs", guarded, .read_index));
            try std.testing.expectEqual(limit, fixture.calls);
        }
    }
}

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

//! Context-source host for distributed tables (#1634).
//!
//! Serves the storage owner's context-dependency operations
//! (storage/db/context_host_json.zig) on top of server primitives: Raft
//! proposals to a group, group leadership, the groups of a table, routed
//! reads, and the metadata catalog. Table identities are `srv:<table_id>`
//! (the immutable metadata incarnation), so renaming or recreating a table
//! can never retarget a dependency.
//!
//! Admission helpers canonicalize a public `context_sources` declaration
//! against the catalog and reject cross-table generated-input cycles. Graph
//! adjacency and generated-artifact values are read from the group owning
//! the key; the search shorthands run as QueryRequests.

const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const Allocator = std.mem.Allocator;
const local = @import("antfly_local_sources");
const ctx = local.storage_db_enrichment_context_sources;
const notices = local.storage_db_enrichment_context_notices;
const command_mod = local.storage_db_enrichment_context_dependency_command;
const host_json = local.storage_db_context_host_wire;
const table_reads = local.api_table_read_source;
const db_types = local.storage_db_types;

pub const identity_prefix = "srv:";

pub fn identityAlloc(alloc: Allocator, table_id: u64) ![]u8 {
    return std.fmt.allocPrint(alloc, identity_prefix ++ "{d}", .{table_id});
}

pub fn parseIdentity(identity: []const u8) ?u64 {
    if (!std.mem.startsWith(u8, identity, identity_prefix)) return null;
    return std.fmt.parseInt(u64, identity[identity_prefix.len..], 10) catch null;
}

/// The catalog fields context sources need.
pub const TableInfo = struct {
    table_id: u64,
    name: []const u8,
    indexes_json: []const u8,
    primary_text_index: ?[]const u8 = null,
};

pub fn findByName(tables: []const TableInfo, name: []const u8) ?TableInfo {
    for (tables) |t| if (std.mem.eql(u8, t.name, name)) return t;
    return null;
}

pub fn findByIdentity(tables: []const TableInfo, identity: []const u8) ?TableInfo {
    const id = parseIdentity(identity) orelse return null;
    for (tables) |t| if (t.table_id == id) return t;
    return null;
}

/// Names of the tables `artifact` of `table_name` reads through its context
/// sources (the table itself for own-table sources), unique. Empty when the
/// enrichment declares none; `error.NotFound` when it does not exist.
pub fn sourceTablesAlloc(a: Allocator, tables: []const TableInfo, collect: CollectEnrichments, table_name: []const u8, artifact: []const u8) ![]const []const u8 {
    const owner = findByName(tables, table_name) orelse return error.NotFound;
    const configs = try collect.collect_fn(a, owner.indexes_json);
    const cfg = for (configs) |c| {
        if (std.mem.eql(u8, c.name, artifact)) break c;
    } else return error.NotFound;
    var out = std.ArrayListUnmanaged([]const u8).empty;
    if (cfg.context_sources_json.len == 0) return out.items;
    var config = try ctx.parseStoredJson(a, cfg.context_sources_json);
    defer config.deinit();
    for (config.sources) |source| {
        const name = if (source.table_id.len == 0) owner.name else (findByIdentity(tables, source.table_id) orelse return error.ContextSourceTableUnavailable).name;
        for (out.items) |existing| {
            if (std.mem.eql(u8, existing, name)) break;
        } else try out.append(a, name);
    }
    return out.items;
}

/// Index one catalog cut for the whole impact walk. All rows for one
/// dependent are contiguous. Release its decoded index recipes before
/// opening the next, including when the request has a long-lived arena.
pub fn impactIndexAlloc(a: Allocator, scratch: Allocator, tables: []const TableInfo, collect: CollectEnrichments, transitive: bool) !local.storage_db_context_api.ImpactIndex {
    var index = local.storage_db_context_api.ImpactIndex{};
    var arena = std.heap.ArenaAllocator.init(scratch);
    defer arena.deinit();
    for (tables, 0..) |t, i| {
        _ = arena.reset(.{ .retain_with_limit = 64 * 1024 });
        const tmp = arena.allocator();
        const configs = try collect.collect_fn(tmp, t.indexes_json);
        const identity = try identityAlloc(tmp, t.table_id);
        for (configs) |cfg| {
            try index.add(a, scratch, i, identity, cfg.name, cfg.context_sources_json, transitive);
        }
    }
    return index;
}

/// Every enrichment declaration of every table, with server identities.
pub fn declarationsAlloc(a: Allocator, tables: []const TableInfo, collect: CollectEnrichments) ![]ctx.DeclaredEnrichment {
    var out = std.ArrayListUnmanaged(ctx.DeclaredEnrichment).empty;
    for (tables) |t| {
        // A table whose declarations cannot be read fails the whole pass: a
        // partial set would publish topology missing that table's dependents
        // (and cache it until some definition changed).
        const configs = try collect.collect_fn(a, t.indexes_json);
        const identity = try identityAlloc(a, t.table_id);
        for (configs) |cfg| try out.append(a, .{
            .table_id = identity,
            .name = cfg.name,
            .source_artifact = cfg.source_artifact_name,
            .context_sources_json = cfg.context_sources_json,
        });
    }
    return out.items;
}

/// Parses a table's stored indexes JSON into its enrichment configs.
pub const CollectEnrichments = struct {
    collect_fn: *const fn (a: Allocator, indexes_json: []const u8) anyerror![]const db_types.EnrichmentConfig,
};

/// `{"table_id","inbound":[DeclaredConfig]}` for `table_name`: other tables'
/// enrichments whose live context sources read it.
pub fn topologyJsonAlloc(alloc: Allocator, tables: []const TableInfo, collect: CollectEnrichments, table_name: []const u8) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    return topologyFromDeclaredAlloc(alloc, tables, try ctx.acyclicDeclarationsAlloc(arena.allocator(), try declarationsAlloc(arena.allocator(), tables, collect)), table_name);
}

/// `topologyJsonAlloc` from already collected declarations.
pub fn topologyFromDeclaredAlloc(alloc: Allocator, tables: []const TableInfo, declared: []const ctx.DeclaredEnrichment, table_name: []const u8) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const own = findByName(tables, table_name) orelse return error.ContextSourceTableUnavailable;
    const own_identity = try identityAlloc(a, own.table_id);
    const inbound = try ctx.inboundDeclarationsAlloc(a, declared, own_identity);
    return encodeTopology(alloc, a, own_identity, inbound);
}

fn encodeTopology(alloc: Allocator, a: Allocator, own_identity: []const u8, inbound: []const ctx.DeclaredEnrichment) ![]u8 {
    const wire = try a.alloc(notices.DeclaredConfig, inbound.len);
    for (inbound, wire) |d, *w| w.* = .{ .dependent_table_id = d.table_id, .artifact = d.name, .stored_json = d.context_sources_json };
    // Deterministic order: the replicated topology compares byte-for-byte.
    stable_sort.sort(notices.DeclaredConfig, wire, {}, struct {
        fn lt(_: void, l: notices.DeclaredConfig, r: notices.DeclaredConfig) bool {
            return switch (std.mem.order(u8, l.dependent_table_id, r.dependent_table_id)) {
                .lt => true,
                .gt => false,
                .eq => std.mem.lessThan(u8, l.artifact, r.artifact),
            };
        }
    }.lt);
    return std.json.Stringify.valueAlloc(alloc, .{ .table_id = own_identity, .inbound = wire }, .{});
}

/// Maps a public (logical) table name to its storage name, authorizing the
/// caller to read it. Returns null when no such table exists. Server catalog
/// entries are keyed by storage name (`table:<hash>`), so admission must not
/// match public names against them directly.
pub const PublicNameResolver = struct {
    ptr: *anyopaque,
    resolve_fn: *const fn (ptr: *anyopaque, alloc: Allocator, public_name: []const u8) anyerror!?[]u8,
};

const NameLookup = struct {
    tables: []const TableInfo,
    names: ?PublicNameResolver,
};

/// Table-name resolution for admission.
fn resolver(lookup: *const NameLookup) ctx.TableResolver {
    return .{ .ptr = @ptrCast(@constCast(lookup)), .resolve_fn = resolveName };
}

fn resolveName(ptr: *anyopaque, alloc: Allocator, name: []const u8) anyerror!?[]u8 {
    const lookup: *const NameLookup = @ptrCast(@alignCast(ptr));
    const names = lookup.names orelse {
        const found = findByName(lookup.tables, name) orelse return null;
        return try identityAlloc(alloc, found.table_id);
    };
    const storage = (try names.resolve_fn(names.ptr, alloc, name)) orelse return null;
    defer alloc.free(storage);
    const found = findByName(lookup.tables, storage) orelse return null;
    return try identityAlloc(alloc, found.table_id);
}

/// Admission for a distributed table: canonicalize the public declaration
/// (table names to identities, row filters lowered by `lowering`) and reject
/// generated-input cycles across tables. Returns the canonical stored JSON.
pub fn admitAlloc(
    alloc: Allocator,
    tables: []const TableInfo,
    collect: CollectEnrichments,
    owner_table: []const u8,
    enrichment_name: []const u8,
    sources_value: std.json.Value,
    refresh_value: ?std.json.Value,
    lowering: ?ctx.FilterLowering,
) ![]u8 {
    return admitResolvingAlloc(alloc, tables, collect, owner_table, enrichment_name, sources_value, refresh_value, lowering, null, "");
}

/// `admitAlloc` where `owner_table` is a storage name and declared source
/// tables are public names mapped through `names`.
pub fn admitResolvingAlloc(
    alloc: Allocator,
    tables: []const TableInfo,
    collect: CollectEnrichments,
    owner_table: []const u8,
    enrichment_name: []const u8,
    sources_value: std.json.Value,
    refresh_value: ?std.json.Value,
    lowering: ?ctx.FilterLowering,
    names: ?PublicNameResolver,
    source_artifact: []const u8,
) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const owner = findByName(tables, owner_table) orelse return error.ContextSourceTableUnavailable;
    const lookup = NameLookup{ .tables = tables, .names = names };
    const stored = try ctx.canonicalFromPublicAlloc(a, sources_value, refresh_value, resolver(&lookup), lowering);
    var config = try ctx.parseStoredJson(a, stored);
    defer config.deinit();
    try rejectEmbeddingSearches(a, config.sources);
    const owner_identity = try identityAlloc(a, owner.table_id);
    const declared = try declarationsAlloc(a, tables, collect);
    try ctx.rejectCrossTableCycle(a, declared, owner_identity, enrichment_name, stored, source_artifact);
    return alloc.dupe(u8, stored);
}

/// Cycle admission for a declaration without context sources of its own:
/// a derived enrichment (`source_artifact`) can still close a loop through
/// what its input reads.
pub fn rejectDerivedCycle(alloc: Allocator, tables: []const TableInfo, collect: CollectEnrichments, owner_table: []const u8, enrichment_name: []const u8, source_artifact: []const u8) !void {
    if (source_artifact.len == 0) return;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const owner = findByName(tables, owner_table) orelse return error.ContextSourceTableUnavailable;
    const owner_identity = try identityAlloc(a, owner.table_id);
    const declared = try declarationsAlloc(a, tables, collect);
    for (declared) |d| if (d.context_sources_json.len != 0) {
        return ctx.rejectCrossTableCycle(a, declared, owner_identity, enrichment_name, "", source_artifact);
    };
}

/// Distributed snapshot sources run their search request on the data
/// server, which has no query embedder: a request needing a query embedding
/// (`semantic_search`) would only fail at rebuild time. Refuse it here.
fn rejectEmbeddingSearches(a: Allocator, sources: []const ctx.Source) !void {
    for (sources) |source| {
        if (source.kind != .search or source.search.request.len == 0) continue;
        const request = std.json.parseFromSliceLeaky(std.json.Value, a, source.search.request, .{}) catch return error.InvalidContextSourcesConfig;
        if (request != .object) continue;
        if (request.object.get("retrievers")) |retrievers| {
            if (retrievers == .object) for (retrievers.object.values()) |retriever| {
                if (retriever != .object) continue;
                const stage = retriever.object.get("semantic") orelse continue;
                if (stage == .object and stage.object.contains("text")) return error.UnsupportedContextPredicate;
            };
        }
        const semantic = request.object.get("semantic_search") orelse continue;
        switch (semantic) {
            .null => {},
            .string => |text| if (text.len != 0) return error.UnsupportedContextPredicate,
            else => return error.UnsupportedContextPredicate,
        }
    }
}

pub const ProposalOptions = struct {
    remote: bool = false,
    /// Borrowed until the synchronous call returns. Retiring owners must be
    /// able to join their workers even when Raft needs a replacement owner.
    owner_cancellation: db_types.CancellationToken = .none,
};

/// Resolve the worker and its source in the same routing generation. An
/// omitted identity means the worker's own table, possibly another shard.
pub const GroupRead = struct {
    owner_group_id: u64,
    owner_table: []const u8,
    source_table_id: ?u64,
    key: []const u8,
    read_json: []const u8,
    cancellation: db_types.CancellationToken,
};

pub const SourceRequest = struct {
    owner_group_id: u64,
    owner_table: []const u8,
    source_table_id: ?u64,
    query_definition: enum { none, indexes, filtered } = .none,
    cancellation: db_types.CancellationToken,
};

/// One captured routing generation for selection, statement membership and
/// every batch of document hydration. The worker releases no rows until the
/// originating group and source identity have both been checked again.
pub const SourceRead = struct {
    ptr: *anyopaque,
    owner_table_id: u64,
    table: TableInfo,
    reads: table_reads.TableReadSource,
    // Search and scan use the native monotonic clock.
    budget: local.api_routing_budget.RoutingBudget,
    validate_fn: *const fn (*anyopaque) anyerror!void,
    close_fn: *const fn (*anyopaque) void,

    fn release(self: SourceRead, alloc: Allocator, bytes: []u8) ![]u8 {
        errdefer {
            std.crypto.secureZero(u8, bytes);
            alloc.free(bytes);
        }
        try self.budget.checkpoint();
        try self.validate_fn(self.ptr);
        try self.budget.checkpoint();
        return bytes;
    }

    fn close(self: SourceRead) void {
        self.close_fn(self.ptr);
    }
};

/// Server primitives the host is built on.
pub const Primitives = struct {
    ptr: *anyopaque,
    /// Propose `command` to `group_id` of `table_name`; returns once applied
    /// on this replica (the leader). Cross-group deliveries can forward.
    propose_fn: *const fn (ptr: *anyopaque, alloc: Allocator, group_id: u64, table_name: []const u8, command: command_mod.Command, options: ProposalOptions) anyerror!void,
    is_leader_fn: *const fn (ptr: *anyopaque, group_id: u64) bool,
    artifact_inputs_ready_fn: ?*const fn (ptr: *anyopaque, group_id: u64) anyerror!bool = null,
    row_evidence_ready_fn: ?*const fn (ptr: *anyopaque, group_id: u64) anyerror!bool = null,
    inherited_rows_ready_fn: ?*const fn (ptr: *anyopaque, group_id: u64) anyerror!bool = null,
    statement_audience_ready_fn: ?*const fn (*anyopaque, Allocator, u64, db_types.CancellationToken) anyerror!bool = null,
    begin_work_fn: ?*const fn (*anyopaque, Allocator, u64, db_types.CancellationToken) anyerror![]u8 = null,
    propose_work_fn: ?*const fn (*anyopaque, Allocator, u64, []const u8, []const u8, command_mod.Command, db_types.CancellationToken) anyerror!void = null,
    /// Every group of a table.
    groups_fn: *const fn (ptr: *anyopaque, alloc: Allocator, table_name: []const u8) anyerror![]const u64,
    /// Synchronous captured-group read. The request is borrowed until return.
    group_read_fn: *const fn (ptr: *anyopaque, alloc: Allocator, request: GroupRead) anyerror![]u8,
    /// The catalog (allocated in `a`).
    tables_fn: *const fn (ptr: *anyopaque, a: Allocator) anyerror![]const TableInfo,
    open_read_fn: *const fn (*anyopaque, Allocator, SourceRequest) anyerror!SourceRead,
    collect: CollectEnrichments,
    /// Parses a public QueryRequest body for routed execution.
    parse_query_fn: *const fn (ptr: *anyopaque, alloc: Allocator, table_name: []const u8, body: []const u8) anyerror!db_types.SearchRequest,
    /// Resolve membership keys and row digests at the issuing authority.
    statement_fn: ?*const fn (*anyopaque, Allocator, @import("context_statement_transport.zig").Request, db_types.CancellationToken) anyerror!@import("context_statement_transport.zig").Page = null,
};

pub const max_scan_rows: u32 = 100_000;
/// Notices one inbox command may carry.
const max_inbox_notices = command_mod.max_inbox_notices;

pub const Host = struct {
    primitives: Primitives,
    cache: DeclarationCache = .{},

    /// Own-table readers still need maintenance even with no inbound routes.
    /// Deduplicate before testing density so catalog order, multiple readers
    /// and overlapping source/target roles cannot introduce false positives.
    const Participants = struct {
        const Ids = std.AutoHashMapUnmanaged(u64, void);
        first: u64 = 1,
        last: u64 = 0,
        sparse: Ids = .empty,

        fn retain(alloc: Allocator, ids: *const Ids) !Participants {
            if (ids.count() == 0) return .{};
            var it = ids.keyIterator();
            var first = it.next().?.*;
            var last = first;
            while (it.next()) |id| {
                first = @min(first, id.*);
                last = @max(last, id.*);
            }
            if (last - first == ids.count() - 1) return .{ .first = first, .last = last };
            return .{ .sparse = try ids.clone(alloc) };
        }

        fn contains(self: *const Participants, id: u64) bool {
            return (id >= self.first and id <= self.last) or self.sparse.contains(id);
        }
    };

    /// Every table's enrichment declarations, recomputed only when some
    /// table's identity or index definitions change (keyed by a digest of
    /// them), so idle maintenance does not re-parse the catalog per group.
    const DeclarationCache = struct {
        mutex: std.atomic.Mutex = .unlocked,
        digest: [32]u8 = @splat(0),
        valid: bool = false,
        arena: ?std.heap.ArenaAllocator = null,
        inbound: ctx.InboundIndex = .{},
        any_context_sources: bool = false,
        participants: Participants = .{},
        checked_at_ns: u64 = 0,
        generation: u64 = 0,

        fn lock(self: *DeclarationCache) void {
            while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        }

        /// Refresh from `tables` if they changed. Caller holds the lock.
        fn refreshLocked(self: *DeclarationCache, alloc: Allocator, tables: []const TableInfo, collect: CollectEnrichments) !void {
            var h = std.crypto.hash.sha2.Sha256.init(.{});
            for (tables) |t| {
                var id: [8]u8 = undefined;
                std.mem.writeInt(u64, &id, t.table_id, .little);
                h.update(&id);
                var len: [8]u8 = undefined;
                std.mem.writeInt(u64, &len, t.indexes_json.len, .little);
                h.update(&len);
                h.update(t.indexes_json);
            }
            var digest: [32]u8 = undefined;
            h.final(&digest);
            if (self.valid and std.mem.eql(u8, &digest, &self.digest)) return;
            var arena = std.heap.ArenaAllocator.init(alloc);
            errdefer arena.deinit();
            var scratch = std.heap.ArenaAllocator.init(alloc);
            defer scratch.deinit();
            const a = scratch.allocator();
            const declared = try declarationsAlloc(a, tables, collect);
            // A catalog with no context sources needs neither a graph walk
            // nor storage in the long-lived cache.
            const live: []const ctx.DeclaredEnrichment = for (declared) |d| {
                if (d.context_sources_json.len != 0) break try ctx.acyclicDeclarationsAlloc(a, declared);
            } else &.{};
            const any = for (live) |d| {
                if (d.context_sources_json.len != 0) break true;
            } else false;
            const inbound = try ctx.InboundIndex.build(arena.allocator(), alloc, live, .copy);
            // Keep hash table growth in scratch. Only a sparse set needs a
            // long-lived map, allocated once at its final capacity.
            var participant_ids: Participants.Ids = .empty;
            for (live) |d| {
                if (d.context_sources_json.len == 0) continue;
                if (parseIdentity(d.table_id)) |id| try participant_ids.put(a, id, {});
            }
            var ids = inbound.by_table.keyIterator();
            while (ids.next()) |key| {
                if (parseIdentity(key.*)) |id| try participant_ids.put(a, id, {});
            }
            const participants = try Participants.retain(arena.allocator(), &participant_ids);
            if (self.arena) |*old| old.deinit();
            self.participants = participants;
            self.arena = arena;
            self.inbound = inbound;
            self.any_context_sources = any;
            self.digest = digest;
            self.generation +%= 1;
            self.valid = true;
        }
    };

    pub fn deinit(self: *Host) void {
        self.cache.lock();
        if (self.cache.arena) |*arena| arena.deinit();
        self.cache.arena = null;
        self.cache.inbound = .{};
        self.cache.participants = .{};
        self.cache.valid = false;
        self.cache.mutex.unlock();
    }

    /// Scheduling hint only. A later catalog refresh retries skipped groups.
    pub fn participatesInContext(self: *Host, table_id: u64) bool {
        if (!self.cache.mutex.tryLock()) return false;
        defer self.cache.mutex.unlock();
        return self.cache.valid and self.cache.participants.contains(table_id);
    }

    /// Whether any table declares context sources. Successful maintenance
    /// probes can reuse their result for max_age_ns.
    pub fn anyContextSources(self: *Host, alloc: Allocator, now_ns: u64, max_age_ns: u64) !bool {
        return self.anyContextSourcesFrom(alloc, now_ns, max_age_ns, self.primitives.ptr, self.primitives.tables_fn);
    }

    /// The control loop supplies a deadline-bound catalog reader. Never hold
    /// the declaration lock across catalog I/O. On contention or a concurrent
    /// refresh, run the sweep conservatively without publishing stale data.
    pub fn anyContextSourcesFrom(self: *Host, alloc: Allocator, now_ns: u64, max_age_ns: u64, source: anytype, load: anytype) !bool {
        if (!self.cache.mutex.tryLock()) return true;
        const generation = self.cache.generation;
        const valid = self.cache.valid;
        const checked = self.cache.checked_at_ns;
        const any = self.cache.any_context_sources;
        self.cache.mutex.unlock();
        if (valid and now_ns -| checked < max_age_ns) return any;

        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const tables = try load(source, arena.allocator());
        if (!self.cache.mutex.tryLock()) return true;
        defer self.cache.mutex.unlock();
        if (generation != self.cache.generation or checked != self.cache.checked_at_ns) return true;
        try self.cache.refreshLocked(cache_allocator, tables, self.primitives.collect);
        self.cache.checked_at_ns = now_ns;
        return self.cache.any_context_sources;
    }

    /// The cache outlives every request; it never borrows a caller's.
    const cache_allocator = std.heap.page_allocator;

    /// One context operation for the owner of `group_id`/`table_name`.
    pub fn call(self: *Host, alloc: Allocator, op_raw: u32, group_id: u64, table_name: []const u8, request: []const u8) ![]u8 {
        return self.callWithCancellation(alloc, op_raw, group_id, table_name, request, .none);
    }

    pub fn callWithCancellation(self: *Host, alloc: Allocator, op_raw: u32, group_id: u64, table_name: []const u8, request: []const u8, cancellation: db_types.CancellationToken) ![]u8 {
        const op = std.enums.fromInt(host_json.Op, op_raw) orelse return error.InvalidArgument;
        var protected = @import("managed_point_operations.zig").sensitiveScratch(alloc);
        var arena = std.heap.ArenaAllocator.init(protected.allocator());
        defer arena.deinit();
        const a = arena.allocator();
        const p = self.primitives;
        switch (op) {
            .propose => {
                const command = try record_reader.parseFromSliceLeaky(command_mod.Command, a, request, .{ .allocate = .alloc_always });
                try p.propose_fn(p.ptr, alloc, group_id, table_name, command, .{ .owner_cancellation = cancellation });
                return alloc.dupe(u8, "");
            },
            .is_leader => return alloc.dupe(u8, if (p.is_leader_fn(p.ptr, group_id)) "1" else "0"),
            .artifact_inputs_ready, .row_evidence_ready, .inherited_rows_ready => {
                const check = switch (op) {
                    .artifact_inputs_ready => p.artifact_inputs_ready_fn,
                    .row_evidence_ready => p.row_evidence_ready_fn,
                    .inherited_rows_ready => p.inherited_rows_ready_fn,
                    else => unreachable,
                };
                const ready = if (check) |f| try f(p.ptr, group_id) else false;
                return alloc.dupe(u8, if (ready) "1" else "0");
            },
            .statement_audience_ready => {
                try cancellation.check();
                const ready = if (p.statement_audience_ready_fn) |check| try check(p.ptr, alloc, group_id, cancellation) else false;
                try cancellation.check();
                return alloc.dupe(u8, if (ready) "1" else "0");
            },
            .begin_work => {
                const begin = p.begin_work_fn orelse return error.ContextDependencyNotOwner;
                try cancellation.check();
                const scope = try begin(p.ptr, alloc, group_id, cancellation);
                errdefer alloc.free(scope);
                try cancellation.check();
                return scope;
            },
            .propose_work => {
                const submit = p.propose_work_fn orelse return error.ContextDependencyNotOwner;
                const body = try record_reader.parseFromSliceLeaky(struct { scope: []const u8, command: command_mod.Command }, a, request, .{ .allocate = .alloc_always });
                try cancellation.check();
                try submit(p.ptr, alloc, group_id, table_name, body.scope, body.command, cancellation);
                return alloc.dupe(u8, "");
            },
            .deliver => {
                // One call carries a batch of notices for one dependent table
                // (`notices`, at most one inbox command's worth) or a single
                // `notice`.
                const body = try record_reader.parseFromSliceLeaky(struct { dependent: []const u8, notice: []const u8 = "", notices: []const []const u8 = &.{} }, a, request, .{ .allocate = .alloc_always });
                const batch: []const []const u8 = if (body.notices.len != 0) body.notices else if (body.notice.len != 0) &.{body.notice} else return alloc.dupe(u8, "");
                if (batch.len > max_inbox_notices) return error.ContextBudgetExceeded;
                const dependent = if (body.dependent.len == 0) table_name else blk: {
                    const tables = try p.tables_fn(p.ptr, a);
                    break :blk (findByIdentity(tables, body.dependent) orelse return error.ContextDependentUnavailable).name;
                };
                // Every group holds part of the dependent table's dependents;
                // inbox appends are idempotent (keyed by notice digest), so one
                // proposal per group carries the whole batch.
                const groups = try p.groups_fn(p.ptr, a, dependent);
                for (groups) |g| try p.propose_fn(p.ptr, alloc, g, dependent, .{ .inbox = batch }, .{ .remote = true, .owner_cancellation = cancellation });
                return alloc.dupe(u8, "");
            },
            .lookup => {
                const body = try record_reader.parseFromSliceLeaky(struct { table: []const u8, key: []const u8 }, a, request, .{ .allocate = .alloc_always });
                const read = try self.openRead(a, group_id, table_name, body.table, .none, cancellation);
                defer read.close();
                var response = try read.reads.lookup(alloc, read.table.name, body.key, .{
                    .execution_deadline_ns = read.budget.deadline_ns,
                    .cancellation = read.budget.cancellation,
                }, .read_index);
                defer if (response) |*value| value.deinit(alloc);
                const value: ?[]const u8 = if (response) |row| row.json else null;
                return read.release(alloc, try std.json.Stringify.valueAlloc(alloc, .{ .value = value }, .{}));
            },
            .query => {
                // Offset continuation without a cursor (rare: resolution pages
                // sequentially and the storage reader resumes by key).
                const body = try record_reader.parseFromSliceLeaky(struct { table: []const u8, envelope: []const u8, offset: u32, limit: u32 }, a, request, .{ .allocate = .alloc_always });
                // Past the scan bound the page cannot be proven complete:
                // fail explicitly rather than report a truncated membership.
                const want = @as(u64, body.offset) + body.limit + 1;
                if (want > max_scan_rows) return error.ContextBudgetExceeded;
                const read = try self.openRead(a, group_id, table_name, body.table, .none, cancellation);
                defer read.close();
                const keys = try scanKeys(read, alloc, a, try scanFilter(a, body.envelope), "", @intCast(want));
                const start = @min(keys.len, body.offset);
                const end = @min(keys.len, @as(usize, body.offset) + body.limit);
                const rows = try hydrateRows(read, alloc, a, keys[start..end]);
                return read.release(alloc, try host_json.encodePageAlloc(alloc, rows, keys.len <= end));
            },
            .scan => {
                const body = try record_reader.parseFromSliceLeaky(struct { table: []const u8, envelope: []const u8, after: []const u8, limit: u32 }, a, request, .{ .allocate = .alloc_always });
                const read = try self.openRead(a, group_id, table_name, body.table, .none, cancellation);
                defer read.close();
                const limit = @min(body.limit, max_scan_rows);
                const keys = try scanKeys(read, alloc, a, try scanFilter(a, body.envelope), body.after, limit + 1);
                const page = keys[0..@min(keys.len, limit)];
                const rows = try hydrateRows(read, alloc, a, page);
                return read.release(alloc, try host_json.encodePageAlloc(alloc, rows, keys.len <= limit));
            },
            .edges => {
                const body = try record_reader.parseFromSliceLeaky(struct { table: []const u8, graph_index: []const u8, node: []const u8, edge_types: []const []const u8 = &.{}, direction: []const u8 = "out", limit: u32 = 0, include_generated: bool = false }, a, request, .{ .allocate = .alloc_always });
                const read = try std.json.Stringify.valueAlloc(a, .{ .mode = "context_read", .context = .{ .op = "edges", .key = body.node, .graph_index = body.graph_index, .edge_types = body.edge_types, .direction = body.direction, .limit = body.limit, .include_generated = body.include_generated } }, .{});
                return self.groupRead(alloc, group_id, table_name, body.table, body.node, read, cancellation);
            },
            .artifacts, .artifact_inputs, .artifact_input_row_evidence => {
                const body = try record_reader.parseFromSliceLeaky(struct { table: []const u8, key: []const u8, names: []const []const u8 }, a, request, .{ .allocate = .alloc_always });
                const read = try std.json.Stringify.valueAlloc(a, .{
                    .mode = "context_read",
                    .context = .{ .op = @tagName(op), .key = body.key, .names = body.names },
                }, .{});
                return self.groupRead(alloc, group_id, table_name, body.table, body.key, read, cancellation);
            },
            .request => {
                const body = try record_reader.parseFromSliceLeaky(struct { table: []const u8, request: []const u8, k: u32, statement_evidence: bool = false }, a, request, .{ .allocate = .alloc_always });
                const shape = try std.json.parseFromSliceLeaky(std.json.Value, a, body.request, .{});
                if (shape != .object) return error.InvalidQueryRequest;
                const filtered = shape.object.contains("full_text_index") and shape.object.contains("filter_query");
                const statement = ctx.cypherRequestValue(shape.object) or ctx.sqlRequestValue(shape.object);
                const read = try self.openRead(a, group_id, table_name, body.table, if (statement) .none else if (filtered) .filtered else .indexes, cancellation);
                defer read.close();
                const name = read.table.name;
                // A Cypher source's members are the source table's nodes the
                // statement returns; a SQL source's are the rows its `_id`
                // column names. Both hydrate like graph results.
                if (statement) {
                    const statement_fn = p.statement_fn orelse return error.ContextSearchUnavailable;
                    try read.budget.checkpoint();
                    const page = try statement_fn(p.ptr, a, .{
                        .owner_table_id = read.owner_table_id,
                        .source_table_id = read.table.table_id,
                        .source_table = name,
                        .limit = body.k,
                        .statement = body.request,
                    }, read.budget.cancellation);
                    try read.budget.checkpoint();
                    if (page.members.len > body.k) return error.ContextBudgetExceeded;
                    host_json.checkStatementBinding(a, read.table.table_id, body.request, if (ctx.sqlRequestValue(shape.object)) .sql else .cypher, page.audience) catch |err| switch (err) {
                        error.OutOfMemory => return error.OutOfMemory,
                        else => return error.StoredDestinationAuthorizationRevoked,
                    };
                    const rows = try hydrateMembers(read, alloc, a, page.members, body.statement_evidence);
                    return read.release(alloc, try host_json.encodeStatementPageAlloc(alloc, rows, true, page.audience));
                }
                if (body.statement_evidence) return error.InvalidQueryRequest;
                var req = try p.parse_query_fn(p.ptr, a, name, try bindPrivateAliases(a, read.table, body.request));
                req.include_stored = true;
                req.include_all_fields = true;
                const admission = try admitPrivateSearch(a, p, read.table, shape, &req);
                const proof: RankedEvidence = if (body.table.len != 0) admission else .{};
                if (req.limit == 0 or req.limit > body.k) req.limit = body.k;
                req.execution_deadline_ns = read.budget.deadline_ns;
                req.cancellation = read.budget.cancellation;
                try read.budget.checkpoint();
                var response = (try read.reads.query(alloc, name, req, .read_index)) orelse return error.ContextSearchUnavailable;
                defer response.deinit(alloc);
                try read.budget.checkpoint();
                // A graph-only request's members are its graph results' nodes,
                // hydrated through the routed read fence in exact-ID batches.
                if (ctx.graphOnlyRequestValue(shape.object)) {
                    const keys = try graphResultKeysAlloc(a, response.json, body.k);
                    const rows = try hydrateRows(read, alloc, a, keys);
                    return read.release(alloc, try host_json.encodePageAlloc(alloc, rows, true));
                }
                return read.release(alloc, try hitsPageAlloc(alloc, a, response.json, proof));
            },
            .topology => {
                const tables = try p.tables_fn(p.ptr, a);
                self.cache.lock();
                defer self.cache.mutex.unlock();
                try self.cache.refreshLocked(cache_allocator, tables, p.collect);
                const own = findByName(tables, table_name) orelse return error.ContextSourceTableUnavailable;
                const identity = try identityAlloc(a, own.table_id);
                return encodeTopology(alloc, a, identity, self.cache.inbound.get(identity));
            },
        }
    }

    fn groupRead(self: *Host, alloc: Allocator, group_id: u64, table_name: []const u8, identity: []const u8, key: []const u8, read_json: []const u8, cancellation: db_types.CancellationToken) ![]u8 {
        try cancellation.check();
        const source_id: ?u64 = if (identity.len == 0) null else parseIdentity(identity) orelse return error.ContextSourceTableUnavailable;
        if (source_id == 0) return error.ContextSourceTableUnavailable;
        const p = self.primitives;
        const result = try p.group_read_fn(p.ptr, alloc, .{
            .owner_group_id = group_id,
            .owner_table = table_name,
            .source_table_id = source_id,
            .key = key,
            .read_json = read_json,
            .cancellation = cancellation,
        });
        errdefer alloc.free(result);
        try cancellation.check();
        return result;
    }

    fn openRead(self: *Host, a: Allocator, group_id: u64, own: []const u8, identity: []const u8, definition: @FieldType(SourceRequest, "query_definition"), cancellation: db_types.CancellationToken) !SourceRead {
        try cancellation.check();
        const source_id: ?u64 = if (identity.len == 0) null else parseIdentity(identity) orelse return error.ContextSourceTableUnavailable;
        if (source_id == 0) return error.ContextSourceTableUnavailable;
        const p = self.primitives;
        const read = try p.open_read_fn(p.ptr, a, .{
            .owner_group_id = group_id,
            .owner_table = own,
            .source_table_id = source_id,
            .query_definition = definition,
            .cancellation = cancellation,
        });
        errdefer read.close();
        if (read.owner_table_id == 0 or read.table.table_id != (source_id orelse read.owner_table_id)) return error.TopologyChanged;
        try read.budget.checkpoint();
        return read;
    }
};

fn scanFilter(a: Allocator, envelope_json: []const u8) ![]const u8 {
    return (try local.storage_db_enrichment_context_resolution.queryFilters(a, envelope_json)).scan;
}

/// Keys of the rows matching the storage filter (evaluated by every group),
/// in key order, after `after` (exclusive; "" from the start).
fn scanKeys(read: SourceRead, alloc: Allocator, a: Allocator, filter: []const u8, after: []const u8, limit: u32) ![]const []const u8 {
    var response = (try read.reads.scan(alloc, read.table.name, after, "", .{
        .include_documents = false,
        .inclusive_from = after.len == 0,
        .filter_query_json = filter,
        .limit = limit,
        .execution_deadline_ns = read.budget.deadline_ns,
        .cancellation = read.budget.cancellation,
    }, .read_index)) orelse return error.ContextSourceTableUnavailable;
    defer response.deinit(alloc);
    try read.budget.checkpoint();
    var keys = std.ArrayListUnmanaged([]const u8).empty;
    var lines = std.mem.splitScalar(u8, response.ndjson, '\n');
    while (lines.next()) |line| {
        if (line.len == 0) continue;
        const wire = try record_reader.parseFromSliceLeaky(struct { _id: []const u8 }, a, line, .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
        if (after.len != 0 and std.mem.eql(u8, wire._id, after)) continue;
        try keys.append(a, wire._id);
    }
    return keys.items;
}

fn hydrateMembers(read: SourceRead, alloc: Allocator, a: Allocator, members: []const @import("context_statement_transport.zig").Member, statement_evidence: bool) ![]local.storage_db_enrichment_context_resolution.Row {
    const keys = try a.alloc([]const u8, members.len);
    for (keys, members) |*key, member| {
        // Both sides must support the checked capture. An older resolver
        // would ignore the evidence and issue an independent artifact read.
        if (statement_evidence != (member.statement_artifact_inputs_json != null)) return error.StoredDestinationAuthorizationRevoked;
        key.* = member.key;
    }
    const rows = try hydrateRows(read, alloc, a, keys);
    // A producer's grant covers the authorized images only. Once a row
    // disappears or changes, the entire membership must be recomputed.
    if (rows.len != members.len) return error.StoredDestinationAuthorizationRevoked;
    for (rows, members, 0..) |*row, member, i| {
        try read.budget.checkpointIndex(i);
        const digest = local.storage_db_enrichment_context_dependency_store.sourceRowDigest(row.value);
        if (!std.mem.eql(u8, row.key, member.key) or !std.mem.eql(u8, &digest, &member.source_digest))
            return error.StoredDestinationAuthorizationRevoked;
        row.statement_artifact_inputs_json = member.statement_artifact_inputs_json;
    }
    return rows;
}

/// Logical documents for `keys`, hydrated in bounded exact-ID batches
/// through the routed read fence (one round trip per 64 keys, not per key).
fn hydrateRows(read: SourceRead, alloc: Allocator, a: Allocator, keys: []const []const u8) ![]local.storage_db_enrichment_context_resolution.Row {
    var rows = std.ArrayListUnmanaged(local.storage_db_enrichment_context_resolution.Row).empty;
    var start: usize = 0;
    while (start < keys.len) {
        const batch = keys[start..@min(keys.len, start + 64)];
        start += batch.len;
        try read.budget.checkpoint();
        var hydrated = (try read.reads.hydrateDocuments(alloc, read.table.name, .{
            .execution_deadline_ns = read.budget.deadline_ns,
            .cancellation = read.budget.cancellation,
            .document_authority_mode = .lookup,
            .query = .match_all,
            .filter_doc_ids_positive = true,
            .filter_doc_ids = batch,
            .include_stored = true,
            .limit = @intCast(batch.len),
        }, .read_index)) orelse return error.ContextSourceTableUnavailable;
        defer hydrated.deinit();
        for (batch, hydrated.rows) |key, doc| {
            // Deleted between the scan and the read: no longer a member.
            const value = doc orelse continue;
            try rows.append(a, .{ .key = try a.dupe(u8, key), .value = try a.dupe(u8, value), .primary_image = true });
        }
    }
    return rows.items;
}

/// `{"responses":[{"hits":{"hits":[{"_id","_source"}]}}]}` to a page.
/// Node keys of a query response's graph results, in operation and result
/// order, each once, at most `limit`: node results' nodes, path results'
/// endpoints, and every node bound in a binding row. Nodes owned by another
/// table are not members of this table's source. Aggregates name no rows.
fn graphResultKeysAlloc(a: Allocator, body: []const u8, limit: u32) ![]const []const u8 {
    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, a, body, .{});
    var keys = std.ArrayListUnmanaged([]const u8).empty;
    var seen = std.StringHashMapUnmanaged(void).empty;
    const responses = (if (parsed == .object) parsed.object.get("responses") else null) orelse return keys.items;
    if (responses != .array or responses.array.items.len == 0 or responses.array.items[0] != .object) return keys.items;
    const results = responses.array.items[0].object.get("graph_results") orelse return keys.items;
    if (results != .object) return keys.items;
    const Add = struct {
        fn node(al: Allocator, out: *std.ArrayListUnmanaged([]const u8), s: *std.StringHashMapUnmanaged(void), value: std.json.Value, max: u32) !void {
            if (out.items.len >= max or value != .object) return;
            if (value.object.get("table")) |t| if (t == .string and t.string.len != 0) return;
            const key = value.object.get("key") orelse return;
            if (key != .string) return;
            if ((try s.getOrPut(al, key.string)).found_existing) return;
            try out.append(al, key.string);
        }
    };
    var it = results.object.iterator();
    while (it.next()) |entry| {
        const result = entry.value_ptr.*;
        if (result != .object) continue;
        const kind = result.object.get("kind") orelse continue;
        if (kind != .string) continue;
        if (std.mem.eql(u8, kind.string, "nodes")) {
            const nodes = result.object.get("nodes") orelse continue;
            if (nodes == .array) for (nodes.array.items) |n| try Add.node(a, &keys, &seen, n, limit);
        } else if (std.mem.eql(u8, kind.string, "paths")) {
            const paths = result.object.get("paths") orelse continue;
            if (paths == .array) for (paths.array.items) |path| {
                if (path != .object) continue;
                const nodes = path.object.get("nodes") orelse continue;
                if (nodes == .array and nodes.array.items.len != 0) try Add.node(a, &keys, &seen, nodes.array.items[nodes.array.items.len - 1], limit);
            };
        } else if (std.mem.eql(u8, kind.string, "bindings")) {
            const rows = result.object.get("rows") orelse continue;
            if (rows == .array) for (rows.array.items) |row| {
                if (row != .object) continue;
                var bit = row.object.iterator();
                while (bit.next()) |binding| try Add.node(a, &keys, &seen, binding.value_ptr.*, limit);
            };
        } else if (std.mem.eql(u8, kind.string, "aggregates")) return error.UnsupportedContextPredicate;
    }
    return keys.items;
}

fn primaryField(field: std.json.Value) bool {
    return field == .string and field.string.len != 0 and field.string[0] != '_' and
        std.mem.indexOfNone(u8, field.string, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_") == null;
}

/// Recognize only predicates whose leaves read scalar primary fields. A
/// graph or similarity predicate can introduce a separate producer audience.
fn primaryPredicate(value: std.json.Value, depth: u8) bool {
    if (depth >= 32 or value != .object or value.object.count() == 0) return false;
    if (value.object.get("term")) |term| {
        const literal = if (value.object.get("field")) |field| blk: {
            if (!primaryField(field) or value.object.count() != 2) return false;
            break :blk term;
        } else blk: {
            if (value.object.count() != 1 or term != .object or term.object.count() != 1 or
                !primaryField(.{ .string = term.object.keys()[0] })) return false;
            break :blk term.object.values()[0];
        };
        return switch (literal) {
            .string, .integer, .float, .bool => true,
            else => false,
        };
    }
    if (value.object.count() != 1) return false;
    if (value.object.get("bool")) |branches| {
        if (branches != .object or branches.object.count() == 0) return false;
        for (branches.object.keys(), branches.object.values()) |key, children| {
            if (!std.mem.eql(u8, key, "must") and !std.mem.eql(u8, key, "must_not") and
                !std.mem.eql(u8, key, "filter") and !std.mem.eql(u8, key, "should")) return false;
            if (!primaryChildren(children, depth)) return false;
        }
        return true;
    }
    const children = value.object.get("conjuncts") orelse value.object.get("disjuncts") orelse return false;
    return primaryChildren(children, depth);
}

fn primaryChildren(children: std.json.Value, depth: u8) bool {
    if (children == .object) return primaryPredicate(children, depth + 1);
    if (children != .array or children.array.items.len == 0) return false;
    for (children.array.items) |child| if (!primaryPredicate(child, depth + 1)) return false;
    return true;
}

fn physicalTextFence(catalog: std.json.Value, name: []const u8, field: ?[]const u8) ?db_types.IndexAliasFence {
    if (catalog != .object or name.len == 0) return null;
    const config = catalog.object.get(name) orelse return null;
    if (config != .object) return null;
    for (config.object.keys()) |key| {
        if (!std.mem.eql(u8, key, "name") and !std.mem.eql(u8, key, "type") and !std.mem.eql(u8, key, "field") and !std.mem.eql(u8, key, "_index_incarnation")) return null;
    }
    const kind = config.object.get("type") orelse return null;
    if (kind != .string or !std.mem.eql(u8, kind.string, "full_text")) return null;
    if (field) |expected| {
        const stored = config.object.get("field") orelse return null;
        if (stored != .string or !std.mem.eql(u8, stored.string, expected)) return null;
    } else if (config.object.contains("field")) return null;
    if (config.object.get("name")) |physical| {
        if (physical != .string or !std.mem.eql(u8, physical.string, name)) return null;
    }
    const incarnation = local.api_coverage_policy.incarnation(config) orelse return null;
    if (incarnation == 0) return null;
    return .{ .name = name, .incarnation = incarnation };
}

const RankedEvidence = struct {
    primary: ?u64 = null,
    producer: ?local.storage_db_enrichment_context_resolution.RankedProducerAudience = null,
};

const RankedProducer = struct {
    fence: db_types.IndexAliasFence,
    audience: db_types.RecordedContextAudience,
    sources: []const u64,
};

/// Bind against the same catalog the read lease will recheck. The private
/// parser has no public semantic resolver to turn aliases into physical names.
fn bindPrivateAliases(a: Allocator, table: TableInfo, body: []const u8) ![]const u8 {
    const aliases = local.api_index_metadata.aliases;
    if (std.mem.indexOf(u8, table.indexes_json, aliases.key) == null and
        std.mem.indexOfScalar(u8, table.indexes_json, '\\') == null) return body;
    const catalog = try std.json.parseFromSliceLeaky(std.json.Value, a, table.indexes_json, .{});
    if (catalog != .object) return error.InvalidTableIndexMetadata;
    if (!catalog.object.contains(aliases.key)) return body;
    const lowered = (try local.api_query_contract.lowerPublicQueryShapeAlloc(a, body)) orelse body;
    const query = try aliases.parseBoundQuery(a, catalog, lowered);
    const fences = query.object.get("_index_alias_fences") orelse return body;
    for (fences.array.items) |*fence| {
        if (fence.object.get("incarnation").?.integer != 0) continue;
        const name = fence.object.get("name").?.string;
        const config = catalog.object.get(name) orelse return error.InvalidTableIndexMetadata;
        const identity = (try @import("indexes.zig").indexRuntimeIdentity(a, name, config)) orelse return error.InvalidTableIndexMetadata;
        try fence.object.put(a, "incarnation", .{ .integer = @intCast(identity.incarnation) });
    }
    return std.json.Stringify.valueAlloc(a, query, .{});
}

fn requireTableSelectors(a: Allocator, sources: []const ctx.Source) !void {
    for (sources) |source| {
        if (source.kind != .search or source.search.request.len == 0) continue;
        const request = try std.json.parseFromSliceLeaky(std.json.Value, a, source.search.request, .{});
        if (request != .object or ctx.sqlRequestValue(request.object) or ctx.cypherRequestValue(request.object))
            return error.Forbidden;
    }
}

fn requirePrivateProducers(a: Allocator, collect: CollectEnrichments, table: TableInfo, artifacts: []const []const u8) !void {
    for (try collect.collect_fn(a, table.indexes_json)) |cfg| {
        if (cfg.context_sources_json.len == 0) continue;
        for (artifacts) |artifact| {
            if (std.mem.eql(u8, cfg.name, artifact)) break;
        } else continue;
        var declaration = try ctx.parseStoredJson(a, cfg.context_sources_json);
        defer declaration.deinit();
        try requireTableSelectors(a, declaration.sources);
    }
}

/// The worker has no independent statement or administrator grant. Its
/// table declarations can cover only table identities. Check the retained
/// ledger under the index lease, including empty pages and replaced recipes.
fn coveredSources(a: Allocator, owner: u64, ids: []const u64) ![]const []const u8 {
    const store = local.storage_db_enrichment_context_dependency_store;
    const own = std.mem.indexOfScalar(u64, ids, owner) != null;
    const allowed = try a.alloc([]const u8, ids.len + @as(usize, @intFromBool(own)));
    for (ids, 0..) |id, i| {
        var buf: [store.max_server_table_identity_len]u8 = undefined;
        allowed[i] = try store.coveredPublicationIdentityAlloc(a, store.formatServerTableIdentity(&buf, id));
    }
    if (own) allowed[ids.len] = try store.coveredPublicationIdentityAlloc(a, "");
    stable_sort.sort([]const u8, allowed, {}, @import("context_index_access.zig").lessThan);
    return allowed;
}

/// An exact ranked proof already pins and guards all its inputs. Other
/// shapes still need admission before any rows can reach the generator.
/// They gain no new evidence for releasing a downstream publication.
fn admitPrivateSearch(a: Allocator, p: Primitives, table: TableInfo, shape: std.json.Value, req: *db_types.SearchRequest) !RankedEvidence {
    if (req.recorded_context_audience != null) return error.InvalidQueryRequest;
    if (try bindRankedText(a, table, shape, req, p.collect)) |proof| return proof;
    const access = @import("context_index_access.zig");
    const selected = try access.selectAlloc(a, table.indexes_json, req.*);
    if (selected.roots.len == 0 and !selected.all_artifacts) return .{};
    try @import("distributed_graph.zig").requireArtifactGraphFilters(a, req.*);
    const tables = try p.tables_fn(p.ptr, a);
    const owner = findByName(tables, table.name) orelse return error.TopologyChanged;
    if (owner.table_id != table.table_id or !std.mem.eql(u8, owner.indexes_json, table.indexes_json)) return error.TopologyChanged;
    const producers = try access.producerScopeAlloc(a, tables, owner, selected.roots);
    try requirePrivateProducers(a, p.collect, owner, producers.owner_artifacts);
    for (producers.upstream) |upstream| try requirePrivateProducers(a, p.collect, upstream.table, upstream.artifacts);
    const ids = try a.alloc(u64, producers.source_tables.len);
    for (producers.source_tables, ids) |name, *id| {
        const source = findByName(tables, name) orelse return error.TopologyChanged;
        id.* = source.table_id;
    }
    if (selected.index_fences.len != 0)
        req.index_alias_fences = try std.mem.concat(a, db_types.IndexAliasFence, &.{ req.index_alias_fences, selected.index_fences });
    req.recorded_context_audience = .{
        .all_artifacts = selected.all_artifacts,
        .artifacts = if (selected.all_artifacts) &.{} else producers.owner_artifacts,
        .allowed_source_ids = try coveredSources(a, owner.table_id, ids),
    };
    return .{};
}

/// Direct documents, live predicates and manual graph traversals read
/// only the declared tables. Ranked requests and generated edges may
/// depend on additional producers. Storage checks retained memberships
/// under the same index lease as the search, including empty pages.
fn rankedProducer(a: Allocator, table: TableInfo, catalog: std.json.Value, name: []const u8, field: []const u8, collect: CollectEnrichments) !?RankedProducer {
    if (catalog != .object or name.len == 0) return null;
    const config = catalog.object.get(name) orelse return null;
    if (config != .object) return null;
    for (config.object.keys()) |key| {
        if (!std.mem.eql(u8, key, "name") and !std.mem.eql(u8, key, "type") and !std.mem.eql(u8, key, "sources") and !std.mem.eql(u8, key, "_index_incarnation")) return null;
    }
    if (config.object.get("name")) |physical| {
        if (physical != .string or !std.mem.eql(u8, physical.string, name)) return null;
    }
    const kind = config.object.get("type") orelse return null;
    if (kind != .string or !std.mem.eql(u8, kind.string, "full_text")) return null;
    const incarnation = local.api_coverage_policy.incarnation(config) orelse return null;
    if (incarnation == 0) return null;
    const inputs = config.object.get("sources") orelse return null;
    if (inputs != .array or inputs.array.items.len == 0) return null;
    const configs = try collect.collect_fn(a, table.indexes_json);
    var names: std.StringArrayHashMapUnmanaged(void) = .empty;
    var ids: std.AutoArrayHashMapUnmanaged(u64, void) = .empty;
    const store = local.storage_db_enrichment_context_dependency_store;
    for (inputs.array.items) |input| {
        if (input != .object or input.object.count() != 2) return null;
        const selected = input.object.get("field") orelse return null;
        if (selected != .string or !std.mem.eql(u8, selected.string, field)) return null;
        const artifact = input.object.get("artifact") orelse return null;
        if (artifact != .string or artifact.string.len == 0) return null;
        if ((try names.getOrPut(a, artifact.string)).found_existing) continue;
        const cfg = for (configs) |candidate| {
            if (std.mem.eql(u8, candidate.name, artifact.string)) break candidate;
        } else return null;
        if (cfg.kind != .asset or cfg.source_artifact_name.len != 0 or cfg.source != null or
            cfg.neighbor_context != null or cfg.prior_context != null or cfg.context_sources_json.len == 0) return null;
        var declaration = try ctx.parseStoredJson(a, cfg.context_sources_json);
        defer declaration.deinit();
        if (declaration.sources.len == 0) return null;
        try requireTableSelectors(a, declaration.sources);
        for (declaration.sources) |source| {
            if (source.artifact_names.len != 0) return null;
            switch (source.kind) {
                .document, .query => {},
                .graph => if (source.graph.include_generated) return null,
                .search => return null,
            }
            const id = if (source.table_id.len == 0) table.table_id else store.parseServerTableIdentity(source.table_id) orelse return null;
            try ids.put(a, id, {});
        }
    }
    return .{
        .fence = .{ .name = name, .incarnation = incarnation },
        .audience = .{ .artifacts = names.keys(), .allowed_source_ids = try coveredSources(a, table.table_id, ids.keys()) },
        .sources = ids.keys(),
    };
}

fn bindRankedPrimary(a: Allocator, table: TableInfo, request: std.json.Value, req: *db_types.SearchRequest) !?u64 {
    const evidence = try bindRankedText(a, table, request, req, null) orelse return null;
    return evidence.primary;
}

/// Bind every physical index before attesting. A filtered primary search
/// can require both indexes even when the predicate proves no audience.
/// Returning null still requires the general producer admission checks.
fn bindRankedText(a: Allocator, table: TableInfo, request: std.json.Value, req: *db_types.SearchRequest, collect: ?CollectEnrichments) !?RankedEvidence {
    if (req.recorded_context_audience != null) return null;
    if (req.full_text_queries.len != 1 or req.index_alias_fences.len != 0 or table.table_id == 0) return null;
    const name = req.full_text_queries[0].index_name;
    if (request != .object) return null;
    for (request.object.keys()) |key| {
        if (!std.mem.eql(u8, key, "full_text_index") and !std.mem.eql(u8, key, "full_text_search") and
            !std.mem.eql(u8, key, "limit") and !std.mem.eql(u8, key, "filter_query")) return null;
    }
    const index = request.object.get("full_text_index") orelse return null;
    if (index != .string or !std.mem.eql(u8, index.string, name)) return null;
    const search = request.object.get("full_text_search") orelse return null;
    if (search != .object or search.object.count() != 2) return null;
    const field = search.object.get("field") orelse return null;
    const term = search.object.get("match") orelse return null;
    if (term != .string or !primaryField(field)) return null;
    const catalog = try std.json.parseFromSliceLeaky(std.json.Value, a, table.indexes_json, .{});
    const primary_fence = physicalTextFence(catalog, name, field.string);
    const producer = if (primary_fence == null) try rankedProducer(a, table, catalog, name, field.string, collect orelse return null) orelse return null else null;
    const ranked = primary_fence orelse producer.?.fence;
    if (request.object.get("filter_query")) |predicate| {
        const attested = primaryPredicate(predicate, 0);
        if (!attested and producer != null) return null;
        const primary = table.primary_text_index orelse return null;
        if (req.primary_text_index_name) |bound| if (!std.mem.eql(u8, bound, primary)) return null;
        if (req.index_name) |bound| if (!std.mem.eql(u8, bound, primary)) return null;
        const filter = physicalTextFence(catalog, primary, null) orelse return null;
        req.index_alias_fences = try a.dupe(db_types.IndexAliasFence, &.{ ranked, filter });
        req.primary_text_index_name = primary;
        if (!attested) return null;
    } else {
        if (req.filter_query_json.len != 0 or req.filter_text != null) return null;
        req.index_alias_fences = try a.dupe(db_types.IndexAliasFence, &.{ranked});
    }
    if (producer) |bound| {
        req.recorded_context_audience = bound.audience;
        return .{ .producer = .{ .corpus = table.table_id, .sources = bound.sources } };
    }
    return .{ .primary = table.table_id };
}

fn hitsPageAlloc(alloc: Allocator, a: Allocator, body: []const u8, proof: RankedEvidence) ![]u8 {
    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, a, body, .{});
    var rows = std.ArrayListUnmanaged(local.storage_db_enrichment_context_resolution.Row).empty;
    hits: {
        const responses = parsed.object.get("responses") orelse break :hits;
        if (responses != .array or responses.array.items.len == 0) break :hits;
        const first = responses.array.items[0];
        if (first != .object) break :hits;
        const outer = first.object.get("hits") orelse break :hits;
        if (outer != .object) break :hits;
        const list = outer.object.get("hits") orelse break :hits;
        if (list != .array) break :hits;
        for (list.array.items) |hit| {
            if (hit != .object) continue;
            const id = hit.object.get("_id") orelse continue;
            if (id != .string) continue;
            const source = hit.object.get("_source") orelse continue;
            try rows.append(a, .{ .key = try a.dupe(u8, id.string), .value = try std.json.Stringify.valueAlloc(a, source, .{}) });
        }
    }
    return host_json.encodeRankedPageAlloc(alloc, rows.items, true, proof.primary, proof.producer);
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

fn testCollect(a: Allocator, indexes_json: []const u8) anyerror![]const db_types.EnrichmentConfig {
    // Test catalogs carry `{"enrichments":[{"name","context_sources_json"}]}`.
    const parsed = try record_reader.parseFromSliceLeaky(struct { enrichments: []const struct { name: []const u8, context_sources_json: []const u8 = "", source_artifact_name: []const u8 = "" } = &.{} }, a, indexes_json, .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
    const out = try a.alloc(db_types.EnrichmentConfig, parsed.enrichments.len);
    for (parsed.enrichments, out) |e, *c| c.* = .{ .name = e.name, .kind = .asset, .context_sources_json = e.context_sources_json, .source_artifact_name = e.source_artifact_name };
    return out;
}

test "context host admission maps public source names to storage names" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const collect = CollectEnrichments{ .collect_fn = testCollect };
    // Server catalogs key tables by storage name, never by public name.
    const tables = [_]TableInfo{
        .{ .table_id = 7, .name = "table:aa", .indexes_json = "{}" },
        .{ .table_id = 9, .name = "table:bb", .indexes_json = "{}" },
    };
    const Names = struct {
        fn resolve(_: *anyopaque, ra: Allocator, public_name: []const u8) anyerror!?[]u8 {
            if (std.mem.eql(u8, public_name, "orgs")) return try ra.dupe(u8, "table:aa");
            if (std.mem.eql(u8, public_name, "secret")) return error.Forbidden;
            return null;
        }
    };
    var unused: u8 = 0;
    const names = PublicNameResolver{ .ptr = &unused, .resolve_fn = Names.resolve };
    const sources = try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"org":{"document":{"table":"orgs","key_from":"/org"},"fields":["name"]}}
    , .{});
    const stored = try admitResolvingAlloc(alloc, &tables, collect, "table:bb", "summary", sources, null, null, names, "");
    defer alloc.free(stored);
    try std.testing.expect(std.mem.indexOf(u8, stored, "\"table_id\":\"srv:7\"") != null);
    // Without the mapping the public name matches no catalog entry.
    try std.testing.expectError(error.UnknownContextSourceTable, admitAlloc(alloc, &tables, collect, "table:bb", "summary", sources, null, null));
    // A storage name is not a valid public name.
    const by_storage = try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"org":{"document":{"table":"table:aa","key_from":"/org"},"fields":["name"]}}
    , .{});
    try std.testing.expectError(error.InvalidContextSourcesConfig, admitResolvingAlloc(alloc, &tables, collect, "table:bb", "s", by_storage, null, null, names, ""));
    // Authorization failures surface instead of being treated as unknown.
    const secret = try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"org":{"document":{"table":"secret","key_from":"/org"},"fields":["name"]}}
    , .{});
    try std.testing.expectError(error.Forbidden, admitResolvingAlloc(alloc, &tables, collect, "table:bb", "s", secret, null, null, names, ""));
}

test "context host admission resolves names, rejects cycles, and computes inbound topology" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const collect = CollectEnrichments{ .collect_fn = testCollect };
    const parse = struct {
        fn of(pa: Allocator, raw: []const u8) !std.json.Value {
            return std.json.parseFromSliceLeaky(std.json.Value, pa, raw, .{});
        }
    };
    var tables = [_]TableInfo{
        .{ .table_id = 7, .name = "orgs", .indexes_json = "{}" },
        .{ .table_id = 9, .name = "docs", .indexes_json = "{}" },
    };
    const stored = try admitAlloc(alloc, &tables, collect, "docs", "summary", try parse.of(a,
        \\{"org":{"document":{"table":"orgs","key_from":"/org"},"fields":["name"]}}
    ), null, null);
    defer alloc.free(stored);
    try std.testing.expect(std.mem.indexOf(u8, stored, "\"table_id\":\"srv:7\"") != null);
    try std.testing.expectError(error.UnknownContextSourceTable, admitAlloc(alloc, &tables, collect, "docs", "s", try parse.of(a,
        \\{"x":{"document":{"table":"missing","key_from":"/k"},"fields":["a"]}}
    ), null, null));
    // Graph sources and generated-artifact fields are admitted (read from the
    // owning group); a cross-table artifact cycle is not.
    const graph = try admitAlloc(alloc, &tables, collect, "docs", "s", try parse.of(a,
        \\{"g":{"query":{"graph_queries":{"g":{"index":"refs","traverse":{}}}},"fields":["a"]}}
    ), null, null);
    alloc.free(graph);
    const artifacts = try admitAlloc(alloc, &tables, collect, "docs", "s", try parse.of(a,
        \\{"x":{"query":{"table":"orgs","filter_query":{"field":"k","term":"v"}},"fields":["_artifacts.tag"]}}
    ), null, null);
    alloc.free(artifacts);

    // `orgs.tag` reading `docs.summary` while `docs.summary` reads
    // `orgs._artifacts.tag` closes a cycle across tables.
    const reads_tag = try admitAlloc(alloc, &tables, collect, "docs", "summary", try parse.of(a,
        \\{"x":{"query":{"table":"orgs","filter_query":{"field":"k","term":"v"}},"fields":["_artifacts.tag"]}}
    ), null, null);
    defer alloc.free(reads_tag);
    var cyclic = tables;
    cyclic[0].indexes_json = try std.fmt.allocPrint(a, "{{\"enrichments\":[{{\"name\":\"tag\",\"context_sources_json\":{f}}}]}}", .{std.json.fmt(try admitAlloc(a, &tables, collect, "orgs", "tag", try parse.of(a,
        \\{"y":{"query":{"table":"docs","filter_query":{"field":"k","term":"v"}},"fields":["_artifacts.summary"]}}
    ), null, null), .{})});
    try std.testing.expectError(error.ContextSourceFeedbackCycle, admitAlloc(alloc, &cyclic, collect, "docs", "summary", try parse.of(a,
        \\{"x":{"query":{"table":"orgs","filter_query":{"field":"k","term":"v"}},"fields":["_artifacts.tag"]}}
    ), null, null));

    // Inbound topology of `orgs` lists the `docs` declaration.
    tables[1].indexes_json = try std.fmt.allocPrint(a, "{{\"enrichments\":[{{\"name\":\"summary\",\"context_sources_json\":{f}}}]}}", .{std.json.fmt(stored, .{})});
    const topology = try topologyJsonAlloc(alloc, &tables, collect, "orgs");
    defer alloc.free(topology);
    try std.testing.expect(std.mem.indexOf(u8, topology, "\"table_id\":\"srv:7\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, topology, "\"dependent_table_id\":\"srv:9\"") != null);
    const own = try topologyJsonAlloc(alloc, &tables, collect, "docs");
    defer alloc.free(own);
    try std.testing.expect(std.mem.indexOf(u8, own, "\"inbound\":[]") != null);
}

test "context host cancels scoped planning and submission on owner close" {
    const Capture = struct {
        fn begin(ptr: *anyopaque, alloc: Allocator, _: u64, cancellation: db_types.CancellationToken) ![]u8 {
            const closing: *std.atomic.Value(bool) = @ptrCast(@alignCast(ptr));
            closing.store(true, .release);
            try std.testing.expect(cancellation.isCancelled());
            return alloc.dupe(u8, "late scope");
        }
        fn submit(ptr: *anyopaque, _: Allocator, _: u64, _: []const u8, _: []const u8, _: command_mod.Command, cancellation: db_types.CancellationToken) !void {
            const closing: *std.atomic.Value(bool) = @ptrCast(@alignCast(ptr));
            closing.store(true, .release);
            try cancellation.check();
            return error.UnexpectedSubmission;
        }
    };
    var closing = std.atomic.Value(bool).init(false);
    var host = Host{ .primitives = undefined };
    host.primitives.ptr = &closing;
    host.primitives.begin_work_fn = Capture.begin;
    host.primitives.propose_work_fn = Capture.submit;
    const token = db_types.CancellationToken.fromAtomic(&closing);
    try std.testing.expectError(error.Canceled, host.callWithCancellation(std.testing.allocator, @backingInt(host_json.Op.begin_work), 7, "docs", "", token));
    try std.testing.expect(closing.load(.acquire));
    closing.store(false, .release);
    const request =
        \\{"scope":"scope","command":{}}
    ;
    try std.testing.expectError(error.Canceled, host.callWithCancellation(std.testing.allocator, @backingInt(host_json.Op.propose_work), 7, "docs", request, token));
    try std.testing.expect(closing.load(.acquire));
}

fn unexpectedGroupRead(_: *anyopaque, _: Allocator, _: GroupRead) ![]u8 {
    return error.UnexpectedGroupRead;
}

test "context host preserves physical source identity and cancellation for captured group reads" {
    const Capture = struct {
        closing: std.atomic.Value(bool) = .init(false),
        count: usize = 0,
        close_during_read: bool = false,

        fn read(ptr: *anyopaque, alloc: Allocator, request: GroupRead) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(71, request.owner_group_id);
            try std.testing.expectEqualStrings("docs", request.owner_table);
            try std.testing.expectEqualStrings("target", request.key);
            try std.testing.expect(std.mem.startsWith(u8, request.read_json, "{\"mode\":\"context_read\",\"context\":{"));
            const own = std.mem.indexOf(u8, request.read_json, "\"op\":\"edges\"") != null;
            try std.testing.expectEqual(@as(?u64, if (own) null else 9), request.source_table_id);
            self.count += 1;
            if (self.close_during_read) {
                self.closing.store(true, .release);
                try std.testing.expect(request.cancellation.isCancelled());
            }
            return alloc.dupe(u8, "{}");
        }
    };
    const alloc = std.testing.allocator;
    var capture = Capture{};
    var host = Host{ .primitives = undefined };
    host.primitives.ptr = &capture;
    host.primitives.group_read_fn = Capture.read;
    const token = db_types.CancellationToken.fromAtomic(&capture.closing);
    const edges =
        \\{"table":"","graph_index":"links","node":"target"}
    ;
    const artifacts =
        \\{"table":"srv:9","key":"target","names":["tag"]}
    ;
    for ([_]host_json.Op{ .edges, .artifacts, .artifact_inputs, .artifact_input_row_evidence }) |op| {
        const result = try host.callWithCancellation(alloc, @backingInt(op), 71, "docs", if (op == .edges) edges else artifacts, token);
        defer alloc.free(result);
        try std.testing.expectEqualStrings("{}", result);
    }
    for ([_][]const u8{ "docs", "srv:0", "srv:unknown" }) |invalid| {
        const body = try std.json.Stringify.valueAlloc(alloc, .{ .table = invalid, .key = "target", .names = .{"tag"} }, .{});
        defer alloc.free(body);
        try std.testing.expectError(error.ContextSourceTableUnavailable, host.call(alloc, @backingInt(host_json.Op.artifacts), 71, "docs", body));
    }
    capture.close_during_read = true;
    try std.testing.expectError(error.Canceled, host.callWithCancellation(alloc, @backingInt(host_json.Op.artifacts), 71, "docs", artifacts, token));
    try std.testing.expectError(error.Canceled, host.callWithCancellation(alloc, @backingInt(host_json.Op.edges), 71, "docs", edges, token));
    try std.testing.expectEqual(5, capture.count);
}

test "context host withholds changed statement images and rechecks empty results and misses" {
    const transport = @import("context_statement_transport.zig");
    const Probe = struct {
        opens: usize = 0,
        closes: usize = 0,
        verified: usize = 0,
        invalid: bool = false,
        changed: bool = false,
        empty: bool = false,
        artifacts: bool = false,
        misbound: bool = false,
        const row = "{\"visible\":true}";
        const consistency_type = local.storage_read_consistency.ReadConsistency;

        fn open(ptr: *anyopaque, _: Allocator, request: SourceRequest) !SourceRead {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(71, request.owner_group_id);
            try std.testing.expectEqualStrings("docs", request.owner_table);
            try std.testing.expectEqual(@as(?u64, 9), request.source_table_id);
            self.opens += 1;
            return .{
                .ptr = ptr,
                .table = .{ .table_id = 9, .name = "people", .indexes_json = "{}" },
                .owner_table_id = 7,
                .reads = .{ .ptr = ptr, .vtable = &.{ .lookup = lookup, .query = query, .scan = undefined } },
                .budget = .{ .cancellation = request.cancellation },
                .validate_fn = verify,
                .close_fn = close,
            };
        }
        fn verify(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.verified += 1;
            if (self.invalid) return error.TopologyChanged;
        }
        fn close(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.closes += 1;
        }
        fn lookup(_: *anyopaque, _: Allocator, name: []const u8, _: []const u8, opts: db_types.LookupOptions, consistency: consistency_type) !?table_reads.LookupResponse {
            try std.testing.expectEqualStrings("people", name);
            try std.testing.expectEqual(.read_index, consistency);
            try std.testing.expect(opts.cancellation != null);
            return null;
        }
        fn query(ptr: *anyopaque, a: Allocator, name: []const u8, req: db_types.SearchRequest, consistency: consistency_type) !?local.api_query_response.QueryResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expect(!self.empty);
            try std.testing.expectEqualStrings("people", name);
            try std.testing.expectEqual(.read_index, consistency);
            try std.testing.expectEqualStrings("a", req.filter_doc_ids[0]);
            try std.testing.expect(req.cancellation != null);
            return .{ .json = try a.dupe(u8, if (self.changed)
                \\{"responses":[{"hits":{"hits":[{"_id":"a","_source":{"visible":false}}]}}]}
            else
                \\{"responses":[{"hits":{"hits":[{"_id":"a","_source":{"visible":true}}]}}]}
            ) };
        }
        fn members(ptr: *anyopaque, a: Allocator, request: transport.Request, _: db_types.CancellationToken) !transport.Page {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(7, request.owner_table_id);
            try std.testing.expectEqual(9, request.source_table_id);
            try std.testing.expectEqualStrings("people", request.source_table);
            const Evidence = local.storage_db_enrichment_context_dependency_store.StatementAudience;
            const audience = try (Evidence{ .source_id = if (self.misbound) 11 else 9, .sql_table_id = 13 }).encode(a);
            if (self.empty) return .{ .members = &.{}, .audience = audience };
            return .{ .audience = audience, .members = try a.dupe(transport.Member, &.{.{
                .key = "a",
                .source_digest = local.storage_db_enrichment_context_dependency_store.sourceRowDigest(row),
                .statement_artifact_inputs_json = if (self.artifacts) "{\"approved\":true}" else null,
            }}) };
        }
    };
    const a = std.testing.allocator;
    var probe: Probe = .{};
    var host = Host{ .primitives = undefined };
    host.primitives.ptr = &probe;
    host.primitives.open_read_fn = Probe.open;
    host.primitives.statement_fn = Probe.members;
    const statement =
        \\{"table":"srv:9","request":"{\"sql\":{}}","k":1}
    ;
    const op = @backingInt(host_json.Op.request);
    const first = try host.call(a, op, 71, "docs", statement);
    defer a.free(first);
    try std.testing.expect(std.mem.indexOf(u8, first, "visible") != null);
    const evidence =
        \\{"table":"srv:9","request":"{\"sql\":{}}","k":1,"statement_evidence":true}
    ;
    try std.testing.expectError(error.StoredDestinationAuthorizationRevoked, host.call(a, op, 71, "docs", evidence));
    probe.artifacts = true;
    try std.testing.expectError(error.StoredDestinationAuthorizationRevoked, host.call(a, op, 71, "docs", statement));
    const checked = try host.call(a, op, 71, "docs", evidence);
    defer a.free(checked);
    try std.testing.expect(std.mem.indexOf(u8, checked, "approved") != null);
    probe.artifacts = false;
    probe.changed = true;
    try std.testing.expectError(error.StoredDestinationAuthorizationRevoked, host.call(a, op, 71, "docs", statement));
    probe.empty = true;
    probe.misbound = true;
    try std.testing.expectError(error.StoredDestinationAuthorizationRevoked, host.call(a, op, 71, "docs", statement));
    probe.misbound = false;
    probe.invalid = true;
    try std.testing.expectError(error.TopologyChanged, host.call(a, op, 71, "docs", statement));
    try std.testing.expectError(error.TopologyChanged, host.call(a, @backingInt(host_json.Op.lookup), 71, "docs",
        \\{"table":"srv:9","key":"missing"}
    ));
    try std.testing.expectEqual(8, probe.opens);
    try std.testing.expectEqual(probe.opens, probe.closes);
    try std.testing.expectEqual(4, probe.verified);
}

test "context host delivers notices to every group of the dependent table" {
    const alloc = std.testing.allocator;
    const Fake = struct {
        proposals: std.ArrayListUnmanaged(struct { group: u64, inbox: usize, remote: bool }) = .empty,
        closing: ?*std.atomic.Value(bool) = null,
        fn propose(ptr: *anyopaque, _: Allocator, group_id: u64, _: []const u8, command: command_mod.Command, options: ProposalOptions) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.closing) |flag| flag.store(true, .release);
            try options.owner_cancellation.check();
            try self.proposals.append(std.testing.allocator, .{ .group = group_id, .inbox = command.inbox.len, .remote = options.remote });
        }
        fn isLeader(_: *anyopaque, group_id: u64) bool {
            return group_id == 1;
        }
        fn groups(_: *anyopaque, a: Allocator, name: []const u8) anyerror![]const u64 {
            const out = try a.alloc(u64, if (std.mem.eql(u8, name, "docs")) 3 else 1);
            for (out, 0..) |*g, i| g.* = 10 + i;
            return out;
        }
        fn tables(_: *anyopaque, a: Allocator) anyerror![]const TableInfo {
            const out = try a.alloc(TableInfo, 2);
            out[0] = .{ .table_id = 7, .name = "orgs", .indexes_json = "{}" };
            out[1] = .{ .table_id = 9, .name = "docs", .indexes_json = "{}" };
            return out;
        }
        fn reads(_: *anyopaque, _: Allocator, _: SourceRequest) !SourceRead {
            unreachable;
        }
        fn parseQuery(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) anyerror!db_types.SearchRequest {
            return error.UnsupportedQueryRequest;
        }
    };
    var fake = Fake{};
    defer fake.proposals.deinit(alloc);
    var host = Host{ .primitives = .{ .ptr = &fake, .propose_fn = Fake.propose, .is_leader_fn = Fake.isLeader, .groups_fn = Fake.groups, .group_read_fn = unexpectedGroupRead, .tables_fn = Fake.tables, .open_read_fn = Fake.reads, .collect = .{ .collect_fn = testCollect }, .parse_query_fn = Fake.parseQuery } };
    const out = try host.call(alloc, @backingInt(host_json.Op.deliver), 10, "orgs", "{\"dependent\":\"srv:9\",\"notice\":\"n\"}");
    alloc.free(out);
    try std.testing.expectEqual(@as(usize, 3), fake.proposals.items.len);
    for (fake.proposals.items) |p| try std.testing.expect(p.remote and p.inbox == 1);
    // Own-table notices go to every group of the owner's own table.
    const own = try host.call(alloc, @backingInt(host_json.Op.deliver), 10, "orgs", "{\"dependent\":\"\",\"notice\":\"n\"}");
    alloc.free(own);
    try std.testing.expectEqual(@as(usize, 4), fake.proposals.items.len);
    const leader = try host.call(alloc, @backingInt(host_json.Op.is_leader), 1, "orgs", "");
    defer alloc.free(leader);
    try std.testing.expectEqualStrings("1", leader);
    try std.testing.expectError(error.ContextDependentUnavailable, host.call(alloc, @backingInt(host_json.Op.deliver), 10, "orgs", "{\"dependent\":\"srv:404\",\"notice\":\"n\"}"));

    // Close can start after dispatch, either during a local plan or between
    // groups in a delivery. Both paths borrow the live signal.
    var closing = std.atomic.Value(bool).init(false);
    fake.closing = &closing;
    try std.testing.expectError(error.Canceled, host.callWithCancellation(alloc, @backingInt(host_json.Op.propose), 10, "docs", "{\"deletes\":[\"01\"]}", .fromAtomic(&closing)));
    closing.store(false, .release);
    try std.testing.expectError(error.Canceled, host.callWithCancellation(alloc, @backingInt(host_json.Op.deliver), 10, "orgs", "{\"dependent\":\"srv:9\",\"notice\":\"n\"}", .fromAtomic(&closing)));
    try std.testing.expectEqual(4, fake.proposals.items.len);
}

var test_collect_calls: usize = 0;

fn countingTestCollect(a: Allocator, indexes_json: []const u8) anyerror![]const db_types.EnrichmentConfig {
    test_collect_calls += 1;
    return testCollect(a, indexes_json);
}

test "context host does not retain declarations without cross-table readers" {
    const alloc = std.testing.allocator;
    var cache = Host.DeclarationCache{};
    defer if (cache.arena) |*arena| arena.deinit();
    const own =
        \\{"sources":{"org":{"document":{"key_from":"/org"},"fields":["name"]}}}
    ;
    const indexes = try std.fmt.allocPrint(alloc, "{{\"enrichments\":[{{\"name\":\"brief\",\"context_sources_json\":{f}}}]}}", .{std.json.fmt(own, .{})});
    defer alloc.free(indexes);
    var tables: [256]TableInfo = undefined;
    for (&tables, 0..) |*table, i| table.* = .{ .table_id = i + 1, .name = "docs", .indexes_json = indexes };
    try std.testing.expect(!cache.participants.contains(1));
    std.mem.swap(TableInfo, &tables[0], &tables[127]);
    try cache.refreshLocked(alloc, &tables, .{ .collect_fn = testCollect });
    try std.testing.expect(cache.any_context_sources);
    try std.testing.expectEqual(@as(usize, 0), cache.inbound.by_table.count());
    try std.testing.expectEqual(@as(usize, 0), cache.arena.?.queryCapacity());
    for (tables) |table| try std.testing.expect(cache.participants.contains(table.table_id));
    try std.testing.expect(!cache.participants.contains(0));
    try std.testing.expect(!cache.participants.contains(tables.len + 1));

    // A sparse refresh must retain only actual participants, including
    // own-table readers on either side of an unrelated group.
    tables[1].indexes_json = "{}";
    tables[3].indexes_json = "{}";
    try cache.refreshLocked(alloc, tables[0..4], .{ .collect_fn = testCollect });
    try std.testing.expect(cache.participants.contains(128));
    try std.testing.expect(cache.participants.contains(3));
    try std.testing.expect(!cache.participants.contains(4));
    try std.testing.expect(!cache.participants.contains(2));
    try cache.refreshLocked(alloc, &.{}, .{ .collect_fn = testCollect });
    try std.testing.expect(!cache.participants.contains(3));
    try std.testing.expect(!cache.participants.contains(128));
    try std.testing.expectEqual(@as(usize, 0), cache.arena.?.queryCapacity());
}

test "context host retains inbound routes on a failed filter refresh and retries the same catalog" {
    const alloc = std.testing.allocator;
    const old =
        \\{"sources":{"q":{"document":{"table_id":"srv:7","key_from":"/org"},"fields":["name"]}}}
    ;
    // A large disjunction exercises allocations inside the filter tree,
    // after decoding the enclosing declaration has already succeeded.
    var public = std.ArrayList(u8).empty;
    defer public.deinit(alloc);
    try public.appendSlice(alloc, "{\"q\":{\"query\":{\"filter_query\":{\"disjuncts\":[");
    for (0..36) |i| {
        if (i != 0) try public.append(alloc, ',');
        try public.print(alloc, "{{\"field\":\"code\",\"term\":{d}}}", .{i});
    }
    try public.appendSlice(alloc, "]}},\"fields\":[\"name\"]}}");
    var config = try ctx.parsePublicJson(alloc, public.items, "");
    defer config.deinit();
    @constCast(&config.sources[0]).table_id = "srv:8";
    const stored = try config.canonicalJsonAlloc(alloc);
    defer alloc.free(stored);
    const format = "{{\"enrichments\":[{{\"name\":\"brief\",\"context_sources_json\":{f}}}]}}";
    const before = try std.fmt.allocPrint(alloc, format, .{std.json.fmt(old, .{})});
    defer alloc.free(before);
    const after = try std.fmt.allocPrint(alloc, format, .{std.json.fmt(stored, .{})});
    defer alloc.free(after);
    const Case = struct {
        fn run(a: Allocator, first: []const u8, next: []const u8) !void {
            const collect = CollectEnrichments{ .collect_fn = testCollect };
            var cache = Host.DeclarationCache{};
            defer if (cache.arena) |*arena| arena.deinit();
            var tables = [_]TableInfo{.{ .table_id = 9, .name = "docs", .indexes_json = first }};
            try cache.refreshLocked(std.testing.allocator, &tables, collect);
            const previous = cache.digest;
            tables[0].indexes_json = next;
            cache.refreshLocked(a, &tables, collect) catch |err| {
                try std.testing.expectEqual(previous, cache.digest);
                try std.testing.expectEqual(1, cache.inbound.get("srv:7").len);
                try cache.refreshLocked(std.testing.allocator, &tables, collect);
                try std.testing.expectEqual(1, cache.inbound.get("srv:8").len);
                return err;
            };
            try std.testing.expectEqual(0, cache.inbound.get("srv:7").len);
            try std.testing.expectEqual(1, cache.inbound.get("srv:8").len);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, Case.run, .{ before, after });
}

test "context host caches catalog declarations until the catalog changes" {
    const alloc = std.testing.allocator;
    const Fake = struct {
        docs_indexes: []const u8 = "{}",
        fn tables(ptr: *anyopaque, a: Allocator) anyerror![]const TableInfo {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const out = try a.alloc(TableInfo, 2);
            out[0] = .{ .table_id = 7, .name = "orgs", .indexes_json = "{}" };
            out[1] = .{ .table_id = 9, .name = "docs", .indexes_json = try a.dupe(u8, self.docs_indexes) };
            return out;
        }
        fn propose(_: *anyopaque, _: Allocator, _: u64, _: []const u8, _: command_mod.Command, _: ProposalOptions) anyerror!void {}
        fn isLeader(_: *anyopaque, _: u64) bool {
            return true;
        }
        fn groups(_: *anyopaque, a: Allocator, _: []const u8) anyerror![]const u64 {
            return a.dupe(u64, &.{1});
        }
        fn reads(_: *anyopaque, _: Allocator, _: SourceRequest) !SourceRead {
            unreachable;
        }
        fn parseQuery(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) anyerror!db_types.SearchRequest {
            return error.UnsupportedQueryRequest;
        }
    };
    var fake = Fake{};
    var host = Host{ .primitives = .{ .ptr = &fake, .propose_fn = Fake.propose, .is_leader_fn = Fake.isLeader, .groups_fn = Fake.groups, .group_read_fn = unexpectedGroupRead, .tables_fn = Fake.tables, .open_read_fn = Fake.reads, .collect = .{ .collect_fn = countingTestCollect }, .parse_query_fn = Fake.parseQuery } };
    defer host.deinit();
    test_collect_calls = 0;
    // No context sources anywhere: idle maintenance can skip the sweep.
    try std.testing.expect(!try host.anyContextSources(alloc, 1, std.time.ns_per_s));
    try std.testing.expect(!host.participatesInContext(7));
    const parsed_once = test_collect_calls;

    // The maintenance probe must not hold the spin lock while the remote
    // catalog is unavailable, or publish an older result over a topology read.
    const Probe = struct {
        fn unavailable(h: *Host, _: Allocator) ![]const TableInfo {
            if (!h.cache.mutex.tryLock()) return error.CatalogLocked;
            h.cache.mutex.unlock();
            return error.Timeout;
        }

        fn overlap(h: *Host, a: Allocator) ![]const TableInfo {
            if (!h.cache.mutex.tryLock()) return error.CatalogLocked;
            defer h.cache.mutex.unlock();
            try h.cache.refreshLocked(Host.cache_allocator, try Fake.tables(h.primitives.ptr, a), h.primitives.collect);
            return &.{};
        }
    };
    const expired = 1 + std.time.ns_per_s;
    try std.testing.expectError(error.Timeout, host.anyContextSourcesFrom(alloc, expired, std.time.ns_per_s, &host, Probe.unavailable));
    try std.testing.expectEqual(@as(u64, 1), host.cache.checked_at_ns);
    {
        try std.testing.expect(host.cache.mutex.tryLock());
        defer host.cache.mutex.unlock();
        try std.testing.expect(try host.anyContextSourcesFrom(alloc, expired, std.time.ns_per_s, &host, Probe.unavailable));
    }

    for (0..3) |_| {
        const out = try host.call(alloc, @backingInt(host_json.Op.topology), 1, "orgs", "");
        defer alloc.free(out);
        try std.testing.expect(std.mem.indexOf(u8, out, "\"inbound\":[]") != null);
    }
    // Unchanged catalog: no re-parse for repeated topology requests.
    try std.testing.expectEqual(parsed_once, test_collect_calls);

    // docs now reads orgs: the catalog changed, so declarations refresh.
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var tables = [_]TableInfo{
        .{ .table_id = 7, .name = "orgs", .indexes_json = "{}" },
        .{ .table_id = 9, .name = "docs", .indexes_json = "{}" },
    };
    const stored = try admitAlloc(a, &tables, .{ .collect_fn = testCollect }, "docs", "brief", try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"org":{"document":{"table":"orgs","key_from":"/org"},"fields":["name"]}}
    , .{}), null, null);
    fake.docs_indexes = try std.fmt.allocPrint(a, "{{\"enrichments\":[{{\"name\":\"brief\",\"context_sources_json\":{f}}}]}}", .{std.json.fmt(stored, .{})});
    try std.testing.expect(try host.anyContextSourcesFrom(alloc, expired, std.time.ns_per_s, &host, Probe.overlap));
    try std.testing.expect(host.cache.any_context_sources);
    try std.testing.expect(host.participatesInContext(7));
    try std.testing.expect(host.participatesInContext(9));
    try std.testing.expect(!host.participatesInContext(8));
    try std.testing.expectEqual(@as(u64, 1), host.cache.checked_at_ns);
    const out = try host.call(alloc, @backingInt(host_json.Op.topology), 1, "orgs", "");
    defer alloc.free(out);
    try std.testing.expect(test_collect_calls > parsed_once);
    try std.testing.expect(std.mem.indexOf(u8, out, "\"dependent_table_id\":\"srv:9\"") != null);
    try std.testing.expect(try host.anyContextSources(alloc, 1 + 2 * std.time.ns_per_s, std.time.ns_per_s));
    const parsed_twice = test_collect_calls;
    try std.testing.expectEqualStrings("brief", host.cache.inbound.get("srv:7")[0].name);
    const again = try host.call(alloc, @backingInt(host_json.Op.topology), 1, "orgs", "");
    defer alloc.free(again);
    try std.testing.expectEqualStrings(out, again);
    try std.testing.expectEqual(parsed_twice, test_collect_calls);
}

test "distributed admission refuses snapshot searches that need a query embedding" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const collect = CollectEnrichments{ .collect_fn = testCollect };
    var tables = [_]TableInfo{
        .{ .table_id = 7, .name = "orgs", .indexes_json = "{}" },
        .{ .table_id = 9, .name = "docs", .indexes_json = "{}" },
    };
    const Case = struct { raw: []const u8, admitted: bool };
    for ([_]Case{
        .{ .raw =
        \\{"h":{"query":{"table":"orgs","retrievers":{"lookup":{"semantic":{"text":{"$source":"/topic"}}}}},"fields":["t"]}}
        , .admitted = false },
        .{ .raw =
        \\{"h":{"query":{"table":"orgs","retrievers":{"lookup":{"semantic":{"vector":[1,0]}}}},"fields":["t"]}}
        , .admitted = true },
        .{ .raw =
        \\{"h":{"query":{"table":"orgs","semantic_search":"x","indexes":["emb"]},"fields":["t"]}}
        , .admitted = false },
        .{ .raw =
        \\{"h":{"query":{"table":"orgs","semantic_search":{"$source":"/topic"},"indexes":["emb"]},"fields":["t"]}}
        , .admitted = false },
        .{ .raw =
        \\{"h":{"query":{"table":"orgs","full_text_search":{"query":"acme"}},"fields":["t"]}}
        , .admitted = true },
    }) |case| {
        const value = try std.json.parseFromSliceLeaky(std.json.Value, a, case.raw, .{});
        if (case.admitted) {
            const stored = try admitAlloc(alloc, &tables, collect, "docs", "brief", value, null, null);
            alloc.free(stored);
        } else try std.testing.expectError(error.UnsupportedContextPredicate, admitAlloc(alloc, &tables, collect, "docs", "brief", value, null, null));
    }
}

test "graph-only snapshot members come from graph results" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const body =
        \\{"responses":[{"hits":{"hits":[{"_id":"ignored"}]},"graph_results":{
        \\ "walk":{"kind":"nodes","nodes":[{"key":"n1","depth":1},{"key":"far","table":"other","depth":1},{"key":"n2","depth":2}]},
        \\ "route":{"kind":"paths","paths":[{"nodes":[{"key":"dep"},{"key":"n3"}]}]},
        \\ "pairs":{"kind":"bindings","rows":[{"a":{"key":"n1"},"b":{"key":"n4"}}]}}}]}
    ;
    const keys = try graphResultKeysAlloc(a, body, 10);
    try std.testing.expectEqual(@as(usize, 4), keys.len);
    for ([_][]const u8{ "n1", "n2", "n3", "n4" }, keys) |want, got| try std.testing.expectEqualStrings(want, got);
    // The member bound is honored.
    try std.testing.expectEqual(@as(usize, 2), (try graphResultKeysAlloc(a, body, 2)).len);
    try std.testing.expectError(error.UnsupportedContextPredicate, graphResultKeysAlloc(a,
        \\{"responses":[{"graph_results":{"n":{"kind":"aggregates","rows":[]}}}]}
    , 10));
}

test "ranked primary source requires a physical index fence and a single field match" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const direct =
        \\{"titles":{"type":"full_text","field":"title","_index_incarnation":47}}
    ;
    const query =
        \\{"full_text_index":"titles","full_text_search":{"field":"title","match":"comet"},"limit":1}
    ;
    const Fixture = struct {
        fn check(arena_alloc: Allocator, indexes: []const u8, body: []const u8, name: []const u8) !?db_types.IndexAliasFence {
            var req: db_types.SearchRequest = .{ .full_text_queries = &.{.{ .name = "search", .index_name = name, .query = .match_all }} };
            _ = try bindRankedPrimary(arena_alloc, .{ .table_id = 42, .name = "docs", .indexes_json = indexes }, try std.json.parseFromSliceLeaky(std.json.Value, arena_alloc, body, .{}), &req) orelse return null;
            return req.index_alias_fences[0];
        }
    };
    const fence = (try Fixture.check(a, direct, query, "titles")).?;
    try std.testing.expectEqualStrings("titles", fence.name);
    try std.testing.expectEqual(@as(u64, 47), fence.incarnation);
    try std.testing.expect(try Fixture.check(a, direct, query, "other") == null);
    for ([_][]const u8{
        \\{"titles":{"type":"full_text","field":"title"}}
        ,
        \\{"titles":{"type":"full_text","field":"title","_index_incarnation":0}}
        ,
        \\{"titles":{"name":"other","type":"full_text","field":"title","_index_incarnation":47}}
        ,
        \\{"titles":{"type":"full_text","field":"title","_index_incarnation":47,"sources":[{"artifact":"brief"}]}}
        ,
        \\{"titles":{"type":"full_text","field":"title","_index_incarnation":47,"artifact_name":"brief"}}
        ,
        \\{"titles":{"type":"full_text","field":"body","_index_incarnation":47}}
        ,
    }) |catalog| try std.testing.expect(try Fixture.check(a, catalog, query, "titles") == null);
    for ([_][]const u8{
        \\{"full_text_index":"titles","full_text_search":{"field":"title","match":"comet"},"filter_query":{"reachable":{}}}
        ,
        \\{"full_text_index":"titles","full_text_search":{"field":"title","match":"comet","extra":true}}
        ,
        \\{"full_text_search":{"field":"title","match":"comet"}}
        ,
        \\{"full_text_index":"titles","full_text_search":{"field":"title","match":"comet"},"ranked_primary_table_id":7}
        ,
    }) |body| try std.testing.expect(try Fixture.check(a, direct, body, "titles") == null);
}

test "ranked primary filters bind the published index and reject indirect inputs" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const table: TableInfo = .{ .table_id = 7, .name = "docs", .primary_text_index = "active", .indexes_json =
        \\{"titles":{"type":"full_text","field":"title","_index_incarnation":47},"active":{"type":"full_text","_index_incarnation":19},"generated":{"type":"full_text","_index_incarnation":20,"sources":[{"artifact":"summary"}]}}
    };
    const query =
        \\{"full_text_index":"titles","full_text_search":{"field":"title","match":"comet"},"filter_query":{"bool":{"filter":[{"term":{"org":"one"}}],"must_not":{"field":"status","term":"deleted"}}}}
    ;
    const shape = try std.json.parseFromSliceLeaky(std.json.Value, a, query, .{});
    const base: db_types.SearchRequest = .{ .full_text_queries = &.{.{ .name = "search", .index_name = "titles", .query = .match_all }} };
    var req = base;
    try std.testing.expectEqual(@as(?u64, 7), try bindRankedPrimary(a, table, shape, &req));
    try std.testing.expectEqualStrings("active", req.primary_text_index_name.?);
    try std.testing.expectEqualDeep(@as([]const db_types.IndexAliasFence, &.{ .{ .name = "titles", .incarnation = 47 }, .{ .name = "active", .incarnation = 19 } }), req.index_alias_fences);
    // An allowed search with an unproven field still uses the primary
    // predicate index. It cannot grant access to a downstream consumer.
    const unproven = try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"full_text_index":"titles","full_text_search":{"field":"title","match":"comet"},"filter_query":{"term":{"org-id":"one"}}}
    , .{});
    var guarded = base;
    try std.testing.expect(try bindRankedPrimary(a, table, unproven, &guarded) == null);
    try std.testing.expectEqualStrings("active", guarded.primary_text_index_name.?);
    try std.testing.expectEqualDeep(req.index_alias_fences, guarded.index_alias_fences);
    for ([_]?[]const u8{ null, "missing", "generated", "titles" }) |index| {
        var altered = table;
        altered.primary_text_index = index;
        req = base;
        try std.testing.expect(try bindRankedPrimary(a, altered, shape, &req) == null);
        try std.testing.expect(req.primary_text_index_name == null and req.index_alias_fences.len == 0);
    }
    req = base;
    req.primary_text_index_name = "previous";
    try std.testing.expect(try bindRankedPrimary(a, table, shape, &req) == null);
    try std.testing.expectEqualStrings("previous", req.primary_text_index_name.?);
    for ([_][]const u8{
        \\{"term":{"_artifacts.secret":"private"}}
        ,
        \\{"conjuncts":[{"term":{"org":"one"}},{"similar":{"index":"vectors"}}]}
        ,
        \\{"bool":{"filter":[{"term":{"org":"one"}}],"should":[{"reachable":{"index":"links"}}]}}
        ,
        \\{"term":{"org":"one"},"future_op":true}
        ,
        \\{"term":{"org":{"field":"foreign"}}}
        ,
        \\{"bool":{"must":[]}}
        ,
    }) |raw| try std.testing.expect(!primaryPredicate(try std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{}), 0));
}

test "ranked primary source identity survives empty hits without claiming row coverage" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]?u64{ null, 42 }) |id| {
        const encoded = try hitsPageAlloc(a, a,
            \\{"responses":[{"hits":{"hits":[]}}],"ranked_primary_table_id":77}
        , .{ .primary = id });
        const page = try std.json.parseFromSliceLeaky(host_json.WirePage, a, encoded, .{});
        try std.testing.expectEqual(id, page.ranked_primary_table_id);
        try std.testing.expectEqual(@as(usize, 0), page.rows.len);
    }
}

test "ranked primary source requires negotiated evidence for the exact corpus" {
    const resolution = local.storage_db_enrichment_context_resolution;
    const Fixture = struct {
        fn ready(_: *anyopaque, _: Allocator) anyerror!bool {
            return true;
        }
        fn legacy(_: *anyopaque, _: Allocator) anyerror!bool {
            return false;
        }
        fn unused(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8, _: []const []const u8) anyerror!resolution.CapturedArtifactInputs {
            return error.TestUnexpectedResult;
        }
        fn generated(_: *anyopaque, a: Allocator, _: []const u8, _: []const u8, _: u32) anyerror!resolution.Page {
            return .{ .rows = try a.alloc(resolution.Row, 0), .exhausted = true, .ranked_producer_audience = .{ .corpus = 42, .sources = try a.dupe(u64, &.{17}) } };
        }
        fn request(_: *anyopaque, a: Allocator, table: []const u8, _: []const u8, _: u32) anyerror!resolution.Page {
            return .{ .rows = try a.alloc(resolution.Row, 0), .exhausted = true, .ranked_primary_table_id = if (std.mem.eql(u8, table, "srv:17")) 17 else 42 };
        }
    };
    const a = std.testing.allocator;
    var tables = resolution.MemoryTables{ .alloc = a };
    defer tables.deinit();
    var config = try ctx.parsePublicJson(a,
        \\{"ranked":{"query":{"table":"orgs","full_text_index":"titles","full_text_search":{"field":"title","match":"comet"},"limit":1},"fields":["title"]}}
    , "");
    defer config.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const document = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), "{}", .{});
    var reader = tables.reader("srv:11");
    reader.request_fn = Fixture.request;
    reader.artifact_inputs_fn = Fixture.unused;
    for ([_][]const u8{ "srv:42", "srv:43" }) |target| {
        @constCast(&config.sources[0]).table_id = target;
        var bindings = try ctx.bindForKeyAlloc(a, &config, "dep", document);
        defer bindings.deinit();
        reader.artifact_inputs_ready_fn = Fixture.legacy;
        var old = try resolution.resolveAlloc(a, reader, &bindings, .{});
        defer old.deinit(a);
        try std.testing.expectEqual(@as(usize, 0), old.inherited_source_table_ids.len);
        reader.artifact_inputs_ready_fn = Fixture.ready;
        var current = try resolution.resolveAlloc(a, reader, &bindings, .{});
        defer current.deinit(a);
        const matches = std.mem.eql(u8, target, "srv:42");
        try std.testing.expectEqual(matches, current.inherited_audience_complete);
        try std.testing.expectEqual(@as(usize, @intFromBool(matches)), current.inherited_source_table_ids.len);
        if (matches) try std.testing.expectEqualStrings(target, current.inherited_source_table_ids[0]);
        try std.testing.expect(!current.queries[0].complete);
        try std.testing.expectEqual(@as(usize, 0), current.inherited_rows.len);
        try std.testing.expectEqual(matches, !std.mem.eql(u8, &old.rendered.fingerprint, &current.rendered.fingerprint));
    }

    reader.request_fn = Fixture.generated;
    for ([_][]const u8{ "srv:42", "srv:43" }) |target| {
        @constCast(&config.sources[0]).table_id = target;
        var bindings = try ctx.bindForKeyAlloc(a, &config, "dep", document);
        defer bindings.deinit();
        reader.artifact_inputs_ready_fn = Fixture.legacy;
        var old = try resolution.resolveAlloc(a, reader, &bindings, .{});
        defer old.deinit(a);
        try std.testing.expectEqual(@as(usize, 0), old.inherited_source_table_ids.len);
        reader.artifact_inputs_ready_fn = Fixture.ready;
        if (std.mem.eql(u8, target, "srv:43")) {
            try std.testing.expectError(error.InvalidDependencyState, resolution.resolveAlloc(a, reader, &bindings, .{}));
            continue;
        }
        var current = try resolution.resolveAlloc(a, reader, &bindings, .{});
        defer current.deinit(a);
        try std.testing.expect(current.inherited_audience_complete);
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "srv:17", "srv:42" }), current.inherited_source_table_ids);
        try std.testing.expectEqual(@as(usize, 0), current.inherited_rows.len);
        try std.testing.expect(!current.queries[0].complete);
    }
    reader.request_fn = Fixture.request;

    var pair = try ctx.parsePublicJson(a,
        \\{"first":{"query":{"table":"one","full_text_index":"titles","full_text_search":{"field":"title","match":"comet"},"limit":1},"fields":["title"]},"second":{"query":{"table":"two","full_text_index":"titles","full_text_search":{"field":"title","match":"moon"},"limit":1},"fields":["title"]}}
    , "");
    defer pair.deinit();
    for ([_][2][]const u8{ .{ "srv:42", "srv:17" }, .{ "srv:17", "srv:43" }, .{ "srv:43", "srv:17" }, .{ "srv:42", "srv:42" } }, 0..) |ids, i| {
        for (pair.sources, ids) |*source, id| @constCast(source).table_id = id;
        var bindings = try ctx.bindForKeyAlloc(a, &pair, "dep", document);
        defer bindings.deinit();
        var result = try resolution.resolveAlloc(a, reader, &bindings, .{});
        defer result.deinit(a);
        const expected: []const []const u8 = switch (i) {
            0 => &.{ "srv:17", "srv:42" },
            3 => &.{"srv:42"},
            else => &.{},
        };
        try std.testing.expectEqualDeep(expected, result.inherited_source_table_ids);
        try std.testing.expectEqual(expected.len != 0, result.inherited_audience_complete);
        try std.testing.expectEqual(@as(usize, 0), result.inherited_rows.len);
        for (result.queries) |q| try std.testing.expect(!q.complete);
    }

    var mixed = try ctx.parsePublicJson(a,
        \\{"reference":{"document":{"table":"ref","key_from":"/id"},"fields":["title"]},"ranked":{"query":{"table":"one","full_text_index":"titles","full_text_search":{"field":"title","match":"comet"},"limit":1},"fields":["title"]}}
    , "");
    defer mixed.deinit();
    const with_key = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), "{\"id\":\"missing\"}", .{});
    for ([_][]const u8{ "srv:42", "srv:43" }) |target| {
        for (mixed.sources) |*source| @constCast(source).table_id = if (source.kind == .document) "srv:17" else target;
        var bindings = try ctx.bindForKeyAlloc(a, &mixed, "dep", with_key);
        defer bindings.deinit();
        var result = try resolution.resolveAlloc(a, reader, &bindings, .{});
        defer result.deinit(a);
        const matches = std.mem.eql(u8, target, "srv:42");
        try std.testing.expectEqual(matches, result.inherited_audience_complete);
        try std.testing.expectEqual(@as(usize, @intFromBool(matches)), result.inherited_source_table_ids.len);
        try std.testing.expectEqualStrings("srv:17", result.absent[0].table_id);
        try std.testing.expect(!result.queries[0].complete);
    }

    var graph = try ctx.parsePublicJson(a,
        \\{"walk":{"query":{"table":"refs","graph_queries":{"links":{"index":"refs","traverse":{"max_depth":2}}}},"fields":["title"]},"ranked":{"query":{"table":"one","full_text_index":"titles","full_text_search":{"field":"title","match":"comet"},"limit":1},"fields":["title"]}}
    , "");
    defer graph.deinit();
    for (graph.sources) |*source| @constCast(source).table_id = if (source.kind == .graph) "srv:17" else "srv:42";
    for (0..3) |mode| {
        if (mode == 1) {
            try tables.put("edges:refs", "dep|cites|second", "{}");
            try tables.put("edges:refs", "second|cites|last", "{}");
            try tables.put("srv:17", "last", "{\"title\":\"moon\"}");
        }
        if (mode == 2) {
            for (graph.sources) |*source| {
                if (source.kind == .graph) @constCast(source).graph.include_generated = true;
            }
        }
        var bindings = try ctx.bindForKeyAlloc(a, &graph, "dep", document);
        defer bindings.deinit();
        var result = try resolution.resolveAlloc(a, reader, &bindings, .{});
        defer result.deinit(a);
        try std.testing.expectEqual(mode != 2, result.inherited_audience_complete);
        try std.testing.expectEqual(@as(usize, 0), result.inherited_rows.len);
        if (mode != 2) {
            try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "srv:17", "srv:42" }), result.inherited_source_table_ids);
            if (mode == 1) try std.testing.expect(std.mem.indexOf(u8, result.rendered.json, "moon") != null);
        } else {
            try std.testing.expectEqualStrings(local.storage_db_enrichment_context_dependency_store.incomplete_inherited_audience, result.inherited_source_table_ids[0]);
        }
    }
}

test "ranked primary and captured artifact audiences activate together and remain inseparable" {
    const resolution = local.storage_db_enrichment_context_resolution;
    const Fixture = struct {
        active: bool = true,
        probes: usize = 0,
        qualified: bool = true,
        scope: []const []const u8 = &.{"srv:17"},
        corpus: ?u64 = 42,

        fn get(ptr: *anyopaque) *@This() {
            return @ptrCast(@alignCast(ptr));
        }
        fn ready(ptr: *anyopaque, _: Allocator) anyerror!bool {
            const self = get(ptr);
            self.probes += 1;
            return self.active;
        }
        fn capture(ptr: *anyopaque, _: Allocator, _: []const u8, _: []const u8, _: []const []const u8) anyerror!resolution.CapturedArtifactInputs {
            const self = get(ptr);
            if (!self.active) return error.TestUnexpectedResult;
            return .{ .values_json = "{\"brief\":\"same\"}", .inherited_source_table_ids = self.scope, .complete = self.qualified };
        }
        fn legacy(_: *anyopaque, a: Allocator, _: []const u8, _: []const u8, _: []const []const u8) anyerror![]u8 {
            return a.dupe(u8, "{\"brief\":\"same\"}");
        }
        fn request(ptr: *anyopaque, a: Allocator, _: []const u8, _: []const u8, _: u32) anyerror!resolution.Page {
            const rows = try a.alloc(resolution.Row, 1);
            errdefer a.free(rows);
            const key = try a.dupe(u8, "hit");
            errdefer a.free(key);
            rows[0] = .{ .key = key, .value = try a.dupe(u8, "{}") };
            return .{ .rows = rows, .exhausted = true, .ranked_primary_table_id = get(ptr).corpus };
        }
    };
    const a = std.testing.allocator;
    var fixture: Fixture = .{};
    var tables = resolution.MemoryTables{ .alloc = a };
    defer tables.deinit();
    var reader = tables.reader("srv:11");
    reader.ptr = &fixture;
    reader.frontier_fn = null;
    reader.request_fn = Fixture.request;
    reader.artifact_inputs_fn = Fixture.capture;
    reader.artifacts_fn = Fixture.legacy;
    reader.artifact_inputs_ready_fn = Fixture.ready;
    var config = try ctx.parsePublicJson(a,
        \\{"ranked":{"query":{"table":"one","full_text_index":"titles","full_text_search":{"field":"title","match":"comet"},"limit":1},"fields":["_artifacts.brief"]}}
    , "");
    defer config.deinit();
    @constCast(&config.sources[0]).table_id = "srv:42";
    var bindings = try ctx.bindForKeyAlloc(a, &config, "dep", .{ .object = .empty });
    defer bindings.deinit();
    var first = try resolution.resolveAlloc(a, reader, &bindings, .{});
    defer first.deinit(a);
    try std.testing.expectEqual(@as(usize, 1), fixture.probes);
    try std.testing.expect(first.inherited_audience_complete);
    try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "srv:17", "srv:42" }), first.inherited_source_table_ids);
    try std.testing.expectEqual(@as(usize, 0), first.inherited_rows.len);
    try std.testing.expect(!first.queries[0].complete);
    for (0..4) |i| {
        fixture = switch (i) {
            0 => .{ .active = false },
            1 => .{ .corpus = null },
            2 => .{ .qualified = false },
            else => .{ .scope = &.{"srv:18"} },
        };
        var next = try resolution.resolveAlloc(a, reader, &bindings, .{});
        defer next.deinit(a);
        try std.testing.expectEqual(@as(usize, 1), fixture.probes);
        try std.testing.expectEqualStrings(first.rendered.json, next.rendered.json);
        try std.testing.expect(!std.mem.eql(u8, &first.rendered.fingerprint, &next.rendered.fingerprint));
        try std.testing.expectEqual(i == 3, next.inherited_audience_complete);
        const ids = next.inherited_source_table_ids;
        if (i == 0) {
            try std.testing.expectEqual(@as(usize, 0), ids.len);
        } else if (i != 3) {
            try std.testing.expectEqualStrings("srv:17", ids[0]);
            try std.testing.expectEqualStrings(local.storage_db_enrichment_context_dependency_store.incomplete_inherited_audience, ids[ids.len - 1]);
        }
    }
}

test "ranked private worker admits every selected producer before dispatch" {
    const Probe = struct {
        notes: TableInfo = .{ .table_id = 42, .name = "notes", .indexes_json = "{}" },
        calls: usize = 0,

        fn get(ptr: *anyopaque) *@This() {
            return @ptrCast(@alignCast(ptr));
        }
        fn tables(ptr: *anyopaque, a: Allocator) ![]const TableInfo {
            return a.dupe(TableInfo, &.{ get(ptr).notes, .{ .table_id = 17, .name = "inputs", .indexes_json = "{}" } });
        }
        fn open(ptr: *anyopaque, _: Allocator, request: SourceRequest) !SourceRead {
            try std.testing.expect(request.query_definition == .indexes);
            return .{
                .ptr = ptr,
                .table = get(ptr).notes,
                .owner_table_id = if (request.source_table_id == null) 42 else 7,
                .reads = .{ .ptr = ptr, .vtable = &.{ .lookup = undefined, .query = query, .scan = undefined } },
                .budget = .{ .cancellation = request.cancellation },
                .validate_fn = verify,
                .close_fn = close,
            };
        }
        fn verify(_: *anyopaque) !void {}
        fn close(_: *anyopaque) void {}
        fn parse(_: *anyopaque, a: Allocator, name: []const u8, body: []const u8) !db_types.SearchRequest {
            return (try local.api_query_contract.parseQueryRequest(a, null, name, body)).req;
        }
        fn query(ptr: *anyopaque, a: Allocator, _: []const u8, req: db_types.SearchRequest, _: local.storage_read_consistency.ReadConsistency) !?local.api_query_response.QueryResponse {
            get(ptr).calls += 1;
            const name = req.full_text_queries[0].index_name;
            if (std.mem.eql(u8, name, "ordinary")) {
                try std.testing.expect(req.recorded_context_audience == null);
            } else {
                try std.testing.expectEqualStrings("notes_text", name);
                try std.testing.expectEqual(1, req.index_alias_fences.len);
                try std.testing.expectEqualStrings(name, req.index_alias_fences[0].name);
                try std.testing.expectEqual(21, req.index_alias_fences[0].incarnation);
                const audience = req.recorded_context_audience orelse return error.TestUnexpectedResult;
                try audience.validate();
                try std.testing.expectEqualDeep(@as([]const []const u8, &.{"note"}), audience.artifacts);
                try std.testing.expectEqualDeep(@as([]const []const u8, &.{"covered:v1:srv:17"}), audience.allowed_source_ids);
            }
            return .{ .json = try a.dupe(u8, "{}") };
        }
        fn search(host: *Host, a: Allocator, index: []const u8, own: bool, broad: bool) !void {
            const request = try std.json.Stringify.valueAlloc(a, .{
                .full_text_index = index,
                .full_text_search = .{ .field = "statement", .match = "moon" },
                .limit = 1,
                .offset = if (broad) @as(?u32, 1) else null,
            }, .{ .emit_null_optional_fields = false });
            const table: []const u8 = if (own) "" else "srv:42";
            const input = try std.json.Stringify.valueAlloc(a, .{ .table = table, .request = request, .k = 1 }, .{});
            const page = try host.call(std.testing.allocator, @backingInt(host_json.Op.request), 71, if (own) "notes" else "outputs", input);
            defer std.testing.allocator.free(page);
            const result = try std.json.parseFromSliceLeaky(host_json.WirePage, a, page, .{});
            if (broad or own or std.mem.eql(u8, index, "live")) {
                try std.testing.expect(result.ranked_primary_table_id == null and result.ranked_producer_audience == null);
            } else if (std.mem.eql(u8, index, "ordinary")) {
                try std.testing.expectEqual(42, result.ranked_primary_table_id.?);
            } else {
                const proof = result.ranked_producer_audience orelse return error.TestUnexpectedResult;
                try std.testing.expectEqual(42, proof.corpus);
                try std.testing.expectEqualSlices(u64, &.{17}, proof.sources);
            }
        }
        fn configure(self: *@This(), a: Allocator, source: []const u8) !void {
            const config = try admitAlloc(a, try tables(self, a), .{ .collect_fn = testCollect }, "notes", "note", try std.json.parseFromSliceLeaky(std.json.Value, a, source, .{}), null, null);
            const note = .{ .artifact = "note", .field = "statement" };
            self.notes.indexes_json = try std.json.Stringify.valueAlloc(a, .{
                ._index_aliases = .{ .live = .{ .index = "notes_text" } },
                .notes_text = .{ .type = "full_text", ._index_incarnation = 21, .sources = &.{note} },
                .ordinary = .{ .type = "full_text", ._index_incarnation = 22, .field = "statement" },
                .both = .{ .type = "full_text", ._index_incarnation = 23, .sources = .{ .{ .artifact = "other", .field = "statement" }, note } },
                .derived = .{ .type = "full_text", ._index_incarnation = 24, .artifact_name = "child" },
                .enrichments = .{
                    .{ .name = "other", .kind = "asset", .field = "body" },
                    .{ .name = "note", .kind = "asset", .field = "body", .context_sources_json = config },
                    .{ .name = "child", .kind = "asset", .field = "body", .source_artifact_name = "note" },
                },
            }, .{});
        }
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var probe: Probe = .{};
    var host = Host{ .primitives = undefined };
    host.primitives.ptr = &probe;
    host.primitives.open_read_fn = Probe.open;
    host.primitives.parse_query_fn = Probe.parse;
    host.primitives.tables_fn = Probe.tables;
    host.primitives.collect = .{ .collect_fn = testCollect };
    for ([_][]const u8{
        \\{"s":{"query":{"table":"inputs","sql":{"statement":"SELECT _id FROM inputs"}},"fields":["title"]}}
        ,
        \\{"s":{"query":{"table":"inputs","cypher":{"graph":"social","query":"MATCH (n) RETURN n"}},"fields":["title"]}}
        ,
    }) |statement| {
        try probe.configure(a, statement);
        for ([_][]const u8{ "live", "both", "derived" }) |index|
            try std.testing.expectError(error.Forbidden, Probe.search(&host, a, index, false, false));
        try std.testing.expectError(error.Forbidden, Probe.search(&host, a, "notes_text", true, false));
        try std.testing.expectError(error.Forbidden, Probe.search(&host, a, "notes_text", false, true));
    }
    try std.testing.expectEqual(0, probe.calls);
    try Probe.search(&host, a, "ordinary", false, false);
    try probe.configure(a,
        \\{"s":{"document":{"table":"inputs","key_from":"/id"},"fields":["title"]}}
    );
    try Probe.search(&host, a, "live", false, false);
    try Probe.search(&host, a, "notes_text", false, true);
    try Probe.search(&host, a, "notes_text", true, false);
    try Probe.search(&host, a, "notes_text", false, false);
    try std.testing.expectEqual(5, probe.calls);
}

test "ranked generated source requires covered graph history and independent statement permission" {
    const store = local.storage_db_enrichment_context_dependency_store;
    const Fixture = struct {
        fn bind(a: Allocator, declaration: []const u8, expected_source: u64) !db_types.RecordedContextAudience {
            const collect = CollectEnrichments{ .collect_fn = testCollect };
            const tables = [_]TableInfo{
                .{ .table_id = 42, .name = "notes", .indexes_json = "{}" },
                .{ .table_id = 17, .name = "inputs", .indexes_json = "{}" },
            };
            const sources = try admitAlloc(a, &tables, collect, "notes", "note", try std.json.parseFromSliceLeaky(std.json.Value, a, declaration, .{}), null, null);
            var table = tables[0];
            table.indexes_json = try std.json.Stringify.valueAlloc(a, .{
                .lookup = .{ .type = "full_text", ._index_incarnation = 21, .sources = &.{.{ .artifact = "note", .field = "statement" }} },
                .enrichments = &.{.{ .name = "note", .context_sources_json = sources }},
            }, .{});
            const query = try std.json.parseFromSliceLeaky(std.json.Value, a,
                \\{"full_text_index":"lookup","full_text_search":{"field":"statement","match":"moon"},"limit":1}
            , .{});
            var req: db_types.SearchRequest = .{ .full_text_queries = &.{.{ .name = "search", .index_name = "lookup", .query = .match_all }} };
            const proof = (try bindRankedText(a, table, query, &req, collect)) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(@as(u64, 42), proof.producer.?.corpus);
            try std.testing.expectEqualSlices(u64, &.{expected_source}, proof.producer.?.sources);
            return req.recorded_context_audience.?;
        }

        fn check(a: Allocator, scope: db_types.RecordedContextAudience, recorded: []const []const u8) !void {
            var db = store.MemoryStore{ .alloc = a };
            defer db.deinit();
            var plan = store.Plan.init(a);
            defer plan.deinit();
            const prefix = try store.publicationAudiencePrefixAlloc(a, "note");
            for (recorded) |id| try plan.put(try std.mem.concat(a, u8, &.{ prefix, id }), "");
            try db.apply(&plan);
            try store.requirePublicationAudience(a, db.reader(), scope.artifacts, scope.allowed_source_ids);
        }
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const scope = try Fixture.bind(a,
        \\{"walk":{"query":{"table":"inputs","graph_queries":{"walk":{"index":"links","traverse":{"start":{"keys":[{"$source":"/start"}]},"edge_types":["cites"],"max_depth":2}}}},"fields":["title"]}}
    , 17);
    try scope.validate();
    const covered = try store.coveredPublicationIdentityAlloc(a, "srv:17");
    try Fixture.check(a, scope, &.{covered});
    try std.testing.expectError(error.Forbidden, Fixture.check(a, scope, &.{"srv:17"}));
    const sql = try (store.StatementAudience{ .source_id = 17, .sql_table_id = 17 }).encode(a);
    const graph = try (store.StatementAudience{ .source_id = 17, .graph = .{
        .name = "social",
        .graph_id = 1,
        .graph_revision = 2,
        .binding_digest = @splat(3),
        .sources = &.{17},
    } }).encode(a);
    for ([_][]const u8{ "srv:17", "covered:v1:srv:9", sql, graph }) |extra|
        try std.testing.expectError(error.Forbidden, Fixture.check(a, scope, &.{ covered, extra }));
    for ([_][]const u8{
        \\{"s":{"query":{"table":"inputs","sql":{"statement":"SELECT _id FROM inputs"}},"fields":["title"]}}
        ,
        \\{"s":{"query":{"table":"inputs","cypher":{"graph":"social","query":"MATCH (n) RETURN n"}},"fields":["title"]}}
        ,
    }) |declaration| try std.testing.expectError(error.Forbidden, Fixture.bind(a, declaration, 17));
    const own = try Fixture.bind(a,
        \\{"local":{"document":{"key_from":"/start"},"fields":["title"]}}
    , 42);
    try own.validate();
    try Fixture.check(a, own, &.{ "covered:v1:", "covered:v1:srv:42" });
    try std.testing.expectError(error.Forbidden, Fixture.check(a, own, &.{""}));
    try std.testing.expectError(error.Forbidden, Fixture.check(a, own, &.{covered}));
    try std.testing.expectError(error.Forbidden, Fixture.check(a, scope, &.{"covered:v1:"}));
}

test "ranked generated source pins every producer and ignores response claims" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const collect = CollectEnrichments{ .collect_fn = testCollect };
    const tables = [_]TableInfo{
        .{ .table_id = 42, .name = "docs", .indexes_json = "{}" },
        .{ .table_id = 17, .name = "refs", .indexes_json = "{}" },
        .{ .table_id = 9, .name = "more", .indexes_json = "{}" },
    };
    const sources = try admitAlloc(a, &tables, collect, "docs", "note", try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"x":{"document":{"table":"more","key_from":"/other"},"fields":["title"]},"y":{"document":{"table":"refs","key_from":"/ref"},"fields":["title"]}}
    , .{}), null, null);
    const shape = try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"full_text_index":"notes","full_text_search":{"field":"statement","match":"moon"}}
    , .{});
    const base: db_types.SearchRequest = .{ .full_text_queries = &.{.{ .name = "search", .index_name = "notes", .query = .match_all }} };
    for ([_][]const u8{
        \\[{"artifact":"note","field":"statement"}]
        ,
        \\[{"artifact":"note","field":"statement"},{"artifact":"missing","field":"statement"}]
        ,
        \\[{"artifact":"note","field":"other"}]
        ,
        \\[{"artifact":"note","field":"statement","extra":true}]
        ,
    }, 0..) |inputs, i| {
        var owner = tables[0];
        owner.indexes_json = try std.fmt.allocPrint(a, "{{\"notes\":{{\"type\":\"full_text\",\"_index_incarnation\":21,\"sources\":{s}}},\"enrichments\":[{{\"name\":\"note\",\"context_sources_json\":{f}}}]}}", .{ inputs, std.json.fmt(sources, .{}) });
        var req = base;
        const proof = try bindRankedText(a, owner, shape, &req, collect);
        if (i != 0) {
            try std.testing.expect(proof == null);
            try std.testing.expect(req.recorded_context_audience == null and req.index_alias_fences.len == 0);
            continue;
        }
        try std.testing.expect(proof.?.primary == null);
        try std.testing.expectEqual(@as(u64, 21), req.index_alias_fences[0].incarnation);
        const scope = req.recorded_context_audience.?;
        try scope.validate();
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{"note"}), scope.artifacts);
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "covered:v1:srv:17", "covered:v1:srv:9" }), scope.allowed_source_ids);
        const encoded = try hitsPageAlloc(a, a,
            \\{"responses":[{"hits":{"hits":[]}}],"ranked_producer_audience":{"corpus":99,"sources":[80]}}
        , proof.?);
        const page = try std.json.parseFromSliceLeaky(host_json.WirePage, a, encoded, .{});
        try std.testing.expect(page.ranked_primary_table_id == null);
        try std.testing.expectEqual(@as(u64, 42), page.ranked_producer_audience.?.corpus);
        const ids = page.ranked_producer_audience.?.sources;
        try std.testing.expectEqual(@as(usize, 2), ids.len);
        for ([_]u64{ 17, 9 }) |id| try std.testing.expect(std.mem.indexOfScalar(u64, ids, id) != null);
    }

    // These inputs can depend on producers outside the declared table.
    for ([_][]const u8{
        \\{"walk":{"query":{"table":"refs","graph_queries":{"links":{"index":"refs","traverse":{"include_generated":true}}}},"fields":["title"]}}
        ,
        \\{"ranked":{"query":{"table":"refs","full_text_index":"titles","full_text_search":{"field":"title","match":"moon"},"limit":1},"fields":["title"]}}
        ,
        \\{"doc":{"document":{"table":"refs","key_from":"/ref"},"fields":["_artifacts.summary"]}}
        ,
    }) |raw| {
        const indirect = try admitAlloc(a, &tables, collect, "docs", "note", try std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{}), null, null);
        var owner = tables[0];
        owner.indexes_json = try std.fmt.allocPrint(a,
            \\{{"notes":{{"type":"full_text","_index_incarnation":21,"sources":[{{"artifact":"note","field":"statement"}}]}},"enrichments":[{{"name":"note","context_sources_json":{f}}}]}}
        , .{std.json.fmt(indirect, .{})});
        var req = base;
        try std.testing.expect(try bindRankedText(a, owner, shape, &req, collect) == null);
        try std.testing.expect(req.recorded_context_audience == null and req.index_alias_fences.len == 0);
    }
}

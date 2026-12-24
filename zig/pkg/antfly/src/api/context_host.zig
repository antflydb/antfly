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
    std.mem.sort(notices.DeclaredConfig, wire, {}, struct {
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

/// Server primitives the host is built on.
pub const Primitives = struct {
    ptr: *anyopaque,
    /// Propose `command` to `group_id` of `table_name`; returns once applied
    /// on this replica (the leader). Cross-group deliveries can forward.
    propose_fn: *const fn (ptr: *anyopaque, alloc: Allocator, group_id: u64, table_name: []const u8, command: command_mod.Command, options: ProposalOptions) anyerror!void,
    is_leader_fn: *const fn (ptr: *anyopaque, group_id: u64) bool,
    begin_work_fn: ?*const fn (*anyopaque, Allocator, u64) anyerror![]u8 = null,
    propose_work_fn: ?*const fn (*anyopaque, Allocator, u64, []const u8, []const u8, command_mod.Command) anyerror!void = null,
    /// Every group of a table.
    groups_fn: *const fn (ptr: *anyopaque, alloc: Allocator, table_name: []const u8) anyerror![]const u64,
    /// The group owning `key` in `table_name`.
    group_for_key_fn: *const fn (ptr: *anyopaque, alloc: Allocator, table_name: []const u8, key: []const u8) anyerror!u64,
    /// The catalog (allocated in `a`).
    tables_fn: *const fn (ptr: *anyopaque, a: Allocator) anyerror![]const TableInfo,
    reads_fn: *const fn (ptr: *anyopaque) table_reads.TableReadSource,
    collect: CollectEnrichments,
    /// Parses a public QueryRequest body for routed execution.
    parse_query_fn: *const fn (ptr: *anyopaque, alloc: Allocator, table_name: []const u8, body: []const u8) anyerror!db_types.SearchRequest,
    /// Runs a bound Cypher or SQL context request for the dependent table
    /// `owner_table_id` as its sealed principal; returns the graph query or
    /// `/sql` result JSON.
    statement_fn: ?*const fn (ptr: *anyopaque, alloc: Allocator, owner_table_id: u64, request: []const u8) anyerror![]u8 = null,
};

pub const max_scan_rows: u32 = 100_000;
/// Notices one inbox command may carry.
const max_inbox_notices = command_mod.max_inbox_notices;

pub const Host = struct {
    primitives: Primitives,
    cache: DeclarationCache = .{},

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
            if (self.arena) |*old| old.deinit();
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
        self.cache.valid = false;
        self.cache.mutex.unlock();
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
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const a = arena.allocator();
        const p = self.primitives;
        switch (op) {
            .propose => {
                const command = try std.json.parseFromSliceLeaky(command_mod.Command, a, request, .{ .allocate = .alloc_always });
                try p.propose_fn(p.ptr, alloc, group_id, table_name, command, .{ .owner_cancellation = cancellation });
                return alloc.dupe(u8, "");
            },
            .is_leader => return alloc.dupe(u8, if (p.is_leader_fn(p.ptr, group_id)) "1" else "0"),
            .begin_work => {
                const begin = p.begin_work_fn orelse return error.ContextDependencyNotOwner;
                return begin(p.ptr, alloc, group_id);
            },
            .propose_work => {
                const submit = p.propose_work_fn orelse return error.ContextDependencyNotOwner;
                const body = try std.json.parseFromSliceLeaky(struct { scope: []const u8, command: command_mod.Command }, a, request, .{ .allocate = .alloc_always });
                try submit(p.ptr, alloc, group_id, table_name, body.scope, body.command);
                return alloc.dupe(u8, "");
            },
            .deliver => {
                // One call carries a batch of notices for one dependent table
                // (`notices`, at most one inbox command's worth) or a single
                // `notice`.
                const body = try std.json.parseFromSliceLeaky(struct { dependent: []const u8, notice: []const u8 = "", notices: []const []const u8 = &.{} }, a, request, .{ .allocate = .alloc_always });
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
                const body = try std.json.parseFromSliceLeaky(struct { table: []const u8, key: []const u8 }, a, request, .{ .allocate = .alloc_always });
                const name = try self.tableName(a, body.table, table_name);
                var response = (try p.reads_fn(p.ptr).lookup(alloc, name, body.key, .{}, .read_index)) orelse
                    return std.json.Stringify.valueAlloc(alloc, .{ .value = @as(?[]const u8, null) }, .{});
                defer response.deinit(alloc);
                return std.json.Stringify.valueAlloc(alloc, .{ .value = @as(?[]const u8, response.json) }, .{});
            },
            .query => {
                // Offset continuation without a cursor (rare: resolution pages
                // sequentially and the storage reader resumes by key).
                const body = try std.json.parseFromSliceLeaky(struct { table: []const u8, envelope: []const u8, offset: u32, limit: u32 }, a, request, .{ .allocate = .alloc_always });
                const name = try self.tableName(a, body.table, table_name);
                // Past the scan bound the page cannot be proven complete:
                // fail explicitly rather than report a truncated membership.
                const want = @as(u64, body.offset) + body.limit + 1;
                if (want > max_scan_rows) return error.ContextBudgetExceeded;
                const keys = try scanKeys(p, alloc, a, name, try scanFilter(a, body.envelope), "", @intCast(want));
                const start = @min(keys.len, body.offset);
                const end = @min(keys.len, @as(usize, body.offset) + body.limit);
                const rows = try hydrateRows(p, alloc, a, name, keys[start..end]);
                return host_json.encodePageAlloc(alloc, rows, keys.len <= end);
            },
            .scan => {
                const body = try std.json.parseFromSliceLeaky(struct { table: []const u8, envelope: []const u8, after: []const u8, limit: u32 }, a, request, .{ .allocate = .alloc_always });
                const name = try self.tableName(a, body.table, table_name);
                const limit = @min(body.limit, max_scan_rows);
                const keys = try scanKeys(p, alloc, a, name, try scanFilter(a, body.envelope), body.after, limit + 1);
                const page = keys[0..@min(keys.len, limit)];
                const rows = try hydrateRows(p, alloc, a, name, page);
                return host_json.encodePageAlloc(alloc, rows, keys.len <= limit);
            },
            .edges => {
                const body = try std.json.parseFromSliceLeaky(struct { table: []const u8, graph_index: []const u8, node: []const u8, edge_types: []const []const u8 = &.{}, direction: []const u8 = "out", limit: u32 = 0, include_generated: bool = false }, a, request, .{ .allocate = .alloc_always });
                const name = try self.tableName(a, body.table, table_name);
                const read = try std.json.Stringify.valueAlloc(a, .{ .mode = "context_read", .context = .{ .op = "edges", .key = body.node, .graph_index = body.graph_index, .edge_types = body.edge_types, .direction = body.direction, .limit = body.limit, .include_generated = body.include_generated } }, .{});
                return self.groupRead(alloc, a, name, body.node, read);
            },
            .artifacts => {
                const body = try std.json.parseFromSliceLeaky(struct { table: []const u8, key: []const u8, names: []const []const u8 }, a, request, .{ .allocate = .alloc_always });
                const name = try self.tableName(a, body.table, table_name);
                const read = try std.json.Stringify.valueAlloc(a, .{ .mode = "context_read", .context = .{ .op = "artifacts", .key = body.key, .names = body.names } }, .{});
                return self.groupRead(alloc, a, name, body.key, read);
            },
            .request => {
                const body = try std.json.parseFromSliceLeaky(struct { table: []const u8, request: []const u8, k: u32 }, a, request, .{ .allocate = .alloc_always });
                const name = try self.tableName(a, body.table, table_name);
                // A Cypher source's members are the source table's nodes the
                // statement returns; a SQL source's are the rows its `_id`
                // column names. Both hydrate like graph results.
                const shape = try ctx.boundRequestShape(alloc, body.request);
                if (shape.cypher or shape.sql) {
                    const statement_fn = p.statement_fn orelse return error.ContextSearchUnavailable;
                    const owner = findByName(try p.tables_fn(p.ptr, a), table_name) orelse return error.ContextSourceTableUnavailable;
                    const result = try statement_fn(p.ptr, a, owner.table_id, body.request);
                    const keys = if (shape.cypher) try ctx.cypherResultKeysAlloc(a, result, name, body.k) else try ctx.sqlResultKeysAlloc(a, result, body.k);
                    const rows = try hydrateRows(p, alloc, a, name, keys);
                    return host_json.encodePageAlloc(alloc, rows, true);
                }
                var req = try p.parse_query_fn(p.ptr, a, name, body.request);
                req.include_stored = true;
                req.include_all_fields = true;
                if (req.limit == 0 or req.limit > body.k) req.limit = body.k;
                const response = (try p.reads_fn(p.ptr).query(alloc, name, req, .read_index)) orelse return error.ContextSearchUnavailable;
                defer alloc.free(response.json);
                // A graph-only request's members are its graph results' nodes,
                // hydrated through the routed read fence in exact-ID batches.
                if (shape.graph_only) {
                    const keys = try graphResultKeysAlloc(a, response.json, body.k);
                    const rows = try hydrateRows(p, alloc, a, name, keys);
                    return host_json.encodePageAlloc(alloc, rows, true);
                }
                return hitsPageAlloc(alloc, a, response.json);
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

    /// A group-local context read on the group owning `key`.
    fn groupRead(self: *Host, alloc: Allocator, a: Allocator, table: []const u8, key: []const u8, read_json: []const u8) ![]u8 {
        const p = self.primitives;
        const group = try p.group_for_key_fn(p.ptr, a, table, key);
        var response = (try p.reads_fn(p.ptr).lookupGroupLocal(alloc, group, table, "", .{ .relational_topology_json = read_json }, .read_index)) orelse return error.ContextSourceTableUnavailable;
        defer response.deinit(alloc);
        return alloc.dupe(u8, response.json);
    }

    fn tableName(self: *Host, a: Allocator, identity: []const u8, own: []const u8) ![]const u8 {
        if (identity.len == 0) return own;
        const p = self.primitives;
        const tables = try p.tables_fn(p.ptr, a);
        return (findByIdentity(tables, identity) orelse return error.ContextSourceTableUnavailable).name;
    }
};

fn scanFilter(a: Allocator, envelope_json: []const u8) ![]const u8 {
    return (try local.storage_db_enrichment_context_resolution.queryFilters(a, envelope_json)).scan;
}

/// Keys of the rows matching the storage filter (evaluated by every group),
/// in key order, after `after` (exclusive; "" from the start).
fn scanKeys(p: Primitives, alloc: Allocator, a: Allocator, table: []const u8, filter: []const u8, after: []const u8, limit: u32) ![]const []const u8 {
    var response = (try p.reads_fn(p.ptr).scan(alloc, table, after, "", .{ .include_documents = false, .inclusive_from = after.len == 0, .filter_query_json = filter, .limit = limit }, .read_index)) orelse return error.ContextSourceTableUnavailable;
    defer response.deinit(alloc);
    var keys = std.ArrayListUnmanaged([]const u8).empty;
    var lines = std.mem.splitScalar(u8, response.ndjson, '\n');
    while (lines.next()) |line| {
        if (line.len == 0) continue;
        const wire = try std.json.parseFromSliceLeaky(struct { _id: []const u8 }, a, line, .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
        if (after.len != 0 and std.mem.eql(u8, wire._id, after)) continue;
        try keys.append(a, wire._id);
    }
    return keys.items;
}

/// Logical documents for `keys`, hydrated in bounded exact-ID batches
/// through the routed read fence (one round trip per 64 keys, not per key).
fn hydrateRows(p: Primitives, alloc: Allocator, a: Allocator, table: []const u8, keys: []const []const u8) ![]local.storage_db_enrichment_context_resolution.Row {
    var rows = std.ArrayListUnmanaged(local.storage_db_enrichment_context_resolution.Row).empty;
    var start: usize = 0;
    while (start < keys.len) {
        const batch = keys[start..@min(keys.len, start + 64)];
        start += batch.len;
        var hydrated = (try p.reads_fn(p.ptr).hydrateDocuments(alloc, table, .{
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
            try rows.append(a, .{ .key = try a.dupe(u8, key), .value = try a.dupe(u8, value) });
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

fn hitsPageAlloc(alloc: Allocator, a: Allocator, body: []const u8) ![]u8 {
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
    return host_json.encodePageAlloc(alloc, rows.items, true);
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

fn testCollect(a: Allocator, indexes_json: []const u8) anyerror![]const db_types.EnrichmentConfig {
    // Test catalogs carry `{"enrichments":[{"name","context_sources_json"}]}`.
    const parsed = try std.json.parseFromSliceLeaky(struct { enrichments: []const struct { name: []const u8, context_sources_json: []const u8 = "", source_artifact_name: []const u8 = "" } = &.{} }, a, indexes_json, .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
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
        fn groupForKey(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) anyerror!u64 {
            return 10;
        }
        fn tables(_: *anyopaque, a: Allocator) anyerror![]const TableInfo {
            const out = try a.alloc(TableInfo, 2);
            out[0] = .{ .table_id = 7, .name = "orgs", .indexes_json = "{}" };
            out[1] = .{ .table_id = 9, .name = "docs", .indexes_json = "{}" };
            return out;
        }
        fn reads(_: *anyopaque) table_reads.TableReadSource {
            unreachable;
        }
        fn parseQuery(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) anyerror!db_types.SearchRequest {
            return error.UnsupportedQueryRequest;
        }
    };
    var fake = Fake{};
    defer fake.proposals.deinit(alloc);
    var host = Host{ .primitives = .{ .ptr = &fake, .propose_fn = Fake.propose, .is_leader_fn = Fake.isLeader, .groups_fn = Fake.groups, .group_for_key_fn = Fake.groupForKey, .tables_fn = Fake.tables, .reads_fn = Fake.reads, .collect = .{ .collect_fn = testCollect }, .parse_query_fn = Fake.parseQuery } };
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
    try cache.refreshLocked(alloc, &tables, .{ .collect_fn = testCollect });
    try std.testing.expect(cache.any_context_sources);
    try std.testing.expectEqual(@as(usize, 0), cache.inbound.by_table.count());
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
        fn groupForKey(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) anyerror!u64 {
            return 1;
        }
        fn reads(_: *anyopaque) table_reads.TableReadSource {
            unreachable;
        }
        fn parseQuery(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) anyerror!db_types.SearchRequest {
            return error.UnsupportedQueryRequest;
        }
    };
    var fake = Fake{};
    var host = Host{ .primitives = .{ .ptr = &fake, .propose_fn = Fake.propose, .is_leader_fn = Fake.isLeader, .groups_fn = Fake.groups, .group_for_key_fn = Fake.groupForKey, .tables_fn = Fake.tables, .reads_fn = Fake.reads, .collect = .{ .collect_fn = countingTestCollect }, .parse_query_fn = Fake.parseQuery } };
    defer host.deinit();
    test_collect_calls = 0;
    // No context sources anywhere: idle maintenance can skip the sweep.
    try std.testing.expect(!try host.anyContextSources(alloc, 1, std.time.ns_per_s));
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

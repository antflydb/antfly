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

//! Embedded (Lite) host for cross-table context-source dependencies.
//!
//! Each logical table is its own `DB`. This module gives every table:
//!
//! * an immutable identity (`lite:<table id>`; table IDs never repeat, so a
//!   dropped-and-recreated table cannot silently inherit dependencies);
//! * a reader that serves context reads from any open table of the handle;
//! * a dispatcher that delivers change notices to the dependent table's DB;
//! * its inbound dependents: the foreign enrichments whose context sources
//!   read it, computed from every open table's catalog and persisted on the
//!   source table so a reopened source stages notices before its dependents'
//!   namespaces are opened again.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const h = @import("handles.zig");
const tables = @import("tables.zig");
const db_mod = h.db_mod;
const ctx = @import("../storage/db/enrichment/context_sources.zig");
const notices = @import("../storage/db/enrichment/context_notices.zig");
const reader_mod = @import("../storage/db/context_source_db_reader.zig");
const resolution = @import("../storage/db/enrichment/context_resolution.zig");
const dependency_db = @import("../storage/db/context_dependency_db.zig");
const context_api = @import("../storage/db/context_api.zig");
const dependenciesJsonAlloc = context_api.dependenciesJsonAlloc;
const appendImpactRow = context_api.appendImpactRow;

pub const root_identity = "lite:default";

pub fn rootOf(handle: *h.Handle) *h.Handle {
    var current = handle;
    while (current.parent_handle) |parent| current = parent;
    return current;
}

pub fn identityAlloc(alloc: std.mem.Allocator, id: u64) ![]u8 {
    return std.fmt.allocPrint(alloc, "lite:{d}", .{id});
}

fn parseIdentity(identity: []const u8) ?u64 {
    if (!std.mem.startsWith(u8, identity, "lite:")) return null;
    return std.fmt.parseInt(u64, identity[5..], 10) catch null;
}

/// Resolve a table name to its identity (for `context_sources[*].table`).
pub fn resolver(handle: *h.Handle) ctx.TableResolver {
    return .{ .ptr = rootOf(handle), .resolve_fn = resolveName };
}

fn resolveName(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8) anyerror!?[]u8 {
    const handle: *h.Handle = @ptrCast(@alignCast(ptr));
    if (std.mem.eql(u8, name, "default")) return try alloc.dupe(u8, root_identity);
    try tables.loadCatalog(handle);
    const id = handle.embedded_table_records.get(name) orelse return null;
    if (handle.protected_records.contains(id)) return error.Forbidden;
    return try identityAlloc(alloc, id);
}

const Registry = reader_mod.Registry(db_mod.DB);

/// Each reader lives in the same stable allocation as its DB. Dropping or
/// failing to open a namespace releases both after the DB joins its workers.
pub const Host = struct {
    identity: ["lite:".len + 20]u8 = undefined,
    registry: ?Registry = null,
    readers: std.Io.RwLock = .init,

    fn get(self: *Host, root: *h.Handle, table: ?*tables.Table) *Registry {
        if (self.registry == null) self.registry = .{
            .ptr = root,
            .own = if (table) |t| &t.db else &root.db,
            .own_name = if (table) |t| t.name else "default",
            .own_table_id = if (table) |t| std.fmt.bufPrint(&self.identity, "lite:{d}", .{t.id}) catch unreachable else root_identity,
            .resolve_fn = resolveDb,
            .capture_document_rows = true,
            .request_fn = executeRequest,
        };
        return &self.registry.?;
    }
};

/// Other tables' workers can still be reading as a namespace opens or
/// retires. Keep the lock off the query path after looking up and pinning a
/// table. A null slot is a known but unopened (or unavailable) namespace.
pub const Directory = struct {
    mutex: std.Io.Mutex = .init,
    by_id: std.AutoHashMapUnmanaged(u64, ?*tables.Table) = .empty,
    /// SQL joins and Cypher labels can borrow additional namespaces through
    /// tables.get. Pin their catalog for the statement, including lazy opens.
    /// Ordinary context reads only need the selected table's own pin.
    statements: std.Io.RwLock = .init,
    closing: bool = false,

    fn enterStatement(self: *Directory) !void {
        const io = h.handleLockIo();
        // The caller can already have a table pin that DROP must drain.
        // Never wait for the catalog while holding it.
        if (!self.statements.tryLockShared(io)) return error.ContextSourceTableUnavailable;
        if (self.closing) {
            self.statements.unlockShared(io);
            return error.ContextSourceTableUnavailable;
        }
    }

    pub fn beginChange(self: *Directory) !void {
        if (!self.statements.tryLock(h.handleLockIo())) return error.Busy;
        if (self.closing) {
            self.endChange();
            return error.Busy;
        }
    }

    pub fn endChange(self: *Directory) void {
        self.statements.unlock(h.handleLockIo());
    }

    pub fn shutdown(self: *Directory) void {
        const io = h.handleLockIo();
        self.statements.lockUncancelable(io);
        defer self.statements.unlock(io);
        self.closing = true;
    }

    pub fn load(self: *Directory, alloc: std.mem.Allocator, records: anytype) !void {
        self.mutex.lockUncancelable(h.handleLockIo());
        defer self.mutex.unlock(h.handleLockIo());
        try self.by_id.ensureTotalCapacity(alloc, records.count());
        self.by_id.clearRetainingCapacity();
        var ids = records.valueIterator();
        while (ids.next()) |id| self.by_id.putAssumeCapacity(id.*, null);
    }

    pub fn publish(self: *Directory, alloc: std.mem.Allocator, table: *tables.Table) !void {
        self.mutex.lockUncancelable(h.handleLockIo());
        defer self.mutex.unlock(h.handleLockIo());
        const entry = try self.by_id.getOrPut(alloc, table.id);
        if (entry.found_existing and entry.value_ptr.* != null) return error.IdentityNamespaceMismatch;
        entry.value_ptr.* = table;
        table.context_admission = .published;
    }

    // Catalog load reserved a slot for every named namespace. Validate
    // the complete set first, then publish it without allocating. Readers
    // can never see a half-restored cycle, even when two opens overlap.
    fn publishInputs(self: *Directory, root: *h.Handle, restored: []const *tables.Table) !void {
        if (restored.len == 0) return;
        const io = h.handleLockIo();
        root.embedded_table_open_mutex.lockUncancelable(io);
        defer root.embedded_table_open_mutex.unlock(io);
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        for (restored) |table| {
            // A recovery failure during discovery invalidates even a
            // worklist that obtained the namespace before the failure.
            if (table.context_admission == .blocked) return error.SqlStatementReadUnavailable;
            const existing = self.by_id.get(table.id) orelse return error.IdentityNamespaceMismatch;
            if (existing != null and existing != table) return error.IdentityNamespaceMismatch;
        }
        for (restored) |table| {
            self.by_id.getPtr(table.id).?.* = table;
            table.context_admission = .published;
            _ = root.embedded_table_errors.remove(table.name);
        }
    }

    /// A null slot still represents a live, possibly unopened dependent.
    pub fn containsDependent(self: *Directory, identity: []const u8) bool {
        const id = parseIdentity(identity) orelse return true;
        self.mutex.lockUncancelable(h.handleLockIo());
        defer self.mutex.unlock(h.handleLockIo());
        return self.by_id.contains(id);
    }

    /// Temporarily unavailable tables keep their slot and own their DB.
    /// Readers that already hold a pin can finish even if they invoked
    /// recovery themselves. Only destruction needs to wait for them.
    pub fn withdraw(self: *Directory, table: *tables.Table) void {
        const io = h.handleLockIo();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (self.by_id.getPtr(table.id)) |slot| {
            if (slot.* == table) slot.* = null;
        }
        table.context_admission = .blocked;
    }

    pub fn retire(self: *Directory, table: *tables.Table, dropped: bool) void {
        const io = h.handleLockIo();
        if (dropped) {
            self.mutex.lockUncancelable(io);
            _ = self.by_id.remove(table.id);
            self.mutex.unlock(io);
        } else self.withdraw(table);
        // Never join a worker or wait for a borrowed table under the map lock.
        table.context_host.readers.lockUncancelable(io);
        table.context_host.readers.unlock(io);
    }

    pub fn deinit(self: *Directory, alloc: std.mem.Allocator) void {
        self.by_id.deinit(alloc);
        self.by_id = .empty;
    }
};

fn resolveDb(ptr: *anyopaque, identity: []const u8) ?Registry.Target {
    const root: *h.Handle = @ptrCast(@alignCast(ptr));
    if (std.mem.eql(u8, identity, root_identity)) return .{ .db = &root.db, .name = "default" };
    const id = parseIdentity(identity) orelse return null;
    const dir = &root.context_directory;
    const io = h.handleLockIo();
    dir.mutex.lockUncancelable(io);
    defer dir.mutex.unlock(io);
    const table = (dir.by_id.get(id) orelse return null) orelse return null;
    const readers = &table.context_host.readers;
    readers.lockSharedUncancelable(io);
    return .{ .db = &table.db, .name = table.name, .pin = .{ .lock = readers, .io = io } };
}

fn deliver(ptr: *anyopaque, alloc: std.mem.Allocator, dependent: []const u8, notice: []const u8) anyerror!void {
    _ = alloc;
    const target = resolveDb(ptr, dependent) orelse {
        // A closed namespace retains its notices. Only a durably dropped
        // identity can be retired, even if the name has since been reused.
        const root: *h.Handle = @ptrCast(@alignCast(ptr));
        const id = parseIdentity(dependent) orelse return error.ContextDependentUnavailable;
        const dir = &root.context_directory;
        dir.mutex.lockUncancelable(h.handleLockIo());
        defer dir.mutex.unlock(h.handleLockIo());
        if (!dir.by_id.contains(id)) return;
        return error.ContextDependentUnavailable;
    };
    defer target.release();
    _ = try target.db.applyContextNotices(&.{notice});
}

/// Takes ownership of the value, including on allocation failure.
fn appendRow(alloc: std.mem.Allocator, rows: *std.ArrayListUnmanaged(resolution.Row), key: []const u8, value: []u8) !void {
    errdefer alloc.free(value);
    try rows.ensureUnusedCapacity(alloc, 1);
    rows.appendAssumeCapacity(.{ .key = try alloc.dupe(u8, key), .value = value });
}

/// Snapshot sources with a full public `QueryRequest`: parse it like
/// `antfly_db_query` does and return the ranked hits with stored documents.
fn executeRequest(ptr: *anyopaque, alloc: std.mem.Allocator, db: *db_mod.DB, name: []const u8, request_json: []const u8, k: u32) anyerror!resolution.Page {
    const root: *h.Handle = @ptrCast(@alignCast(ptr));
    const shape = try ctx.boundRequestShape(alloc, request_json);
    if (shape.cypher or shape.sql) {
        const dir = &root.context_directory;
        try dir.enterStatement();
        defer dir.statements.unlockShared(h.handleLockIo());
        if (shape.cypher) return executeCypher(alloc, root, db, name, request_json, k);
        return executeSql(alloc, root, db, request_json, k);
    }
    try h.query_api.validateStoragePublicQueryRequest(alloc, request_json);
    var semantic = @import("db.zig").LiteSemanticResolver{ .handle = root, .input = db, .embeds = root.lite_profile == .native };
    defer semantic.deinit();
    var owned = try h.query_api.parsePublicQueryRequest(alloc, semantic.resolver(), name, request_json);
    defer owned.deinit(alloc);
    owned.req.include_stored = true;
    owned.req.include_all_fields = true;
    if (owned.req.limit == 0 or owned.req.limit > k) owned.req.limit = k;
    var result = try db.search(alloc, owned.req);
    defer result.deinit();
    var rows = std.ArrayListUnmanaged(resolution.Row).empty;
    errdefer {
        for (rows.items) |row| {
            alloc.free(row.key);
            alloc.free(row.value);
        }
        rows.deinit(alloc);
    }
    // A graph-only request's members are the nodes its graph operations
    // return (in operation and result order, each once), not its hits.
    const graph_only = shape.graph_only;
    var seen = std.StringHashMapUnmanaged(void).empty;
    defer seen.deinit(alloc);
    const group_count = if (graph_only) result.graph_results.len else 1;
    groups: for (0..group_count) |i| {
        const hits = if (graph_only) result.graph_results[i].hits else result.hits;
        for (hits) |hit| {
            if (rows.items.len >= k) break :groups;
            if ((try seen.getOrPut(alloc, hit.id)).found_existing) continue;
            const value = if (hit.stored_data) |data| try alloc.dupe(u8, data) else (try db.get(alloc, hit.id)) orelse continue;
            try appendRow(alloc, &rows, hit.id, value);
        }
    }
    return .{ .rows = try rows.toOwnedSlice(alloc), .exhausted = true };
}

/// A Cypher source on Lite: the read-only statement runs against the
/// handle's graph catalog; its members are the source table's nodes it
/// returns, read back as stored documents.
fn executeCypher(alloc: std.mem.Allocator, root: *h.Handle, db: *db_mod.DB, name: []const u8, request_json: []const u8, k: u32) !resolution.Page {
    const cypher = @import("cypher");
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const request = try std.json.parseFromSliceLeaky(std.json.Value, a, request_json, .{});
    const spec = request.object.get("cypher").?;
    if (spec != .object) return error.InvalidContextSourcesConfig;
    const graph = spec.object.get("graph") orelse return error.InvalidContextSourcesConfig;
    const statement = spec.object.get("query") orelse return error.InvalidContextSourcesConfig;
    if (graph != .string or statement != .string) return error.InvalidContextSourcesConfig;
    {
        var diagnostic: cypher.compiler.Diagnostic = .{};
        var compiled = try cypher.compiler.compile(a, statement.string, .{}, &diagnostic);
        defer compiled.deinit();
        if (compiled.query.explain or cypher.runtime.queryHasWrites(compiled.query)) return error.UnsupportedContextPredicate;
    }
    const body = try std.json.Stringify.valueAlloc(a, .{ .query = statement.string, .parameters = spec.object.get("parameters") orelse std.json.Value{ .object = .empty } }, .{});
    var out: h.capi.Buffer = .{};
    defer api.antfly_buffer_free(&out);
    var diagnostic: cypher.compiler.Diagnostic = .{};
    var scope: @import("cypher_write.zig").Scope = .{};
    try @import("cypher.zig").execute(root, graph.string, body, &out, &diagnostic, &scope);
    const result: []const u8 = if (out.ptr) |ptr| ptr[0..out.len] else "";
    const keys = try ctx.cypherResultKeysAlloc(a, result, name, k);
    var rows = std.ArrayListUnmanaged(resolution.Row).empty;
    errdefer {
        for (rows.items) |row| {
            alloc.free(row.key);
            alloc.free(row.value);
        }
        rows.deinit(alloc);
    }
    for (keys) |key| {
        const value = (try db.get(alloc, key)) orelse continue;
        try appendRow(alloc, &rows, key, value);
    }
    return .{ .rows = try rows.toOwnedSlice(alloc), .exhausted = true };
}

/// A SQL source on Lite: the read-only SELECT runs against the handle's
/// tables; its members are the source table's rows its `_id` column names,
/// read back as stored documents.
/// The SQL result admission bound (the statement fails past it, never
/// truncates); members are capped at the source's `limit` afterwards.
const max_sql_result_rows: usize = 4096;

fn executeSql(alloc: std.mem.Allocator, root: *h.Handle, db: *db_mod.DB, request_json: []const u8, k: u32) !resolution.Page {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const request = try std.json.parseFromSliceLeaky(std.json.Value, a, request_json, .{});
    const spec = request.object.get("sql").?;
    if (spec != .object) return error.InvalidContextSourcesConfig;
    const statement = spec.object.get("statement") orelse return error.InvalidContextSourcesConfig;
    if (statement != .string) return error.InvalidContextSourcesConfig;
    // Lite resolves every name in its one catalog.
    if (spec.object.get("database") != null or spec.object.get("namespace") != null) return error.UnsupportedContextPredicate;
    {
        var compiled = try @import("sql.zig").compiler.compile(a, statement.string, .{});
        defer compiled.deinit();
        if (compiled.statement != .select) return error.UnsupportedContextPredicate;
    }
    const parameters = spec.object.get("parameters") orelse std.json.Value{ .array = .init(a) };
    const body = try std.json.Stringify.valueAlloc(a, .{ .statement = statement.string, .parameters = parameters, .limit = max_sql_result_rows }, .{});
    var out: h.capi.Buffer = .{};
    // Execution may return an owned SQL diagnostic on error.
    defer api.antfly_buffer_free(&out);
    try api.executeEmbeddedSql(root, "default", body, &out);
    const result: []const u8 = if (out.ptr) |ptr| ptr[0..out.len] else "";
    const keys = try ctx.sqlResultKeysAlloc(a, result, k);
    var rows = std.ArrayListUnmanaged(resolution.Row).empty;
    errdefer {
        for (rows.items) |row| {
            alloc.free(row.key);
            alloc.free(row.value);
        }
        rows.deinit(alloc);
    }
    for (keys) |key| {
        const value = (try db.get(alloc, key)) orelse continue;
        try appendRow(alloc, &rows, key, value);
    }
    return .{ .rows = try rows.toOwnedSlice(alloc), .exhausted = true };
}

const OpenTable = *Registry;

fn openTables(a: std.mem.Allocator, root: *h.Handle, unavailable: ?*std.StringHashMapUnmanaged(void)) ![]OpenTable {
    root.embedded_table_open_mutex.lockUncancelable(h.handleLockIo());
    defer root.embedded_table_open_mutex.unlock(h.handleLockIo());
    const open = try a.alloc(OpenTable, root.embedded_tables.count() + 1);
    open[0] = root.context_host.get(root, null);
    var used: usize = 1;
    var it = root.embedded_tables.valueIterator();
    while (it.next()) |entry| {
        const table = entry.*;
        if (!tables.admitted(root, table)) continue;
        open[used] = table.context_host.get(root, table);
        used += 1;
    }
    // A namespace that failed open or recovery keeps its last saved routes.
    if (unavailable) |missing| {
        if (used - 1 < root.embedded_table_records.count()) {
            var records = root.embedded_table_records.iterator();
            while (records.next()) |entry| {
                if (root.embedded_tables.get(entry.key_ptr.*)) |table| {
                    if (tables.admitted(root, table)) continue;
                }
                try missing.put(a, try identityAlloc(a, entry.value_ptr.*), {});
            }
        }
    }
    return open[0..used];
}

/// The catalog can change once we release each table's lease. Copy only
/// the inputs needed for topology or for a generated-input cycle check.
fn declarations(a: std.mem.Allocator, open: []const OpenTable, include_streams: bool) ![]const ctx.DeclaredEnrichment {
    var declared = std.ArrayListUnmanaged(ctx.DeclaredEnrichment).empty;
    for (open) |table| {
        const manager = table.own.core.index_manager;
        manager.catalog_mutex.lockShared();
        defer manager.catalog_mutex.unlockShared();
        for (manager.enrichments.items) |entry| {
            const stream = if (include_streams) entry.source_artifact_name else "";
            const stored = if (entry.kind == .asset) entry.context_sources_json else "";
            if (stream.len == 0 and stored.len == 0) continue;
            try declared.append(a, .{
                .table_id = table.own_table_id,
                .name = try a.dupe(u8, entry.name),
                .source_artifact = try a.dupe(u8, stream),
                .context_sources_json = try a.dupe(u8, stored),
            });
        }
    }
    return declared.items;
}

/// Collect source-side bindings from an owned catalog snapshot. The
/// returned list borrows declaration strings and grows in the same arena.
pub fn inboundConfigs(arena: std.mem.Allocator, index: *const ctx.InboundIndex, identity: []const u8) !std.ArrayListUnmanaged(notices.DeclaredConfig) {
    const entries = index.get(identity);
    var inbound = try std.ArrayListUnmanaged(notices.DeclaredConfig).initCapacity(arena, entries.len);
    for (entries) |d| inbound.appendAssumeCapacity(.{
        .dependent_table_id = d.table_id,
        .artifact = d.name,
        .stored_json = d.context_sources_json,
    });
    return inbound;
}

/// Recompute every source's inbound dependencies before replacing any
/// host. An unavailable table retains its last persisted declarations.
pub fn sync(handle: *h.Handle) !void {
    try syncTables(rootOf(handle), false);
}

fn syncTables(root: *h.Handle, refresh: bool) !void {
    const alloc = root.alloc;
    try tables.ensureDiscovered(root);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var unavailable = std.StringHashMapUnmanaged(void).empty;
    const open = try openTables(a, root, &unavailable);
    const inbound_index = try ctx.InboundIndex.build(a, alloc, try declarations(a, open, false), .borrow);
    for (open) |table| {
        const db = table.own;
        const identity = table.own_table_id;
        var inbound = try inboundConfigs(a, &inbound_index, identity);
        const persisted = if (unavailable.count() != 0) try db.contextPersistedInboundAlloc(alloc) else null;
        defer if (persisted) |p| p.deinit();
        if (persisted) |p| {
            for (p.value.inbound) |d| if (unavailable.contains(d.dependent_table_id)) try inbound.append(a, d);
        }
        const reader = table.reader();
        try db.setContextDependencyHost(identity, inbound.items, reader, .{ .ptr = root, .deliver = deliver });
    }
    // Deliver anything staged while a dependent was unavailable.
    for (open) |table| _ = table.own.drainContextNoticeOutbox(256) catch {};
    if (refresh) {
        for (open) |table| _ = try table.own.advanceContextShadowBackfill(256);
        for (open) |table| _ = table.own.drainContextNoticeOutbox(256) catch {};
    }
}

/// Install saved routes before creating a runtime, even if the dependent
/// has not opened yet. Never write during open.
pub fn attach(root: *h.Handle, table: ?*tables.Table) !void {
    const registry = if (table) |t| t.context_host.get(root, t) else root.context_host.get(root, null);
    const reader = registry.reader();
    if (try registry.own.restoreContextDependencyHost(reader, .{ .ptr = root, .deliver = deliver })) {
        _ = registry.own.pruneLocalContextDependents(&root.context_directory, .restore);
    }
}

/// The catalog change gate excludes opens through SQL/Cypher. Only touch
/// live DBs with a route to this immutable identity. Unopened sources check
/// the committed catalog on attach, including after a crash during DROP.
pub fn retireDependent(root: *h.Handle, id: u64) void {
    const Drop = struct {
        identity: []const u8,

        pub fn containsDependent(self: @This(), identity: []const u8) bool {
            return !std.mem.eql(u8, self.identity, identity);
        }

        fn prune(self: @This(), db: *db_mod.DB) void {
            if (db.pruneLocalContextDependents(self, .drop))
                _ = db.drainContextNoticeOutbox(256) catch {};
        }
    };
    var buf: ["lite:".len + 20]u8 = undefined;
    const drop = Drop{ .identity = std.fmt.bufPrint(&buf, "lite:{d}", .{id}) catch unreachable };
    drop.prune(&root.db);
    var it = root.embedded_tables.valueIterator();
    while (it.next()) |entry| drop.prune(&entry.*.db);
}

pub fn restoreRoot(root: *h.Handle) !void {
    try tables.loadCatalog(root);
    if (root.embedded_table_records.count() == 0 and !root.db.core.index_manager.hasAssetContextSources()) return;
    try attach(root, null);
    try restoreInputs(root.alloc, root, null);
}

/// A producer must be able to read its inputs before any explicit refresh.
/// Follow only persisted, still-live identities. Mutual table references are
/// legal even when the artifact graph is acyclic, so enqueue each newly
/// opened namespace once and never hold a catalog lease across another open.
pub fn restoreInputs(alloc: std.mem.Allocator, root: *h.Handle, owner: ?*tables.Table) !void {
    if (!h.liteOpenModeCanWrite(root.open_mode)) return;
    var current = if (owner) |table| &table.context_host.registry.? else &root.context_host.registry.?;
    if (owner == null and !current.own.core.index_manager.hasAssetContextSources()) return;
    var pending = std.AutoArrayHashMapUnmanaged(*tables.Table, void).empty;
    defer pending.deinit(alloc);
    if (owner) |table| try pending.put(alloc, table, {});
    var next = pending.count();
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    while (true) {
        _ = scratch.reset(.{ .retain_with_limit = 64 * 1024 });
        for (try declarations(scratch.allocator(), &.{current}, false)) |decl| {
            var config = try ctx.parseStoredJson(alloc, decl.context_sources_json);
            defer config.deinit();
            for (config.sources) |source| {
                const id = parseIdentity(source.table_id) orelse continue;
                if (root.embedded_table_records.get(source.table) != id) continue;
                const opened = tables.openNamespace(root, source.table) catch |err| switch (err) {
                    error.OutOfMemory => return err,
                    // A failed open is recorded by the table catalog. Keep
                    // the producer available and let the reader report it.
                    else => continue,
                };
                if (opened.pending) |table| try pending.put(alloc, table, {});
            }
        }
        if (next == pending.count()) break;
        current = &pending.keys()[next].context_host.registry.?;
        next += 1;
    }
    try root.context_directory.publishInputs(root, pending.keys());
}

/// Match direct and nested admissions against the final catalog. The
/// caller holds the catalog gate shared by the handle's namespaces.
pub fn rejectCrossTableCycles(handle: *h.Handle, configs: []const db_mod.types.EnrichmentConfig) !void {
    // Plain streams cannot reach a foreign table unless this catalog
    // already has a context producer. Keep their admission local.
    const has_context = handle.database().core.index_manager.hasAssetContextSources();
    for (configs) |cfg| {
        if (cfg.context_sources_json.len != 0 or (has_context and cfg.source_artifact_name.len != 0)) break;
    } else return;

    const root = rootOf(handle);
    try tables.ensureDiscovered(root);
    var arena = std.heap.ArenaAllocator.init(root.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var unavailable = std.StringHashMapUnmanaged(void).empty;
    const open = try openTables(a, root, &unavailable);
    const owner_id = for (open) |table| {
        if (table.own == handle.database()) break table.own_table_id;
    } else return error.UnknownContextSourceTable;
    const candidates = try a.alloc(ctx.DeclaredEnrichment, configs.len);
    for (configs, candidates) |cfg, *d| d.* = .{
        .table_id = owner_id,
        .name = cfg.name,
        .source_artifact = cfg.source_artifact_name,
        .context_sources_json = cfg.context_sources_json,
    };
    try ctx.rejectCrossTableCycles(root.alloc, try declarations(a, open, true), candidates, unavailable);
}

// ---------------------------------------------------------------------------
// C ABI: inspection, reverse lineage, refresh
// ---------------------------------------------------------------------------

const api = @import("db.zig");
const store = @import("../storage/db/enrichment/context_dependency_store.zig");

fn ownedBuffer(bytes: []const u8) !h.capi.Buffer {
    const copy = try std.heap.c_allocator.dupe(u8, bytes);
    return .{ .ptr = copy.ptr, .len = copy.len };
}

/// `{"freshness":{...}|null,"versions":[manifest...]}` (newest first, up to
/// `max_versions` retained manifests).
const ImpactRequest = struct {
    table: []const u8 = "default",
    key: []const u8,
    revision: ?[]const u8 = null,
    traversal: []const u8 = "direct",
    max_depth: u32 = 8,
    limit: u32 = 100,
};

/// Reverse lineage across the catalog, including unopened dependents.
/// Direct rows are confirmed against retained manifests. Transitive
/// traversal follows same-document artifact chains (`source_artifact_name`) and is bounded by
/// `max_depth` and `limit`. `complete` is false whenever a budget was hit.
pub fn impactJsonAlloc(alloc: std.mem.Allocator, handle: *h.Handle, request_json: []const u8) ![]u8 {
    const root = rootOf(handle);
    var parsed = try record_reader.parseFromSlice(ImpactRequest, alloc, request_json, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    const req = parsed.value;
    if (req.limit == 0 or req.limit > 10_000 or req.max_depth == 0 or req.max_depth > context_api.ImpactWalk.depth_limit) return error.InvalidArgument;
    const transitive = std.mem.eql(u8, req.traversal, "transitive");
    if (!transitive and !std.mem.eql(u8, req.traversal, "direct")) return error.InvalidArgument;
    const input_identity = (try resolveName(root, alloc, req.table)) orelse return error.UndefinedTable;
    defer alloc.free(input_identity);
    const revision: ?store.Digest = if (req.revision) |text| store.parseRevision(text) orelse return error.InvalidArgument else null;

    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.appendSlice(alloc, "{\"input\":{\"table_id\":");
    try ctx.appendJsonString(alloc, &out, input_identity);
    try out.appendSlice(alloc, ",\"key\":");
    try ctx.appendJsonString(alloc, &out, req.key);
    try out.appendSlice(alloc, "},\"dependents\":[");
    var emitted: usize = 0;
    try tables.ensureDiscovered(root);
    // Breadth-first over (table, key, artifact): the input row, then
    // (transitively) every dependent output, followed through same-document
    // consumers and into tables whose declarations read it as
    // `_artifacts.<name>`.
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const open = try openTables(a, root, null);
    var complete = open.len - 1 == root.embedded_table_records.count();
    // The first hop also includes historical manifests whose producer
    // declaration was removed. Later hops follow live consumers only.
    const direct = try a.alloc(context_api.ImpactIndex.Dependent, open.len);
    for (direct, 0..) |*entry, i| entry.* = .{ .table = i };
    var inputs: ?context_api.ImpactIndex = null;
    var traversal = context_api.ImpactWalk.init(req.key, if (transitive) req.max_depth else 0);
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    walk: while (traversal.next()) |node| {
        if (node.depth == req.max_depth) {
            complete = false;
            continue;
        }
        const source_id = if (node.table) |i| open[i].own_table_id else input_identity;
        if (node.depth != 0 and inputs == null) {
            var index = context_api.ImpactIndex{};
            for (open, 0..) |table, i| {
                const manager = table.own.core.index_manager;
                manager.catalog_mutex.lockShared();
                defer manager.catalog_mutex.unlockShared();
                for (manager.enrichments.items) |entry| {
                    if (entry.kind != .asset) continue;
                    try index.add(a, alloc, i, table.own_table_id, entry.name, entry.context_sources_json, true);
                }
            }
            inputs = index;
        }
        const readers = if (inputs) |*index| index.readers(source_id) else direct;
        for (readers) |*reader| {
            if (node.artifact) |upstream| if (!reader.consumers.contains(upstream)) continue;
            const table = open[reader.table];
            const db = table.own;
            const identity = table.own_table_id;
            var page = try db.contextImpact(alloc, source_id, node.key, if (node.depth == 0) revision else null, "", req.limit);
            defer page.deinit(alloc);
            if (page.resume_after != null) complete = false;
            for (page.rows.items) |row| {
                if (emitted >= req.limit) {
                    complete = false;
                    break :walk;
                }
                if (node.artifact) |upstream| if (!reader.reads(upstream, row.artifact)) continue;
                const visit = (try traversal.record(a, node, reader.table, row.doc_key, row.artifact, row.version, 1)) orelse continue;
                if (visit.emit) try appendImpactRow(alloc, &out, &emitted, identity, row.doc_key, row.artifact, row.version, row.current_version, @tagName(row.freshness), &.{row.artifact});
                if (!visit.expand) continue;
                // Same-document links consume the same hop budget as
                // cross-table links. The worklist owns all queued names.
                _ = scratch.reset(.{ .retain_with_limit = 64 * 1024 });
                const manager = db.core.index_manager;
                manager.catalog_mutex.lockShared();
                defer manager.catalog_mutex.unlockShared();
                const downstream = try context_api.downstreamImpactPaths(scratch.allocator(), manager.enrichments.items, visit.artifact, req.max_depth - node.depth, req.limit - emitted);
                if (!downstream.complete) complete = false;
                for (downstream.paths) |path| {
                    const leaf = path[path.len - 1];
                    const child = (try traversal.record(a, node, reader.table, visit.key, leaf, 0, path.len)) orelse continue;
                    if (child.emit) try appendImpactRow(alloc, &out, &emitted, identity, visit.key, leaf, 0, true, "candidate", path);
                }
            }
        }
    }
    try out.print(alloc, "],\"complete\":{},\"traversal\":", .{complete});
    try ctx.appendJsonString(alloc, &out, req.traversal);
    try out.appendSlice(alloc, ",\"semantics\":\"possible impact: dependency edges establish that outputs consumed the input, not that regenerated bytes differ\"}");
    return out.toOwnedSlice(alloc);
}

pub fn antfly_db_artifact_dependencies_json(ptr: ?*anyopaque, doc_key: h.capi.Slice, artifact: h.capi.Slice, out: *h.capi.Buffer) callconv(.c) h.capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_artifact_dependencies_json), .{ .name = "antfly_db_artifact_dependencies_json" }), .{ ptr, doc_key, artifact, out });
    h.capi.clearLastError();
    out.* = .{};
    const guard = api.enterHandleWithIntent(ptr, .read, .read_only) orelse return h.capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return h.capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const bytes = dependenciesJsonAlloc(handle.alloc, handle.database(), doc_key.bytes(), artifact.bytes(), store.default_retain_versions) catch |err| return h.capi.mapErrorContext(err, @src().fn_name);
    defer handle.alloc.free(bytes);
    out.* = ownedBuffer(bytes) catch |err| return h.capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_dependency_impact_json(ptr: ?*anyopaque, request_json: h.capi.Slice, out: *h.capi.Buffer) callconv(.c) h.capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_dependency_impact_json), .{ .name = "antfly_db_dependency_impact_json" }), .{ ptr, request_json, out });
    h.capi.clearLastError();
    out.* = .{};
    const guard = api.enterHandleWithIntent(ptr, .exclusive, .read_only) orelse return h.capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return h.capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const bytes = impactJsonAlloc(handle.alloc, handle, request_json.bytes()) catch |err| return h.capi.mapErrorContext(err, @src().fn_name);
    defer handle.alloc.free(bytes);
    out.* = ownedBuffer(bytes) catch |err| return h.capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

/// Deliver pending change notices, drain due debounced rebuilds, and advance
/// shadow backfill on every open table of the handle.
pub fn antfly_db_refresh_context_dependencies(ptr: ?*anyopaque) callconv(.c) h.capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_refresh_context_dependencies), .{ .name = "antfly_db_refresh_context_dependencies" }), .{ptr});
    h.capi.clearLastError();
    const guard = api.enterHandleWithIntent(ptr, .maintain, .mutation) orelse return h.capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return h.capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const root = rootOf(guard.handle);
    syncTables(root, true) catch |err| return h.capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

comptime {
    _ = dependency_db;
    @import("exports.zig").publish(@This(), &.{
        "antfly_db_artifact_dependencies_json",
        "antfly_db_dependency_impact_json",
        "antfly_db_refresh_context_dependencies",
    });
}

test "capi Lite cross-table context sources release partial results on allocation failure" {
    const Case = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var rows = std.ArrayListUnmanaged(resolution.Row).empty;
            defer {
                for (rows.items) |row| {
                    alloc.free(row.key);
                    alloc.free(row.value);
                }
                rows.deinit(alloc);
            }
            try appendRow(alloc, &rows, "doc", try alloc.dupe(u8, "{}"));
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "capi Lite cross-table context sources: transitive impact and an unavailable table keep their dependents" {
    const a = std.testing.allocator;
    const asset_producer = @import("../storage/db/enrichment/asset_producer.zig");
    const Producer = struct {
        fn produce(_: *anyopaque, alloc: std.mem.Allocator, request: asset_producer.Request) anyerror![]u8 {
            return std.fmt.allocPrint(alloc, "summary:{s}", .{request.source_text});
        }
        fn memory(_: *anyopaque, _: std.mem.Allocator, _: []const asset_producer.Request) anyerror!@import("antfly_inference_work").InvocationMemoryPlan {
            return .{ .attachment_transport = .borrowed_binary, .fixed_bytes = 8 << 20, .allocator_limit_bytes = 8 << 20, .max_result_bytes_per_item = 4 << 20, .max_result_bytes = 4 << 20 };
        }
        fn interface(self: *@This()) asset_producer.Producer {
            return .{ .ptr = self, .vtable = &.{ .produce = produce, .invocation_memory_for_requests = memory } };
        }
    };
    var producer = Producer{};
    var tmp = try api.TestDirectory.init("lite-context-transitive");
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, "{s}.aflite", .{tmp.path()});
    defer a.free(path);
    const handle = try api.openLiteHandleAllocWithRuntime(std.heap.c_allocator, path, .{ .profile = .native, .externally_locked = true }, true, null, null);
    const id = try api.publishHandle(handle);
    var closed = false;
    defer if (!closed) api.antfly_db_close(id);
    for ([_][]const u8{ "orgs", "teams" }) |name| try std.testing.expectEqual(h.capi.ErrorCode.ok, tables.antfly_db_create_table_json(id, .fromSlice(name), .fromSlice("{}")));
    const orgs = try tables.get(handle, "orgs");
    const teams = try tables.get(handle, "teams");
    try orgs.batch(.{ .writes = &.{.{ .key = "org:1", .value = "{\"voice\":\"warm\"}" }}, .sync_level = .write });

    // default.summary reads orgs; teams.digest reads default's summaries.
    const summary =
        \\{"name":"summary","kind":"asset","field":"body","content_type":"text/plain",
        \\ "producer":{"type":"generator","config":{"provider":"antfly","model":"test-generator"}},
        \\ "context_sources":{"organization":{"document":{"table":"orgs","key_from":"/org"},"fields":["voice"],"required":true}}}
    ;
    try std.testing.expectEqual(h.capi.ErrorCode.ok, api.antfly_db_add_enrichment_json(id, .fromSlice(summary)));
    var teams_handle: ?*anyopaque = null;
    try std.testing.expectEqual(h.capi.ErrorCode.ok, tables.antfly_db_open_table(id, .fromSlice("teams"), &teams_handle));
    defer if (!closed) api.antfly_db_close(teams_handle);
    const digest =
        \\{"name":"digest","kind":"asset","field":"body","content_type":"text/plain",
        \\ "producer":{"type":"generator","config":{"provider":"antfly","model":"test-generator"}},
        \\ "context_sources":{"members":{"query":{"table":"default","filter_query":{"field":"org","term":{"$source":"/org"}}},"fields":["_artifacts.summary"]}}}
    ;
    try std.testing.expectEqual(h.capi.ErrorCode.ok, api.antfly_db_add_enrichment_json(teams_handle, .fromSlice(digest)));
    try handle.db.reconfigureEnrichmentRuntime(.{ .asset_producer = producer.interface() });
    try teams.reconfigureEnrichmentRuntime(.{ .asset_producer = producer.interface() });
    try sync(handle);
    _ = try orgs.advanceContextShadowBackfill(64);
    _ = try handle.db.advanceContextShadowBackfill(64);

    try handle.db.batch(.{ .writes = &.{.{ .key = "doc:a", .value = "{\"body\":\"hello\",\"org\":\"org:1\"}" }}, .sync_level = .write });
    try handle.db.enrichment_runtime.?.catchUpUntilForDrain(handle.db.core.nextDerivedSequence());
    try handle.db.runDerivedUntil(handle.db.core.nextDerivedSequence());
    try teams.batch(.{ .writes = &.{.{ .key = "team:1", .value = "{\"body\":\"team\",\"org\":\"org:1\"}" }}, .sync_level = .write });
    try teams.enrichment_runtime.?.catchUpUntilForDrain(teams.core.nextDerivedSequence());
    try teams.runDerivedUntil(teams.core.nextDerivedSequence());
    {
        const json = try dependenciesJsonAlloc(a, teams, "team:1", "digest", 4);
        defer a.free(json);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"state\":\"current\"") != null);
    }

    // Direct impact of the org row stops at default.summary; transitive
    // impact follows it into teams.digest, which read that summary.
    {
        const direct = try impactJsonAlloc(a, handle, "{\"table\":\"orgs\",\"key\":\"org:1\",\"limit\":10}");
        defer a.free(direct);
        try std.testing.expect(std.mem.indexOf(u8, direct, "\"key\":\"doc:a\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, direct, "\"key\":\"team:1\"") == null);
        const transitive = try impactJsonAlloc(a, handle, "{\"table\":\"orgs\",\"key\":\"org:1\",\"traversal\":\"transitive\",\"max_depth\":4,\"limit\":10}");
        defer a.free(transitive);
        try std.testing.expect(std.mem.indexOf(u8, transitive, "\"key\":\"team:1\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, transitive, "\"artifact\":\"digest\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, transitive, "\"complete\":true") != null);
    }

    // teams fails to open on a later sync: the root table must keep its
    // persisted subscription for teams instead of dropping it.
    const teams_id = handle.embedded_table_records.get("teams").?;
    const teams_identity = try identityAlloc(a, teams_id);
    defer a.free(teams_identity);
    const removed = handle.embedded_tables.fetchRemove("teams").?;
    try handle.embedded_table_errors.put(handle.alloc, "teams", "InjectedOpenFailure");
    const discovered = handle.embedded_tables_discovered;
    handle.embedded_tables_discovered = true;
    const resync = sync(handle);
    const request =
        \\{"table":"orgs","key":"org:1","traversal":"transitive","max_depth":4,"limit":10}
    ;
    const partial = impactJsonAlloc(a, handle, request);
    handle.embedded_tables_discovered = discovered;
    _ = handle.embedded_table_errors.remove("teams");
    try handle.embedded_tables.put(handle.alloc, removed.key, removed.value);
    const incomplete = try partial;
    defer a.free(incomplete);
    try resync;
    var persisted = (try handle.db.contextPersistedInboundAlloc(a)).?;
    defer persisted.deinit();
    var kept = false;
    for (persisted.value.inbound) |d| if (std.mem.eql(u8, d.dependent_table_id, teams_identity)) {
        kept = true;
    };
    try std.testing.expect(kept);

    // Reopening only the root restores its inputs, not the downstream
    // tables. Reverse lineage still has to find retained publications.
    api.antfly_db_close(teams_handle);
    api.antfly_db_close(id);
    closed = true;
    const reopened = try api.openLiteHandleAllocWithRuntime(std.heap.c_allocator, path, .{ .profile = .native, .externally_locked = true }, false, null, null);
    const reopened_id = try api.publishHandle(reopened);
    defer api.antfly_db_close(reopened_id);
    try std.testing.expect(!reopened.embedded_tables.contains("teams"));
    const result = try impactJsonAlloc(a, reopened, request);
    defer a.free(result);
    if (std.mem.indexOf(u8, result, "\"key\":\"team:1\"") == null) return error.MissingReopenedDependent;
    try std.testing.expect(std.mem.indexOf(u8, result, "\"complete\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, incomplete, "\"complete\":false") != null);
}

test "capi Lite cross-table context sources: cypher members are the statement's nodes" {
    const a = std.testing.allocator;
    const asset_producer = @import("../storage/db/enrichment/asset_producer.zig");
    const Producer = struct {
        calls: std.atomic.Value(usize) = .init(0),
        fn produce(ptr: *anyopaque, alloc: std.mem.Allocator, request: asset_producer.Request) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.calls.fetchAdd(1, .monotonic);
            return std.fmt.allocPrint(alloc, "summary:{s}", .{request.source_text});
        }
        fn memory(_: *anyopaque, _: std.mem.Allocator, _: []const asset_producer.Request) anyerror!@import("antfly_inference_work").InvocationMemoryPlan {
            return .{ .attachment_transport = .borrowed_binary, .fixed_bytes = 8 << 20, .allocator_limit_bytes = 8 << 20, .max_result_bytes_per_item = 4 << 20, .max_result_bytes = 4 << 20 };
        }
        fn interface(self: *@This()) asset_producer.Producer {
            return .{ .ptr = self, .vtable = &.{ .produce = produce, .invocation_memory_for_requests = memory } };
        }
    };
    var producer = Producer{};
    var tmp = try api.TestDirectory.init("lite-context-cypher");
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, "{s}.aflite", .{tmp.path()});
    defer a.free(path);
    const handle = try api.openLiteHandleAllocWithRuntime(std.heap.c_allocator, path, .{ .profile = .native, .externally_locked = true }, true, null, null);
    const id = try api.publishHandle(handle);
    defer api.antfly_db_close(id);
    try std.testing.expectEqual(h.capi.ErrorCode.ok, tables.antfly_db_create_table_json(id, .fromSlice("orgs"), .fromSlice("{}")));
    const orgs = try tables.get(handle, "orgs");
    try orgs.batch(.{ .writes = &.{
        .{ .key = "org:1", .value = "{\"tier\":\"gold\",\"voice\":\"warm\"}" },
        .{ .key = "org:2", .value = "{\"tier\":\"silver\",\"voice\":\"cold\"}" },
    }, .sync_level = .write });
    var output: h.capi.Buffer = .{};
    const catalog_code = @import("cypher.zig").antfly_db_graph_catalog_json(id, .fromSlice("{\"action\":\"put\",\"name\":\"g\",\"definition\":{\"labels\":[{\"name\":\"Org\",\"table\":\"orgs\"}],\"relationships\":[]}}"), &output);
    if (catalog_code != .ok) std.debug.print("graph catalog failed: {s}\n", .{if (output.ptr) |p| p[0..output.len] else ""});
    api.antfly_buffer_free(&output);
    try std.testing.expectEqual(h.capi.ErrorCode.ok, catalog_code);

    const declaration =
        \\{"name":"summary","kind":"asset","field":"body","content_type":"text/plain",
        \\ "producer":{"type":"generator","config":{"provider":"antfly","model":"test-generator"}},
        \\ "context_sources":{"peers":{"query":{"table":"orgs","cypher":{"graph":"g","query":"MATCH (o:Org) WHERE o.tier = $tier RETURN o","parameters":{"tier":{"$source":"/tier"}}}},"fields":["voice"]}}}
    ;
    const added = api.antfly_db_add_enrichment_json(id, .fromSlice(declaration));
    if (added != .ok) std.debug.print("add enrichment failed: {s}\n", .{std.mem.span(h.capi.lastErrorDetail())});
    try std.testing.expectEqual(h.capi.ErrorCode.ok, added);
    try handle.db.reconfigureEnrichmentRuntime(.{ .asset_producer = producer.interface() });
    try sync(handle);

    try handle.db.batch(.{ .writes = &.{.{ .key = "doc:a", .value = "{\"body\":\"hello\",\"tier\":\"gold\"}" }}, .sync_level = .write });
    try handle.db.enrichment_runtime.?.catchUpUntilForDrain(handle.db.core.nextDerivedSequence());
    try handle.db.runDerivedUntil(handle.db.core.nextDerivedSequence());
    try std.testing.expect(producer.calls.load(.acquire) >= 1);
    const json = try dependenciesJsonAlloc(a, &handle.db, "doc:a", "summary", 4);
    defer a.free(json);
    if (std.mem.indexOf(u8, json, "org:1") == null) std.debug.print("dependencies: {s}\n", .{json});
    try std.testing.expect(std.mem.indexOf(u8, json, "org:1") != null);
    try std.testing.expect(std.mem.indexOf(u8, json, "org:2") == null);
}

test "capi Lite cross-table context sources bind automatic indexes on the input table" {
    const a = std.testing.allocator;
    var tmp = try api.TestDirectory.init("lite-context-index");
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, "{s}.aflite", .{tmp.path()});
    defer a.free(path);
    const root = try api.openLiteHandleAllocWithRuntime(std.heap.c_allocator, path, .{ .profile = .native, .externally_locked = true }, true, null, null);
    const id = try api.publishHandle(root);
    defer api.antfly_db_close(id);
    try std.testing.expectEqual(h.capi.ErrorCode.ok, tables.antfly_db_create_table_json(id, .fromSlice("orgs"), .fromSlice("{}")));
    const orgs = try tables.get(root, "orgs");
    try orgs.addIndex(.{ .name = "voices", .kind = .dense_vector, .config_json = "{\"field\":\"embedding\",\"dims\":2,\"metric\":\"l2_squared\"}" });
    try orgs.batch(.{ .writes = &.{.{ .key = "org:1", .value = "{\"embedding\":[1,0],\"voice\":\"warm\"}" }}, .sync_level = .full_index });
    const reader = root.context_host.get(root, null).reader();
    try std.testing.expect(reader.capture_document_rows);
    const input = try identityAlloc(a, root.embedded_table_records.get("orgs").?);
    defer a.free(input);
    const request =
        \\{"indexes":["$auto/index"],"embeddings":{"$auto/index":[1,0]},"limit":1}
    ;
    var page = try reader.request_fn.?(reader.ptr, a, input, request, 1);
    defer page.deinit(a);
    try std.testing.expectEqual(1, page.rows.len);
    try std.testing.expectEqualStrings("org:1", page.rows[0].key);
}

test "capi Lite cross-table context sources resolve stored identities with explicit null public fields" {
    const a = std.testing.allocator;
    var tmp = try api.TestDirectory.init("lite-context-restore");
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, "{s}.aflite", .{tmp.path()});
    defer a.free(path);
    const handle = try api.openLiteHandleAllocWithRuntime(std.heap.c_allocator, path, .{ .profile = .native, .externally_locked = true }, true, null, null);
    const id = try api.publishHandle(handle);
    defer api.antfly_db_close(id);
    try std.testing.expectEqual(h.capi.ErrorCode.ok, tables.antfly_db_create_table_json(id, .fromSlice("orgs"), .fromSlice("{}")));
    const orgs = try tables.get(handle, "orgs");
    const old =
        \\{"sources":{"org":{"document":{"table":"orgs","table_id":"lite:default","key_from":"/org"},"fields":["voice"]}}}
    ;
    const restored = try std.json.Stringify.valueAlloc(a, .{
        .name = "summary",
        .kind = "asset",
        .field = "body",
        .content_type = "text/plain",
        .producer = .{ .type = "generator", .config = .{ .provider = "antfly", .model = "test-generator" } },
        .context_sources = null,
        .context_sources_json = old,
    }, .{});
    defer a.free(restored);
    try std.testing.expectEqual(h.capi.ErrorCode.ok, api.antfly_db_add_enrichment_json(id, .fromSlice(restored)));
    const stored = handle.db.core.index_manager.getEnrichment(.asset, "summary").?;
    var parsed = try ctx.parseStoredJson(a, stored.context_sources_json);
    defer parsed.deinit();
    try std.testing.expectEqualStrings(orgs.contextSourceTableId(), parsed.sources[0].table_id);
    try std.testing.expectEqual(1, orgs.core.index_manager.context_inbound.len);
    var deleted = false;
    try std.testing.expectEqual(h.capi.ErrorCode.ok, api.antfly_db_delete_enrichment(id, .fromSlice("asset"), .fromSlice("summary"), &deleted));
    try std.testing.expect(deleted);
    try std.testing.expectEqual(0, orgs.core.index_manager.context_inbound.len);
    var persisted = (try orgs.contextPersistedInboundAlloc(a)) orelse return error.MissingContextTopology;
    defer persisted.deinit();
    try std.testing.expectEqual(0, persisted.value.inbound.len);
}

test "capi Lite cross-table context sources restore only referenced inputs when the producer opens" {
    const a = std.testing.allocator;
    var tmp = try api.TestDirectory.init("lite-context-inputs");
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, "{s}.aflite", .{tmp.path()});
    defer a.free(path);
    {
        const root = try api.openLiteHandleAllocWithRuntime(std.heap.c_allocator, path, .{ .profile = .native, .externally_locked = true }, true, null, null);
        const id = try api.publishHandle(root);
        defer api.antfly_db_close(id);
        for ([_][]const u8{ "orgs", "other" }) |name| {
            try std.testing.expectEqual(h.capi.ErrorCode.ok, tables.antfly_db_create_table_json(id, .fromSlice(name), .fromSlice("{}")));
        }
        const orgs = try tables.get(root, "orgs");
        try orgs.batch(.{ .writes = &.{.{ .key = "org:1", .value = "{\"voice\":\"warm\"}" }}, .sync_level = .write });
        const recipe =
            \\{"enrichments":[{"name":"summary","kind":"asset","field":"body","content_type":"text/plain",
            \\ "producer":{"type":"generator","config":{"provider":"antfly","model":"test-generator"}},
            \\ "context_sources":{"org":{"document":{"table":"orgs","key_from":"/org"},"fields":["voice"]}}}]}
        ;
        const request = try std.json.Stringify.valueAlloc(a, .{ .kind = "full_text", .name = "text", .config_json = recipe }, .{});
        defer a.free(request);
        try std.testing.expectEqual(h.capi.ErrorCode.ok, api.antfly_db_add_index_json(id, .fromSlice(request)));
    }
    const root = try api.openLiteHandleAllocWithRuntime(std.heap.c_allocator, path, .{ .profile = .native, .externally_locked = true }, false, null, null);
    const id = try api.publishHandle(root);
    defer api.antfly_db_close(id);
    const reader = root.db.enrichment_runtime.?.config.context_source_reader.?;
    try std.testing.expectEqualStrings(root_identity, reader.own_table_id);
    const orgs_id = try identityAlloc(a, root.embedded_table_records.get("orgs").?);
    defer a.free(orgs_id);
    const row = (try reader.lookup_fn(reader.ptr, a, orgs_id, "org:1")) orelse return error.MissingContextRow;
    defer a.free(row);
    try std.testing.expect(std.mem.indexOf(u8, row, "warm") != null);
    try std.testing.expect(!root.embedded_tables.contains("other"));

    // A portable image carries producer catalogs, not the old host or its
    // routing metadata. Restore both ends before the destination's first use.
    var backup: h.capi.Buffer = .{};
    defer api.antfly_buffer_free(&backup);
    try std.testing.expectEqual(h.capi.ErrorCode.ok, api.antfly_db_backup(id, &backup));
    const restored_path = try std.fmt.allocPrint(a, "{s}.restored.aflite", .{tmp.path()});
    defer a.free(restored_path);
    for ([_]bool{ false, true }) |directory| {
        for ([_]bool{ true, false }) |create| {
            const target = if (directory)
                try api.openDefaultDirectoryHandle(tmp.path())
            else
                try api.openLiteHandleAllocWithRuntime(std.heap.c_allocator, restored_path, .{ .profile = .native, .externally_locked = true }, create, null, null);
            const dest = try api.publishHandle(target);
            defer api.antfly_db_close(dest);
            if (directory and create) {
                // A failed publication reopens the original generation. It
                // must still be usable once the competing reader is gone.
                var lease = (try db_mod.generation_lifecycle.acquirePublishedGenerationRead(a, tmp.path())) orelse return error.MissingDirectoryLease;
                defer lease.deinit();
                try std.testing.expectEqual(h.capi.ErrorCode.busy, api.antfly_db_import_backup(dest, .{ .ptr = backup.ptr, .len = backup.len }));
                try std.testing.expect(target.db.stable_address);
                try std.testing.expect(target.db.entity_sink != null);
                try std.testing.expect(!target.sql_decision_uncertain);
                try std.testing.expect(!target.embedded_table_records.contains("orgs"));
            }
            if (create) try std.testing.expectEqual(h.capi.ErrorCode.ok, api.antfly_db_import_backup(dest, .{ .ptr = backup.ptr, .len = backup.len }));
            if (directory) {
                try std.testing.expect(target.db.stable_address);
                try std.testing.expect(target.db.entity_sink != null);
                try std.testing.expect(target.db.resolution_candidate_source != null);
            }
            try std.testing.expect(target.db.core.index_manager.failedIndexLoadSnapshot("text") == null);
            try std.testing.expect(target.db.core.index_manager.get("text") != null);
            const input = try tables.get(target, "orgs");
            try std.testing.expectEqual(1, input.core.index_manager.context_inbound.len);
            const runtime = target.db.enrichment_runtime orelse return error.MissingRestoredRuntime;
            const restored = runtime.config.context_source_reader orelse return error.MissingRestoredReader;
            const value = (try restored.lookup_fn(restored.ptr, a, orgs_id, "org:1")) orelse return error.MissingContextRow;
            defer a.free(value);
            try std.testing.expectEqualStrings(row, value);
            try std.testing.expect(!target.embedded_tables.contains("other"));
        }
    }
}

test "capi Lite cross-table context sources reopen mutual named inputs without unrelated tables" {
    const a = std.testing.allocator;
    var tmp = try api.TestDirectory.init("lite-context-mutual");
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, "{s}.aflite", .{tmp.path()});
    defer a.free(path);
    {
        const root = try api.openLiteHandleAllocWithRuntime(std.heap.c_allocator, path, .{ .profile = .native, .externally_locked = true }, true, null, null);
        const id = try api.publishHandle(root);
        defer api.antfly_db_close(id);
        for ([_][]const u8{ "teams", "orgs", "other" }) |name|
            try std.testing.expectEqual(h.capi.ErrorCode.ok, tables.antfly_db_create_table_json(id, .fromSlice(name), .fromSlice("{}")));
        // Reading one another's primary fields is legal.
        for ([_][]const u8{ "teams", "orgs" }, [_][]const u8{ "orgs", "teams" }) |owner, source| {
            var child: ?*anyopaque = null;
            try std.testing.expectEqual(h.capi.ErrorCode.ok, tables.antfly_db_open_table(id, .fromSlice(owner), &child));
            defer api.antfly_db_close(child);
            const request = try std.json.Stringify.valueAlloc(a, .{
                .name = "summary",
                .kind = "asset",
                .field = "body",
                .content_type = "text/plain",
                .producer = .{ .type = "generator", .config = .{ .provider = "antfly", .model = "test-generator" } },
                .context_sources = .{ .peer = .{ .document = .{ .table = source, .key_from = "/peer" }, .fields = .{"voice"} } },
            }, .{});
            defer a.free(request);
            try std.testing.expectEqual(h.capi.ErrorCode.ok, api.antfly_db_add_enrichment_json(child, .fromSlice(request)));
        }
    }
    const root = try api.openLiteHandleAllocWithRuntime(std.heap.c_allocator, path, .{ .profile = .native, .externally_locked = true }, false, null, null);
    const id = try api.publishHandle(root);
    defer api.antfly_db_close(id);
    try std.testing.expectEqual(0, root.embedded_tables.count());

    // A captured reader cannot admit a namespace while a global SQL
    // decision is unresolved. Neither can a context query through its ID.
    const marker = "\x00antfly/embedded/sql-commit/v1";
    try root.db.core.store.put(marker, "pending");
    {
        root.sql_ddl_recovery_needed = true;
        root.lease_snapshot = true;
        defer root.lease_snapshot = false;
        try std.testing.expectError(error.SqlStatementReadUnavailable, tables.get(root, "teams"));
    }
    try root.db.core.store.delete(marker);
    {
        // An internal coordinator lookup bypasses requireRecovered.
        root.sql_ddl_recovering = true;
        defer root.sql_ddl_recovering = false;
        _ = try tables.get(root, "teams");
    }
    const teams_id = try identityAlloc(a, root.embedded_table_records.get("teams").?);
    defer a.free(teams_id);
    if (resolveDb(root, teams_id)) |borrow| {
        borrow.release();
        return error.UnrecoveredTablePublished;
    }
    // Fail the first worklist allocation after SQL recovery. A cached
    // producer must retry discovering its inputs before becoming readable.
    const interrupted = (try tables.openNamespace(root, "teams")).pending orelse return error.MissingPendingContext;
    var denied = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    try std.testing.expectError(error.OutOfMemory, restoreInputs(denied.allocator(), root, interrupted));
    if (resolveDb(root, teams_id)) |borrow| {
        borrow.release();
        return error.PartialContextPublished;
    }
    try std.testing.expect(!root.embedded_tables.contains("orgs"));
    _ = try tables.get(root, "teams");
    const target = resolveDb(root, teams_id) orelse return error.MissingContextTarget;
    defer target.release();
    try std.testing.expect(root.embedded_tables.contains("orgs"));
    try std.testing.expect(!root.embedded_tables.contains("other"));

    // A rescan can fail on cached and newly opened namespaces alike.
    // Successful admission must retire each failure, even on a cache hit.
    try root.db.core.store.put(marker, "pending");
    {
        root.sql_ddl_recovery_needed = true;
        root.lease_snapshot = true;
        defer root.lease_snapshot = false;
        // The original pin remains usable, but new foreign reads and
        // deliveries must respect failed admission even before a rescan.
        try std.testing.expectError(error.SqlStatementReadUnavailable, tables.get(root, "teams"));
        if (resolveDb(root, teams_id)) |borrow| {
            borrow.release();
            return error.FailedAdmissionStillReadable;
        }
        try std.testing.expectError(error.ContextDependentUnavailable, deliver(root, a, teams_id, "deferred"));
        try std.testing.expect(root.embedded_table_errors.contains("teams"));
        try std.testing.expectError(error.SqlStatementReadUnavailable, root.context_directory.publishInputs(root, &.{interrupted}));
        try tables.loadAvailable(root);
        try std.testing.expectEqual(3, root.embedded_table_errors.count());
        try std.testing.expectError(error.ContextDependentUnavailable, deliver(root, a, teams_id, "deferred"));
    }
    try root.db.core.store.delete(marker);
    _ = try tables.get(root, "teams");
    try std.testing.expect(!root.embedded_table_errors.contains("teams"));
    const readmitted = resolveDb(root, teams_id) orelse return error.MissingContextTarget;
    defer readmitted.release();
    try std.testing.expectEqual(target.db, readmitted.db);
    try tables.load(root);
    try std.testing.expectEqual(0, root.embedded_table_errors.count());
}

test "capi Lite cross-table context sources restore the default table before its first write" {
    const a = std.testing.allocator;
    var tmp = try api.TestDirectory.init("lite-context-reopen");
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, "{s}.aflite", .{tmp.path()});
    defer a.free(path);
    {
        const root = try api.openLiteHandleAllocWithRuntime(std.heap.c_allocator, path, .{ .profile = .native, .externally_locked = true }, true, null, null);
        const id = try api.publishHandle(root);
        defer api.antfly_db_close(id);
        try std.testing.expectEqual(h.capi.ErrorCode.ok, tables.antfly_db_create_table_json(id, .fromSlice("teams"), .fromSlice("{}")));
        var child: ?*anyopaque = null;
        try std.testing.expectEqual(h.capi.ErrorCode.ok, tables.antfly_db_open_table(id, .fromSlice("teams"), &child));
        defer api.antfly_db_close(child);
        const summary =
            \\{"name":"summary","kind":"asset","field":"body","content_type":"text/plain",
            \\ "producer":{"type":"generator","config":{"provider":"antfly","model":"test-generator"}},
            \\ "context_sources":{"org":{"document":{"table":"default","key_from":"/org"},"fields":["voice"]}}}
        ;
        try std.testing.expectEqual(h.capi.ErrorCode.ok, api.antfly_db_add_enrichment_json(child, .fromSlice(summary)));
        try std.testing.expectEqual(1, root.db.core.index_manager.context_inbound.len);
    }
    const root = try api.openLiteHandleAllocWithRuntime(std.heap.c_allocator, path, .{ .profile = .native, .externally_locked = true }, false, null, null);
    const id = try api.publishHandle(root);
    defer api.antfly_db_close(id);
    // No explicit refresh or lookup of the dependent namespace.
    try root.db.batch(.{ .writes = &.{.{ .key = "org:1", .value = "{\"voice\":\"warm\"}" }}, .sync_level = .write });
    const key = try notices.shadowKeyAlloc(a, "org:1");
    defer a.free(key);
    const shadow = try root.db.core.store.get(a, key);
    defer a.free(shadow);
    try std.testing.expect(std.mem.indexOf(u8, shadow, "warm") != null);
    try std.testing.expectEqualStrings(root_identity, root.db.contextSourceTableId());
    try std.testing.expectEqual(1, root.db.core.index_manager.context_inbound.len);
    const pending = try dependency_db.readOutbox(a, root.db.core.store, 2);
    defer notices.freeOutbox(a, pending);
    try std.testing.expectEqual(1, pending.len);
    const dependent = try dependency_db.dependentOf(a, pending[0].value);
    defer a.free(dependent);
    try std.testing.expectError(error.ContextDependentUnavailable, deliver(root, a, dependent, pending[0].value));

    const teams = try tables.get(root, "teams");
    {
        const target = resolveDb(root, dependent) orelse return error.MissingContextTarget;
        defer target.release();
        try std.testing.expect(target.db == teams);
        try std.testing.expectEqualStrings("teams", target.name);
        try std.testing.expect(!target.pin.?.lock.tryLock(h.handleLockIo()));
    }
    const reader = root.context_host.get(root, null).reader();
    try std.testing.expect((try reader.lookup_fn(reader.ptr, a, dependent, "missing")) == null);
    // A statement can have borrowed teams as a secondary namespace,
    // without using the primary input pin for it.
    const dir = &root.context_directory;
    {
        try dir.enterStatement();
        defer dir.statements.unlockShared(h.handleLockIo());
        try std.testing.expectError(error.Busy, tables.finishDrop(root, "teams"));
        try std.testing.expectError(error.Busy, tables.create(root, "other", "{}", false));
        try std.testing.expect(try tables.get(root, "teams") == teams);
    }
    {
        try dir.beginChange();
        defer dir.endChange();
        for ([_][]const u8{ "{\"sql\":{}}", "{\"cypher\":{}}" }) |stmt| {
            try std.testing.expectError(error.ContextSourceTableUnavailable, reader.request_fn.?(reader.ptr, a, dependent, stmt, 1));
        }
    }
    try std.testing.expectError(error.InvalidContextSourcesConfig, reader.request_fn.?(reader.ptr, a, dependent, "{\"sql\":{}}", 1));
    // An embedded SQL execution error can return an owned diagnostic.
    // The source must release it and both pins before DROP can proceed.
    const bad_text =
        \\{"sql":{"statement":"SELECT $1::text AS _id","parameters":["a\u0000b"]}}
    ;
    try std.testing.expectError(error.SqlUntranslatableCharacter, reader.request_fn.?(reader.ptr, a, dependent, bad_text, 1));
    const readers = &root.embedded_tables.get("teams").?.context_host.readers;
    try std.testing.expect(readers.tryLock(h.handleLockIo()));
    readers.unlock(h.handleLockIo());
    {
        // Once the namespace is gone, retiring its routes must not need
        // another host allocation or report a failed DROP.
        const manager = root.db.core.index_manager;
        const original = manager.alloc;
        var denied = std.testing.FailingAllocator.init(original, .{ .fail_index = 0 });
        manager.alloc = denied.allocator();
        defer manager.alloc = original;
        try std.testing.expectEqual(h.capi.ErrorCode.ok, tables.antfly_db_drop_table(id, .fromSlice("teams")));
        try std.testing.expect(!denied.has_induced_failure);
    }
    try std.testing.expect(!root.embedded_table_records.contains("teams"));
    try std.testing.expect(!root.db.core.index_manager.hasContextDependents());
    const saved = (try root.db.contextPersistedInboundAlloc(a)) orelse return error.MissingContextTopology;
    defer saved.deinit();
    try std.testing.expectEqual(0, saved.value.inbound.len);
    try std.testing.expectEqual(0, root.db.core.index_manager.context_inbound.len);
    try std.testing.expectEqual(0, root.context_directory.by_id.count());
    const after = try dependency_db.readOutbox(a, root.db.core.store, 2);
    defer notices.freeOutbox(a, after);
    try std.testing.expectEqual(0, after.len);
    try std.testing.expectEqual(h.capi.ErrorCode.ok, tables.antfly_db_create_table_json(id, .fromSlice("teams"), .fromSlice("{}")));
    try std.testing.expectError(error.ContextSourceTableUnavailable, reader.lookup_fn(reader.ptr, a, dependent, "missing"));
    dir.shutdown();
    try std.testing.expectError(error.ContextSourceTableUnavailable, reader.request_fn.?(reader.ptr, a, root_identity, "{\"cypher\":{}}", 1));
}

test "capi Lite cross-table context sources ignore retired routes after interrupted DROP cleanup" {
    const a = std.testing.allocator;
    var tmp = try api.TestDirectory.init("lite-context-drop");
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, "{s}.aflite", .{tmp.path()});
    defer a.free(path);
    var old_id: u64 = undefined;
    {
        const root = try api.openLiteHandleAllocWithRuntime(std.heap.c_allocator, path, .{ .profile = .native, .externally_locked = true }, true, null, null);
        const id = try api.publishHandle(root);
        defer api.antfly_db_close(id);
        try std.testing.expectEqual(h.capi.ErrorCode.ok, tables.antfly_db_create_table_json(id, .fromSlice("orgs"), .fromSlice("{}")));
        for ([_][]const u8{ "teams", "keep" }) |name| {
            try std.testing.expectEqual(h.capi.ErrorCode.ok, tables.antfly_db_create_table_json(id, .fromSlice(name), .fromSlice("{}")));
            var child: ?*anyopaque = null;
            try std.testing.expectEqual(h.capi.ErrorCode.ok, tables.antfly_db_open_table(id, .fromSlice(name), &child));
            defer api.antfly_db_close(child);
            const summary =
                \\{"name":"summary","kind":"asset","field":"body","content_type":"text/plain",
                \\ "producer":{"type":"generator","config":{"provider":"antfly","model":"test-generator"}},
                \\ "context_sources":{"org":{"document":{"table":"orgs","key_from":"/org"},"fields":["voice"]}}}
            ;
            try std.testing.expectEqual(h.capi.ErrorCode.ok, api.antfly_db_add_enrichment_json(child, .fromSlice(summary)));
        }
        old_id = root.embedded_table_records.get("teams").?;
        const orgs = try tables.get(root, "orgs");
        try std.testing.expectEqual(2, orgs.core.index_manager.context_inbound.len);
        {
            // Simulate losing the cleanup write to a different namespace.
            const original = orgs.alloc;
            var denied = std.testing.FailingAllocator.init(original, .{ .fail_index = 0 });
            orgs.alloc = denied.allocator();
            defer orgs.alloc = original;
            try tables.finishDrop(root, "teams");
            try std.testing.expect(denied.has_induced_failure);
        }
        try std.testing.expectEqual(1, orgs.core.index_manager.context_inbound.len);
        const saved = (try orgs.contextPersistedInboundAlloc(a)) orelse return error.MissingContextTopology;
        defer saved.deinit();
        try std.testing.expectEqual(2, saved.value.inbound.len);
        try std.testing.expectEqual(h.capi.ErrorCode.ok, tables.antfly_db_create_table_json(id, .fromSlice("teams"), .fromSlice("{}")));
    }
    const root = try api.openLiteHandleAllocWithRuntime(std.heap.c_allocator, path, .{ .profile = .native, .externally_locked = true }, false, null, null);
    const id = try api.publishHandle(root);
    defer api.antfly_db_close(id);
    const orgs = try tables.get(root, "orgs");
    try std.testing.expect(old_id != root.embedded_table_records.get("teams").?);
    try std.testing.expect(!root.embedded_tables.contains("keep"));
    const keep = try identityAlloc(a, root.embedded_table_records.get("keep").?);
    defer a.free(keep);
    const inbound = orgs.core.index_manager.context_inbound;
    try std.testing.expectEqual(1, inbound.len);
    try std.testing.expectEqualStrings(keep, inbound[0].dependent_table_id);
    try std.testing.expect(orgs.core.index_manager.hasContextDependents());
    try std.testing.expectEqual(h.capi.ErrorCode.ok, antfly_db_refresh_context_dependencies(id));
    const saved = (try orgs.contextPersistedInboundAlloc(a)) orelse return error.MissingContextTopology;
    defer saved.deinit();
    try std.testing.expectEqual(1, saved.value.inbound.len);
    try std.testing.expectEqualStrings(keep, saved.value.inbound[0].dependent_table_id);
}

test "capi Lite cross-table context sources keep direct changes retryable on failed publication" {
    const a = std.testing.allocator;
    var tmp = try api.TestDirectory.init("lite-context-retry");
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, "{s}.aflite", .{tmp.path()});
    defer a.free(path);
    const root = try api.openLiteHandleAllocWithRuntime(std.heap.c_allocator, path, .{ .profile = .native, .externally_locked = true }, true, null, null);
    const id = try api.publishHandle(root);
    defer api.antfly_db_close(id);
    try std.testing.expectEqual(h.capi.ErrorCode.ok, tables.antfly_db_create_table_json(id, .fromSlice("orgs"), .fromSlice("{}")));
    const orgs = try tables.get(root, "orgs");
    const declaration =
        \\{"name":"summary","kind":"asset","field":"body","content_type":"text/plain",
        \\ "producer":{"type":"generator","config":{"provider":"antfly","model":"test-generator"}},
        \\ "context_sources":{"org":{"document":{"table":"orgs","key_from":"/org"},"fields":["voice"]}}}
    ;
    const original = orgs.alloc;
    var refused = std.testing.FailingAllocator.init(original, .{ .fail_index = 0 });
    {
        // Fail persistence at the foreign source after the local catalog write.
        orgs.alloc = refused.allocator();
        defer orgs.alloc = original;
        try std.testing.expect(api.antfly_db_add_enrichment_json(id, .fromSlice(declaration)) != .ok);
    }
    try std.testing.expect(root.db.core.index_manager.getEnrichment(.asset, "summary") == null);
    try std.testing.expectEqual(0, orgs.core.index_manager.context_inbound.len);
    try std.testing.expectEqual(h.capi.ErrorCode.ok, api.antfly_db_add_enrichment_json(id, .fromSlice(declaration)));
    var deleted = false;
    {
        orgs.alloc = refused.allocator();
        defer orgs.alloc = original;
        try std.testing.expect(api.antfly_db_delete_enrichment(id, .fromSlice("asset"), .fromSlice("summary"), &deleted) != .ok);
    }
    try std.testing.expect(!deleted);
    try std.testing.expect(root.db.core.index_manager.getEnrichment(.asset, "summary") != null);
    try std.testing.expectEqual(1, orgs.core.index_manager.context_inbound.len);
    try std.testing.expectEqual(h.capi.ErrorCode.ok, api.antfly_db_delete_enrichment(id, .fromSlice("asset"), .fromSlice("summary"), &deleted));
    try std.testing.expect(deleted);
    try std.testing.expectEqual(0, orgs.core.index_manager.context_inbound.len);
}

test "capi Lite cross-table context sources restore inbound declarations on failed index admission" {
    const a = std.testing.allocator;
    var tmp = try api.TestDirectory.init("lite-context-rollback");
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, "{s}.aflite", .{tmp.path()});
    defer a.free(path);
    const handle = try api.openLiteHandleAllocWithRuntime(std.heap.c_allocator, path, .{ .profile = .native, .externally_locked = true }, true, null, null);
    const id = try api.publishHandle(handle);
    defer api.antfly_db_close(id);
    try std.testing.expectEqual(h.capi.ErrorCode.ok, tables.antfly_db_create_table_json(id, .fromSlice("orgs"), .fromSlice("{}")));
    const orgs = try tables.get(handle, "orgs");
    try std.testing.expectEqual(h.capi.ErrorCode.ok, api.antfly_db_add_index_json(id, .fromSlice(
        \\{"name":"text","kind":"full_text","config_json":{}}
    )));
    const changed =
        \\{"name":"text","kind":"full_text","config_json":{"enrichments":[
        \\{"name":"summary","kind":"asset","field":"body","content_type":"text/plain",
        \\ "producer":{"type":"generator","config":{"provider":"antfly","model":"test-generator"}},
        \\ "context_sources":{"org":{"document":{"table":"orgs","key_from":"/org"},"fields":["voice"]}}}]}}
    ;
    try std.testing.expectEqual(h.capi.ErrorCode.invalid_argument, api.antfly_db_add_index_json(id, .fromSlice(changed)));
    try std.testing.expect(handle.db.core.index_manager.getEnrichment(.asset, "summary") == null);
    try std.testing.expectEqual(0, orgs.core.index_manager.context_inbound.len);
    if (try orgs.contextPersistedInboundAlloc(a)) |persisted| {
        defer persisted.deinit();
        try std.testing.expectEqual(0, persisted.value.inbound.len);
    }
}

test "capi Lite cross-table context sources invalidate dependents in another table" {
    const a = std.testing.allocator;
    const asset_producer = @import("../storage/db/enrichment/asset_producer.zig");
    const Producer = struct {
        calls: std.atomic.Value(usize) = .init(0),
        fn produce(ptr: *anyopaque, alloc: std.mem.Allocator, request: asset_producer.Request) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.calls.fetchAdd(1, .monotonic);
            return std.fmt.allocPrint(alloc, "summary:{s}", .{request.source_text});
        }
        fn memory(_: *anyopaque, _: std.mem.Allocator, _: []const asset_producer.Request) anyerror!@import("antfly_inference_work").InvocationMemoryPlan {
            return .{ .attachment_transport = .borrowed_binary, .fixed_bytes = 8 << 20, .allocator_limit_bytes = 8 << 20, .max_result_bytes_per_item = 4 << 20, .max_result_bytes = 4 << 20 };
        }
        fn interface(self: *@This()) asset_producer.Producer {
            return .{ .ptr = self, .vtable = &.{ .produce = produce, .invocation_memory_for_requests = memory } };
        }
    };
    var producer = Producer{};
    var tmp = try api.TestDirectory.init("lite-context-sources");
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, "{s}.aflite", .{tmp.path()});
    defer a.free(path);
    const handle = try api.openLiteHandleAllocWithRuntime(std.heap.c_allocator, path, .{ .profile = .native, .externally_locked = true }, true, null, null);
    const id = try api.publishHandle(handle);
    defer api.antfly_db_close(id);
    try std.testing.expectEqual(h.capi.ErrorCode.ok, tables.antfly_db_create_table_json(id, .fromSlice("orgs"), .fromSlice("{}")));
    const orgs = try tables.get(handle, "orgs");
    try orgs.batch(.{ .writes = &.{.{ .key = "org:1", .value = "{\"voice\":\"warm\",\"logo\":\"a\"}" }}, .sync_level = .write });

    const declaration =
        \\{"name":"summary","kind":"asset","field":"body","content_type":"text/plain",
        \\ "producer":{"type":"generator","config":{"provider":"antfly","model":"test-generator"}},
        \\ "context_sources":{"organization":{"document":{"table":"orgs","key_from":"/org"},"fields":["voice"],"required":true}}}
    ;
    const added = api.antfly_db_add_enrichment_json(id, .fromSlice(declaration));
    if (added != .ok) std.debug.print("add enrichment failed: {s}\n", .{std.mem.span(h.capi.lastErrorDetail())});
    try std.testing.expectEqual(h.capi.ErrorCode.ok, added);
    const stored = handle.db.core.index_manager.getEnrichment(.asset, "summary").?;
    try std.testing.expect(std.mem.indexOf(u8, stored.context_sources_json, "\"table_id\":\"lite:") != null);
    try handle.db.reconfigureEnrichmentRuntime(.{ .asset_producer = producer.interface() });
    try sync(handle);
    _ = try orgs.advanceContextShadowBackfill(64);

    try handle.db.batch(.{ .writes = &.{.{ .key = "doc:a", .value = "{\"body\":\"hello\",\"org\":\"org:1\"}" }}, .sync_level = .write });
    try handle.db.enrichment_runtime.?.catchUpUntilForDrain(handle.db.core.nextDerivedSequence());
    try handle.db.runDerivedUntil(handle.db.core.nextDerivedSequence());
    const first = producer.calls.load(.acquire);
    try std.testing.expect(first >= 1);
    {
        const json = try dependenciesJsonAlloc(a, &handle.db, "doc:a", "summary", 4);
        defer a.free(json);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"state\":\"current\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"row_digest\"") == null);
        const raw = (try handle.db.contextDependencyManifest(a, "doc:a", "summary", 1)).?;
        defer a.free(raw);
        var manifest = try store.decodeManifestAlloc(a, raw);
        defer manifest.deinit();
        const object = manifest.value().object;
        try std.testing.expectEqual(@as(i64, store.manifest_format_with_row_digests), object.get("format").?.integer);
        const row = (try orgs.get(a, "org:1")).?;
        defer a.free(row);
        const input = object.get("inputs").?.array.items[0];
        try std.testing.expectEqual(store.sourceRowDigest(row), (try store.manifestRowDigest(input)).?);
    }

    // Unconsumed field in the foreign table: no rebuild.
    try orgs.batch(.{ .writes = &.{.{ .key = "org:1", .value = "{\"voice\":\"warm\",\"logo\":\"b\"}" }}, .sync_level = .write });
    try handle.db.enrichment_runtime.?.catchUpUntilForDrain(handle.db.core.nextDerivedSequence());
    try std.testing.expectEqual(first, producer.calls.load(.acquire));

    // Consumed field in the foreign table: the dependent in the root table is
    // marked stale at the source commit, then rebuilt.
    try orgs.batch(.{ .writes = &.{.{ .key = "org:1", .value = "{\"voice\":\"cold\",\"logo\":\"b\"}" }}, .sync_level = .write });
    {
        const json = try dependenciesJsonAlloc(a, &handle.db, "doc:a", "summary", 4);
        defer a.free(json);
        try std.testing.expect(std.mem.indexOf(u8, json, "\"state\":\"stale\"") != null);
    }
    try handle.db.enrichment_runtime.?.catchUpUntilForDrain(handle.db.core.nextDerivedSequence());
    try handle.db.runDerivedUntil(handle.db.core.nextDerivedSequence());
    try std.testing.expect(producer.calls.load(.acquire) > first);

    const impact = try impactJsonAlloc(a, handle, "{\"table\":\"orgs\",\"key\":\"org:1\",\"traversal\":\"transitive\",\"limit\":10}");
    defer a.free(impact);
    try std.testing.expect(std.mem.indexOf(u8, impact, "\"key\":\"doc:a\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, impact, "\"complete\":true") != null);

    // Generated-data cycles across tables are rejected at admission.
    var orgs_handle: ?*anyopaque = null;
    try std.testing.expectEqual(h.capi.ErrorCode.ok, tables.antfly_db_open_table(id, .fromSlice("orgs"), &orgs_handle));
    defer api.antfly_db_close(orgs_handle);
    const orgsum =
        \\{"name":"orgsum","kind":"asset","field":"voice","content_type":"text/plain",
        \\ "producer":{"type":"generator","config":{"provider":"antfly","model":"test-generator"}},
        \\ "context_sources":{"root":{"query":{"table":"default","filter_query":{"field":"org","term":{"$source":"/org"}}},"fields":["_artifacts.rootsum"]}}}
    ;
    try std.testing.expectEqual(h.capi.ErrorCode.ok, api.antfly_db_add_enrichment_json(orgs_handle, .fromSlice(orgsum)));
    const rootsum =
        \\{"name":"rootsum","kind":"asset","field":"body","content_type":"text/plain",
        \\ "producer":{"type":"generator","config":{"provider":"antfly","model":"test-generator"}},
        \\ "context_sources":{"orgs":{"document":{"table":"orgs","key_from":"/org"},"fields":["_artifacts.orgsum"]}}}
    ;
    {
        // Discovery found the table identity but could not admit its DB.
        // A missing producer must not turn a cycle into an apparent leaf.
        const table = handle.embedded_tables.get("orgs").?;
        handle.context_directory.withdraw(table);
        defer handle.context_directory.publish(handle.alloc, table) catch unreachable;
        const discovered = handle.embedded_tables_discovered;
        handle.embedded_tables_discovered = true;
        defer handle.embedded_tables_discovered = discovered;
        try std.testing.expectEqual(h.capi.ErrorCode.busy, api.antfly_db_add_enrichment_json(id, .fromSlice(rootsum)));
        try std.testing.expect(handle.db.core.index_manager.getEnrichment(.asset, "rootsum") == null);
    }
    try std.testing.expectEqual(h.capi.ErrorCode.invalid_argument, api.antfly_db_add_enrichment_json(id, .fromSlice(rootsum)));
    try std.testing.expect(handle.db.core.index_manager.getEnrichment(.asset, "rootsum") == null);

    // The nested index shorthand must reject the same cycle before
    // changing either table's catalog.
    const nested =
        \\{"name":"text","kind":"full_text","config_json":{"enrichments":[
    ++ rootsum ++ "]}}";
    try std.testing.expectEqual(h.capi.ErrorCode.invalid_argument, api.antfly_db_add_index_json(id, .fromSlice(nested)));
    try std.testing.expect(handle.db.core.index_manager.getEnrichment(.asset, "rootsum") == null);
    try std.testing.expect(handle.db.core.index_manager.get("text") == null);

    // The two revisions of org:1 both have retained publications.
    if (std.mem.indexOf(u8, impact, "\"historical\":true") == null) return error.MissingHistoricalVersion;
    try std.testing.expectEqual(1, std.mem.count(u8, impact, "\"historical\":false"));
}

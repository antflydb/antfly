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

//! Context-source reads served by a resident DB.
//!
//! `ownTable` serves the DB's own table identity and refuses every other one
//! (`ContextSourceTableUnavailable`): a single DB has no authority to read
//! foreign tables. Hosts with a table registry compose `Registry`, which maps
//! table identities to resident DBs (embedded Lite) or install their own
//! routing reader (the distributed server's `TableReadSource`).
//!
//! Reads use the DB's public read path, so TTL visibility and row policies
//! apply exactly as for any other reader of the table.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const Allocator = std.mem.Allocator;
const context_resolution = @import("enrichment/context_resolution.zig");
const context_sources = @import("enrichment/context_sources.zig");
const graph_mod = @import("../../graph/graph.zig");

/// Storage-engine evaluation of a lowered context row filter (the same
/// per-document matcher stored scans use).
pub const row_filter: context_sources.RowFilter = .{ .matches_fn = matchesRowFilter };

fn matchesRowFilter(_: ?*anyopaque, alloc: Allocator, filter: std.json.Value, key: []const u8, row: std.json.Value) anyerror!bool {
    return @import("query/graph_exec.zig").jsonDocMatchesPatternFilter(alloc, key, row, filter);
}

/// One immutable host installation. The DB and each live enrichment
/// bundle hold a reference. A topology refresh never invalidates an
/// in-flight read or accumulates a list of retired routing handles.
pub const Installed = struct {
    alloc: Allocator,
    refs: std.atomic.Value(usize) = .init(1),
    identities: []u8,
    table_id: []const u8,
    reader: context_resolution.Reader,
    remote: ?RemoteReader = null,

    pub fn create(alloc: Allocator, table_id: []const u8, base: context_resolution.Reader, source: ?ReadSource) !*Installed {
        const installed = try alloc.create(Installed);
        errdefer alloc.destroy(installed);
        // An external reader may be anonymous. Local notice routing still
        // uses the installed table identity. Pin both for the same lifetime.
        const shared = std.mem.eql(u8, table_id, base.own_table_id);
        const storage = if (shared) try alloc.dupe(u8, table_id) else try std.mem.concat(alloc, u8, &.{ table_id, base.own_table_id });
        const id = storage[0..table_id.len];
        installed.* = .{ .alloc = alloc, .identities = storage, .table_id = id, .reader = base };
        installed.reader.own_table_id = if (shared) id else storage[id.len..];
        if (source) |route| {
            installed.remote = .{ .source = route, .own_table_id = id };
            installed.reader = installed.remote.?.reader();
        }
        return installed;
    }

    pub fn retain(self: *Installed) *Installed {
        _ = self.refs.fetchAdd(1, .monotonic);
        return self;
    }

    pub fn release(self: *Installed) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        self.alloc.free(self.identities);
        self.alloc.destroy(self);
    }
};

pub fn ownTable(comptime DB: type, owner: *std.atomic.Value(?*anyopaque), own_table_id: []const u8) context_resolution.Reader {
    const Impl = Adapter(DB);
    return .{
        .ptr = owner,
        .own_table_id = own_table_id,
        .lookup_fn = Impl.lookupOwn,
        .query_fn = Impl.queryOwn,
        .scan_fn = Impl.scanOwn,
        .row_filter = row_filter,
        .frontier_fn = Impl.frontierOwn,
        .edges_fn = Impl.edgesOwn,
        .artifacts_fn = Impl.artifactsOwn,
        .search_fn = Impl.searchOwn,
    };
}

pub fn Adapter(comptime DB: type) type {
    return struct {
        fn lookupOwn(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, key: []const u8) anyerror!?[]u8 {
            const db = try ownDb(ptr, table_id);
            return lookup(db, alloc, key);
        }

        fn queryOwn(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, filter: []const u8, offset: u32, limit: u32) anyerror!context_resolution.Page {
            const db = try ownDb(ptr, table_id);
            return query(db, alloc, filter, offset, limit);
        }

        fn scanOwn(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, filter: []const u8, after: []const u8, limit: u32) anyerror!context_resolution.Page {
            return queryPage(try ownDb(ptr, table_id), alloc, filter, 0, after, limit);
        }

        fn frontierOwn(ptr: *anyopaque, alloc: Allocator, table_id: []const u8) anyerror![]u8 {
            const db = try ownDb(ptr, table_id);
            return frontier(db, alloc);
        }

        fn edgesOwn(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, graph_index: []const u8, node: []const u8, types: []const []const u8, direction: context_sources.GraphSpec.Direction, options: context_resolution.EdgeOptions) anyerror![]context_resolution.Edge {
            const db = try ownDb(ptr, table_id);
            return edges(db, alloc, graph_index, node, types, direction, options);
        }

        fn artifactsOwn(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, key: []const u8, names: []const []const u8) anyerror![]u8 {
            const db = try ownDb(ptr, table_id);
            return artifacts(db, alloc, key, names);
        }

        pub fn artifacts(db: *DB, alloc: Allocator, key: []const u8, names: []const []const u8) ![]u8 {
            return @import("context_dependency_db.zig").artifactValuesJsonAlloc(alloc, db.core.store, db.core.index_manager, key, names);
        }

        fn searchOwn(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, q: context_resolution.SearchQuery) anyerror!context_resolution.Page {
            const db = try ownDb(ptr, table_id);
            return search(db, alloc, q);
        }

        /// Explicitly written edges, plus field-derived and generated edges
        /// when `include_generated` (their changes are observed through the
        /// graph edge artifacts staged by commits and generated records).
        pub fn edges(db: *DB, alloc: Allocator, graph_index: []const u8, node: []const u8, types: []const []const u8, direction: context_sources.GraphSpec.Direction, options: context_resolution.EdgeOptions) ![]context_resolution.Edge {
            const limit = options.limit;
            var out = std.ArrayListUnmanaged(context_resolution.Edge).empty;
            errdefer {
                for (out.items) |e| {
                    alloc.free(e.edge_type);
                    alloc.free(e.neighbor);
                }
                out.deinit(alloc);
            }
            var policy = try db.local_execution.row_policy_gate.enterRawRead();
            defer policy.release();
            try db.lockApplySharedForGraphRead();
            defer db.core.unlockApplyShared();
            const entry = db.core.index_manager.graphIndex(graph_index) orelse return error.ContextGraphUnavailable;
            const dir: graph_mod.EdgeDirection = switch (direction) {
                .out => .out,
                .in => .in,
                .both => .both,
            };
            const now = entry.index.clock.nowRealtimeNs();
            var read = try entry.index.beginEdgeReadContext(dir);
            defer read.deinit();
            var cursor: ?graph_mod.EdgeScanCursor = null;
            defer if (cursor) |*c| c.deinit(alloc);
            var scanned: usize = 0;
            while (out.items.len < limit) {
                var page = try read.getPage(alloc, node, types, cursor, .{ .max_edges = if (options.include_generated) @min(256, limit - out.items.len) else 256, .max_owned_bytes = 512 * 1024, .max_scanned_rows = 4096 }, now, null);
                defer graph_mod.GraphIndex.freeEdges(alloc, page.edges);
                defer if (page.next_cursor) |*next| next.deinit(alloc);
                scanned += page.scanned_rows;
                for (page.edges) |edge| {
                    if (!options.include_generated and (edge.artifact_derived or edge.field_derived)) continue;
                    if (out.items.len >= limit) break;
                    const outgoing = std.mem.eql(u8, edge.source, node) and direction != .in;
                    const neighbor = if (outgoing) edge.target else edge.source;
                    try out.ensureUnusedCapacity(alloc, 1);
                    const t = try alloc.dupe(u8, edge.edge_type);
                    errdefer alloc.free(t);
                    out.appendAssumeCapacity(.{ .edge_type = t, .neighbor = try alloc.dupe(u8, neighbor), .outgoing = outgoing });
                }
                if (cursor) |*c| c.deinit(alloc);
                cursor = page.next_cursor;
                page.next_cursor = null;
                if (cursor == null or out.items.len == limit) break;
                if (scanned >= 64 * 4096) return error.ContextBudgetExceeded;
            }
            try policy.checkAt(@intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s)));
            return out.toOwnedSlice(alloc);
        }

        /// Ranked retrieval: full-text relevance (`match`) or dense k-NN.
        pub fn search(db: *DB, alloc: Allocator, q: context_resolution.SearchQuery) !context_resolution.Page {
            var result = if (q.vector.len != 0)
                try db.search(alloc, .{ .index_name = q.vector_index, .dense = .{ .vector = q.vector, .k = q.k }, .limit = q.k, .include_stored = true, .include_all_fields = true })
            else
                try db.search(alloc, .{ .full_text = .{ .match = .{ .field = q.text_field, .text = q.text } }, .limit = q.k, .include_stored = true, .include_all_fields = true });
            defer result.deinit();
            return copyHits(db, alloc, result.hits, true);
        }

        fn copyHits(db: *DB, alloc: Allocator, hits: anytype, exhausted: bool) !context_resolution.Page {
            var rows = try std.ArrayListUnmanaged(context_resolution.Row).initCapacity(alloc, hits.len);
            errdefer {
                for (rows.items) |row| {
                    alloc.free(row.key);
                    alloc.free(row.value);
                }
                rows.deinit(alloc);
            }
            for (hits) |hit| {
                const value = if (hit.stored_data) |data| try alloc.dupe(u8, data) else (try db.get(alloc, hit.id)) orelse continue;
                errdefer alloc.free(value);
                rows.appendAssumeCapacity(.{ .key = try alloc.dupe(u8, hit.id), .value = value });
            }
            return .{ .rows = try rows.toOwnedSlice(alloc), .exhausted = exhausted };
        }

        fn ownDb(ptr: *anyopaque, table_id: []const u8) !*DB {
            const owner: *std.atomic.Value(?*anyopaque) = @ptrCast(@alignCast(ptr));
            const db: *DB = @ptrCast(@alignCast(owner.load(.acquire) orelse return error.ContextSourceTableUnavailable));
            if (table_id.len != 0) {
                db.core.lockApplyShared();
                defer db.core.unlockApplyShared();
                if (!std.mem.eql(u8, table_id, db.contextSourceTableId())) return error.ContextSourceTableUnavailable;
            }
            return db;
        }

        pub fn lookup(db: *DB, alloc: Allocator, key: []const u8) !?[]u8 {
            return db.get(alloc, key);
        }

        pub fn query(db: *DB, alloc: Allocator, envelope: []const u8, offset: u32, limit: u32) !context_resolution.Page {
            return queryPage(db, alloc, envelope, offset, "", limit);
        }

        fn queryPage(db: *DB, alloc: Allocator, envelope: []const u8, offset: u32, after: []const u8, limit: u32) !context_resolution.Page {
            const filters = try context_resolution.queryFilters(alloc, envelope);
            const search_filter = filters.search orelse return error.InvalidContextBinding;
            const scan_filter = filters.scan;
            // Once a table scan starts it stays in primary-key order even
            // if a text index becomes available between pages.
            if (after.len != 0) return scanPage(db, alloc, scan_filter, 0, after, limit);
            // Range-only predicates: the storage-evaluated scan filter is the
            // range-aware path (columnar block pruning on relational tables).
            const has_text_pushdown = std.mem.indexOf(u8, search_filter, "\"match\"") != null;
            if (!has_text_pushdown and scan_filter.len != 0) return scanPage(db, alloc, scan_filter, offset, "", limit);
            return queryIndexed(db, alloc, search_filter, offset, limit) catch |err| switch (err) {
                // No full-text index can serve the prefilter: fall back to a
                // filtered table scan. Resolution bounds it by the declared
                // candidate budget and verifies every row exactly.
                error.UnsupportedQueryRequest => scanPage(db, alloc, scan_filter, offset, "", limit),
                else => err,
            };
        }

        fn scanPage(db: *DB, alloc: Allocator, filter: []const u8, offset: u32, after: []const u8, limit: u32) !context_resolution.Page {
            const Collect = struct {
                alloc: Allocator,
                rows: std.ArrayListUnmanaged(context_resolution.Row) = .empty,
                skip: u32,
                limit: u32,
                more: bool = false,
                fn visit(raw: ?*anyopaque, entry: @import("types.zig").ScanVisitEntry) anyerror!void {
                    const c: *@This() = @ptrCast(@alignCast(raw.?));
                    const doc = entry.document_json orelse return;
                    if (c.skip > 0) {
                        c.skip -= 1;
                        return;
                    }
                    if (c.rows.items.len >= c.limit) {
                        c.more = true;
                        return error.Canceled;
                    }
                    try c.rows.ensureUnusedCapacity(c.alloc, 1);
                    const key = try c.alloc.dupe(u8, entry.id);
                    errdefer c.alloc.free(key);
                    c.rows.appendAssumeCapacity(.{ .key = key, .value = try c.alloc.dupe(u8, doc) });
                }
            };
            var collect = Collect{ .alloc = alloc, .skip = offset, .limit = limit };
            errdefer {
                for (collect.rows.items) |row| {
                    alloc.free(row.key);
                    alloc.free(row.value);
                }
                collect.rows.deinit(alloc);
            }
            db.scanVisit(alloc, after, "", .{ .include_documents = true, .filter_query_json = filter, .resume_from_key = after.len != 0 }, .{ .context = &collect, .visit = Collect.visit }) catch |err| switch (err) {
                error.Canceled => if (!collect.more) return err,
                else => return err,
            };
            return .{ .rows = try collect.rows.toOwnedSlice(alloc), .exhausted = !collect.more };
        }

        fn queryIndexed(db: *DB, alloc: Allocator, filter: []const u8, offset: u32, limit: u32) !context_resolution.Page {
            var result = try db.search(alloc, .{
                .filter_query_json = filter,
                .limit = limit,
                .offset = offset,
                .include_stored = true,
                .include_all_fields = true,
            });
            defer result.deinit();
            const exhausted = result.hits.len < limit or
                (result.total_hits_relation == .exact and @as(u64, offset) + result.hits.len >= result.total_hits);
            var page = try copyHits(db, alloc, result.hits, exhausted);
            page.indexed_rows = @intCast(result.hits.len);
            return page;
        }

        /// The local commit sequence is a position only within one process:
        /// replicas number derived records independently, so a replicated
        /// table reports no scalar frontier (`require_current` reads use the
        /// per-group delivery barrier instead).
        pub fn frontier(db: *DB, alloc: Allocator) ![]u8 {
            if (db.core.index_manager.context_replication != null) return alloc.dupe(u8, "");
            return std.fmt.allocPrint(alloc, "seq:{d}", .{db.core.nextDerivedSequence()});
        }
    };
}

/// The owning runtime pins its own DB. Foreign targets must stay pinned
/// for the full operation, including failed and cancelled reads.
pub fn Registry(comptime DB: type) type {
    return struct {
        ptr: *anyopaque,
        own: *DB,
        own_table_id: []const u8,
        own_name: []const u8,
        resolve_fn: *const fn (ptr: *anyopaque, table_id: []const u8) ?Target,
        /// A local host can record the primary row image without negotiating
        /// a replicated protocol. Preserve the choice on every catalog bind.
        capture_document_rows: bool = false,
        /// Host query engine for snapshot sources declaring a full public
        /// `QueryRequest` (parsing it needs the API layer).
        request_fn: ?*const fn (ptr: *anyopaque, alloc: Allocator, db: *DB, name: []const u8, request_json: []const u8, k: u32) anyerror!context_resolution.Page = null,

        pub const Target = struct {
            db: *DB,
            name: []const u8,
            pin: ?struct { lock: *std.Io.RwLock, io: std.Io } = null,

            pub fn release(self: Target) void {
                if (self.pin) |pin| pin.lock.unlockShared(pin.io);
            }
        };

        const Self = @This();
        const Impl = Adapter(DB);

        pub fn reader(self: *Self) context_resolution.Reader {
            return .{ .ptr = self, .own_table_id = self.own_table_id, .capture_document_rows = self.capture_document_rows, .lookup_fn = lookupImpl, .query_fn = queryImpl, .scan_fn = scanImpl, .row_filter = row_filter, .frontier_fn = frontierImpl, .edges_fn = edgesImpl, .search_fn = searchImpl, .artifacts_fn = artifactsImpl, .request_fn = if (self.request_fn != null) requestImpl else null };
        }

        fn requestImpl(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, request_json: []const u8, k: u32) anyerror!context_resolution.Page {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const lease = try self.target(table_id);
            defer lease.release();
            return self.request_fn.?(self.ptr, alloc, lease.db, lease.name, request_json, k);
        }

        fn target(self: *Self, table_id: []const u8) !Target {
            if (table_id.len == 0 or std.mem.eql(u8, table_id, self.own_table_id)) return .{ .db = self.own, .name = self.own_name };
            return self.resolve_fn(self.ptr, table_id) orelse error.ContextSourceTableUnavailable;
        }

        fn lookupImpl(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, key: []const u8) anyerror!?[]u8 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const lease = try self.target(table_id);
            defer lease.release();
            return Impl.lookup(lease.db, alloc, key);
        }

        fn queryImpl(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, filter: []const u8, offset: u32, limit: u32) anyerror!context_resolution.Page {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const lease = try self.target(table_id);
            defer lease.release();
            return Impl.query(lease.db, alloc, filter, offset, limit);
        }

        fn scanImpl(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, filter: []const u8, after: []const u8, limit: u32) anyerror!context_resolution.Page {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const lease = try self.target(table_id);
            defer lease.release();
            return Impl.queryPage(lease.db, alloc, filter, 0, after, limit);
        }

        fn edgesImpl(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, graph_index: []const u8, node: []const u8, types: []const []const u8, direction: context_sources.GraphSpec.Direction, options: context_resolution.EdgeOptions) anyerror![]context_resolution.Edge {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const lease = try self.target(table_id);
            defer lease.release();
            return Impl.edges(lease.db, alloc, graph_index, node, types, direction, options);
        }

        fn artifactsImpl(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, key: []const u8, names: []const []const u8) anyerror![]u8 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const lease = try self.target(table_id);
            defer lease.release();
            return Impl.artifacts(lease.db, alloc, key, names);
        }

        fn searchImpl(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, q: context_resolution.SearchQuery) anyerror!context_resolution.Page {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const lease = try self.target(table_id);
            defer lease.release();
            return Impl.search(lease.db, alloc, q);
        }

        fn frontierImpl(ptr: *anyopaque, alloc: Allocator, table_id: []const u8) anyerror![]u8 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const lease = try self.target(table_id);
            defer lease.release();
            return Impl.frontier(lease.db, alloc);
        }
    };
}

/// Host read capability for distributed tables: rows of other tables, and
/// of other shards of this table, served by the host's routed read path
/// (scatter-gather across every group). Crosses the storage boundary, so
/// errors travel by name.
pub const ReadSource = struct {
    const Methods = struct {
        lookup: *const fn (ptr: *anyopaque, alloc: Allocator, table_id: []const u8, key: []const u8) anyerror!?[]u8,
        query: *const fn (ptr: *anyopaque, alloc: Allocator, table_id: []const u8, envelope: []const u8, offset: u32, limit: u32) anyerror!context_resolution.Page,
        request: *const fn (ptr: *anyopaque, alloc: Allocator, table_id: []const u8, request_json: []const u8, k: u32) anyerror!context_resolution.Page,
        scan: *const fn (ptr: *anyopaque, alloc: Allocator, table_id: []const u8, envelope: []const u8, after: []const u8, limit: u32) anyerror!context_resolution.Page,
        edges: *const fn (ptr: *anyopaque, alloc: Allocator, table_id: []const u8, graph_index: []const u8, node: []const u8, types: []const []const u8, direction: context_sources.GraphSpec.Direction, options: context_resolution.EdgeOptions) anyerror![]context_resolution.Edge,
        artifacts: *const fn (ptr: *anyopaque, alloc: Allocator, table_id: []const u8, key: []const u8, names: []const []const u8) anyerror![]u8,
        artifact_inputs: *const fn (ptr: *anyopaque, alloc: Allocator, table_id: []const u8, key: []const u8, names: []const []const u8) anyerror![]u8,
        artifact_inputs_ready: *const fn (ptr: *anyopaque, alloc: Allocator) anyerror!bool,
        row_evidence_ready: *const fn (ptr: *anyopaque, alloc: Allocator) anyerror!bool,
        artifact_input_row_evidence: *const fn (ptr: *anyopaque, alloc: Allocator, table_id: []const u8, key: []const u8, names: []const []const u8) anyerror![]u8,
        inherited_rows_ready: *const fn (ptr: *anyopaque, alloc: Allocator) anyerror!bool,
        statement_audience_ready: *const fn (ptr: *anyopaque, alloc: Allocator) anyerror!bool,
    };
    const NativeBoundary = @import("../named_callback.zig").Boundary(Methods);
    callback_dispatch: @import("../named_callback.zig").Dispatch = NativeBoundary.local_dispatch,
    ptr: *anyopaque,
    lookup_fn: @FieldType(Methods, "lookup"),
    query_fn: @FieldType(Methods, "query"),
    request_fn: @FieldType(Methods, "request"),
    scan_fn: @FieldType(Methods, "scan"),
    edges_fn: @FieldType(Methods, "edges"),
    artifacts_fn: @FieldType(Methods, "artifacts"),
    artifact_inputs_fn: ?@FieldType(Methods, "artifact_inputs") = null,
    artifact_inputs_ready_fn: ?@FieldType(Methods, "artifact_inputs_ready") = null,
    row_evidence_ready_fn: ?@FieldType(Methods, "row_evidence_ready") = null,
    artifact_input_row_evidence_fn: ?@FieldType(Methods, "artifact_input_row_evidence") = null,
    inherited_rows_ready_fn: ?@FieldType(Methods, "inherited_rows_ready") = null,
    statement_audience_ready_fn: ?@FieldType(Methods, "statement_audience_ready") = null,

    fn lookup(self: ReadSource, alloc: Allocator, table_id: []const u8, key: []const u8) !?[]u8 {
        return NativeBoundary.call("lookup", self.callback_dispatch, self.lookup_fn, .{ self.ptr, alloc, table_id, key });
    }
    fn query(self: ReadSource, alloc: Allocator, table_id: []const u8, envelope: []const u8, offset: u32, limit: u32) !context_resolution.Page {
        return NativeBoundary.call("query", self.callback_dispatch, self.query_fn, .{ self.ptr, alloc, table_id, envelope, offset, limit });
    }
    fn request(self: ReadSource, alloc: Allocator, table_id: []const u8, request_json: []const u8, k: u32) !context_resolution.Page {
        return NativeBoundary.call("request", self.callback_dispatch, self.request_fn, .{ self.ptr, alloc, table_id, request_json, k });
    }
    fn scan(self: ReadSource, alloc: Allocator, table_id: []const u8, envelope: []const u8, after: []const u8, limit: u32) !context_resolution.Page {
        return NativeBoundary.call("scan", self.callback_dispatch, self.scan_fn, .{ self.ptr, alloc, table_id, envelope, after, limit });
    }
    fn edges(self: ReadSource, alloc: Allocator, table_id: []const u8, graph_index: []const u8, node: []const u8, types: []const []const u8, direction: context_sources.GraphSpec.Direction, options: context_resolution.EdgeOptions) ![]context_resolution.Edge {
        return NativeBoundary.call("edges", self.callback_dispatch, self.edges_fn, .{ self.ptr, alloc, table_id, graph_index, node, types, direction, options });
    }
    fn artifacts(self: ReadSource, alloc: Allocator, table_id: []const u8, key: []const u8, names: []const []const u8) ![]u8 {
        return NativeBoundary.call("artifacts", self.callback_dispatch, self.artifacts_fn, .{ self.ptr, alloc, table_id, key, names });
    }

    fn artifactInputs(self: ReadSource, alloc: Allocator, table_id: []const u8, key: []const u8, names: []const []const u8) ![]u8 {
        const capture = self.artifact_inputs_fn orelse return error.ContextArtifactsUnavailable;
        return NativeBoundary.call("artifact_inputs", self.callback_dispatch, capture, .{ self.ptr, alloc, table_id, key, names });
    }

    fn artifactInputsReady(self: ReadSource, alloc: Allocator) !bool {
        const ready = self.artifact_inputs_ready_fn orelse return false;
        return NativeBoundary.call("artifact_inputs_ready", self.callback_dispatch, ready, .{ self.ptr, alloc });
    }

    fn rowEvidenceReady(self: ReadSource, alloc: Allocator) !bool {
        const ready = self.row_evidence_ready_fn orelse return false;
        return NativeBoundary.call("row_evidence_ready", self.callback_dispatch, ready, .{ self.ptr, alloc });
    }
    fn artifactInputRowEvidence(self: ReadSource, alloc: Allocator, table_id: []const u8, key: []const u8, names: []const []const u8) ![]u8 {
        const capture = self.artifact_input_row_evidence_fn orelse return error.ContextArtifactsUnavailable;
        return NativeBoundary.call("artifact_input_row_evidence", self.callback_dispatch, capture, .{ self.ptr, alloc, table_id, key, names });
    }

    fn inheritedRowsReady(self: ReadSource, alloc: Allocator) !bool {
        const ready = self.inherited_rows_ready_fn orelse return false;
        return NativeBoundary.call("inherited_rows_ready", self.callback_dispatch, ready, .{ self.ptr, alloc });
    }

    fn statementAudienceReady(self: ReadSource, alloc: Allocator) !bool {
        const ready = self.statement_audience_ready_fn orelse return false;
        return NativeBoundary.call("statement_audience_ready", self.callback_dispatch, ready, .{ self.ptr, alloc });
    }
};

/// Resolution reader over a `ReadSource`. Every table, the own one included,
/// is read through the host (a shard holds only part of its table): point
/// lookups, key-cursor scans with the storage filter pushed down, graph
/// adjacency and artifact values from the group owning the key, and ranked
/// retrieval as a QueryRequest (the search shorthands are expressed as one).
pub const RemoteReader = struct {
    source: ReadSource,
    own_table_id: []const u8,

    pub fn reader(self: *RemoteReader) context_resolution.Reader {
        const negotiated = self.source.artifact_inputs_ready_fn != null and self.source.artifact_inputs_fn != null;
        const rows = negotiated and self.source.artifact_input_row_evidence_fn != null and self.source.inherited_rows_ready_fn != null;
        return .{
            .ptr = self,
            .own_table_id = self.own_table_id,
            .lookup_fn = lookupImpl,
            .query_fn = queryImpl,
            .scan_fn = scanImpl,
            .request_fn = requestImpl,
            .search_fn = searchImpl,
            .edges_fn = edgesImpl,
            .artifacts_fn = artifactsImpl,
            .artifact_inputs_fn = if (negotiated) artifactInputsImpl else null,
            .artifact_inputs_ready_fn = if (negotiated) artifactInputsReady else null,
            .row_evidence_ready_fn = if (self.source.row_evidence_ready_fn != null) rowEvidenceReady else null,
            .artifact_input_row_evidence_fn = if (rows) artifactInputRowEvidenceImpl else null,
            .inherited_rows_ready_fn = if (rows) inheritedRowsReady else null,
            .statement_audience_ready_fn = if (self.source.statement_audience_ready_fn != null) statementAudienceReady else null,
            .row_filter = row_filter,
        };
    }

    pub fn readerWithArtifactInputs(self: *RemoteReader) context_resolution.Reader {
        var result = self.reader();
        result.artifact_inputs_fn = artifactInputsImpl;
        result.artifact_inputs_ready_fn = null;
        return result;
    }

    fn artifactInputsReady(ptr: *anyopaque, alloc: Allocator) anyerror!bool {
        const self: *RemoteReader = @ptrCast(@alignCast(ptr));
        return self.source.artifactInputsReady(alloc);
    }

    fn inheritedRowsReady(ptr: *anyopaque, alloc: Allocator) anyerror!bool {
        const self: *RemoteReader = @ptrCast(@alignCast(ptr));
        return self.source.inheritedRowsReady(alloc);
    }

    fn statementAudienceReady(ptr: *anyopaque, alloc: Allocator) anyerror!bool {
        const self: *RemoteReader = @ptrCast(@alignCast(ptr));
        return self.source.statementAudienceReady(alloc);
    }

    fn rowEvidenceReady(ptr: *anyopaque, alloc: Allocator) anyerror!bool {
        const self: *RemoteReader = @ptrCast(@alignCast(ptr));
        return self.source.rowEvidenceReady(alloc);
    }

    fn target(self: *RemoteReader, table_id: []const u8) []const u8 {
        return if (table_id.len == 0) self.own_table_id else table_id;
    }

    fn lookupImpl(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, key: []const u8) anyerror!?[]u8 {
        const self: *RemoteReader = @ptrCast(@alignCast(ptr));
        return self.source.lookup(alloc, self.target(table_id), key);
    }

    fn queryImpl(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, envelope: []const u8, offset: u32, limit: u32) anyerror!context_resolution.Page {
        const self: *RemoteReader = @ptrCast(@alignCast(ptr));
        return self.source.query(alloc, self.target(table_id), envelope, offset, limit);
    }

    fn scanImpl(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, envelope: []const u8, after: []const u8, limit: u32) anyerror!context_resolution.Page {
        const self: *RemoteReader = @ptrCast(@alignCast(ptr));
        return self.source.scan(alloc, self.target(table_id), envelope, after, limit);
    }

    fn requestImpl(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, request_json: []const u8, k: u32) anyerror!context_resolution.Page {
        const self: *RemoteReader = @ptrCast(@alignCast(ptr));
        return self.source.request(alloc, self.target(table_id), request_json, k);
    }

    /// Search shorthands as QueryRequests: full-text relevance as a `match`
    /// in `full_text_search`, dense k-NN as a precomputed `embeddings` entry.
    fn searchImpl(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, q: context_resolution.SearchQuery) anyerror!context_resolution.Page {
        const self: *RemoteReader = @ptrCast(@alignCast(ptr));
        const request_json = if (q.vector.len != 0) blk: {
            var out: std.Io.Writer.Allocating = .init(alloc);
            errdefer out.deinit();
            var stream: std.json.Stringify = .{ .writer = &out.writer, .options = .{} };
            try stream.beginObject();
            try stream.objectField("embeddings");
            try stream.beginObject();
            try stream.objectField(q.vector_index);
            try stream.write(q.vector);
            try stream.endObject();
            try stream.objectField("indexes");
            try stream.write(&[_][]const u8{q.vector_index});
            try stream.objectField("limit");
            try stream.write(q.k);
            try stream.endObject();
            break :blk try out.toOwnedSlice();
        } else try std.json.Stringify.valueAlloc(alloc, .{ .full_text_search = .{ .match = q.text, .field = q.text_field }, .limit = q.k }, .{});
        defer alloc.free(request_json);
        return self.source.request(alloc, self.target(table_id), request_json, q.k);
    }

    fn edgesImpl(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, graph_index: []const u8, node: []const u8, types: []const []const u8, direction: context_sources.GraphSpec.Direction, options: context_resolution.EdgeOptions) anyerror![]context_resolution.Edge {
        const self: *RemoteReader = @ptrCast(@alignCast(ptr));
        return self.source.edges(alloc, self.target(table_id), graph_index, node, types, direction, options);
    }

    fn artifactsImpl(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, key: []const u8, names: []const []const u8) anyerror![]u8 {
        const self: *RemoteReader = @ptrCast(@alignCast(ptr));
        return self.source.artifacts(alloc, self.target(table_id), key, names);
    }

    fn artifactInputsImpl(ptr: *anyopaque, a: Allocator, table_id: []const u8, key: []const u8, names: []const []const u8) anyerror!context_resolution.CapturedArtifactInputs {
        const self: *RemoteReader = @ptrCast(@alignCast(ptr));
        const raw = try self.source.artifactInputs(a, self.target(table_id), key, names);
        defer a.free(raw);
        const wire = @import("context_host_wire.zig");
        const capture = try record_reader.parseFromSliceLeaky(wire.CapturedArtifactInputs, a, raw, .{ .allocate = .alloc_always });
        return capture.resolved();
    }

    fn artifactInputRowEvidenceImpl(ptr: *anyopaque, a: Allocator, table_id: []const u8, key: []const u8, names: []const []const u8) anyerror!context_resolution.CapturedArtifactInputs {
        const self: *RemoteReader = @ptrCast(@alignCast(ptr));
        const raw = self.source.artifactInputRowEvidence(a, self.target(table_id), key, names) catch |err| switch (err) {
            // Older source owners understand the original capture control.
            error.InvalidArgument, error.InvalidEnumTag, error.UnknownField, error.UnexpectedHttpStatus => return artifactInputsImpl(ptr, a, table_id, key, names),
            else => return err,
        };
        defer a.free(raw);
        const wire = @import("context_host_wire.zig");
        const store = @import("enrichment/context_dependency_store.zig");
        const capture = try record_reader.parseFromSliceLeaky(wire.CapturedArtifactRowEvidence, a, raw, .{ .allocate = .alloc_always });
        var resolved = capture.capture.resolved();
        if (capture.rows) |rows| {
            if (!resolved.complete) return error.InvalidDependencyState;
            resolved.inherited_rows = try store.decodeInheritedRows(a, rows, resolved.inherited_source_table_ids);
        }
        return resolved;
    }
};

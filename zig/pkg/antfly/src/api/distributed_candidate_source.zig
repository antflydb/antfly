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

//! Cross-shard candidate blocking for entity resolution (see zig/RESOLUTION.md).
//!
//! The storage resolution worker resolves a document's mentions against an
//! entity table that may live on other shards. It does its blocking through the
//! `db_mod.CandidateSource` seam, which is local-only by default (the worker's
//! own store). `DistributedCandidateSource` implements that seam over the api
//! layer's routing-aware `TableReadSource`, so blocking queries (exact key,
//! label-prefix scan, vector nearest) fan out to whichever shard owns the
//! entity and resolve either locally or via HTTP — reusing all the existing
//! group routing instead of re-deriving it.
//!
//! It is injected at DB construction by the serving layer when a resolver
//! declares a `candidate_search` mode; storage never imports the api layer.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const db_mod = @import("antfly_local_sources").storage_db_selected_root.db;
const raft_mod = @import("../raft/mod.zig");
const table_reads = @import("antfly_local_sources").api_table_read_source;

const CandidateSource = db_mod.CandidateSource;

/// Adapts the api layer's `TableReadSource` (routing-aware lookup/scan/query) to
/// the storage worker's `CandidateSource` seam. Holds only borrowed handles, so
/// it must not outlive the read source it wraps.
pub const DistributedCandidateSource = struct {
    const ManagedEmbedder = @import("antfly_local_sources").inference_managed_embedder.ManagedEmbedder;
    reads: table_reads.TableReadSource,
    // Writes originate in the source table, but name_embedding belongs to
    // the same physical entity table as the candidate index.
    entity_embedder: ?struct {
        ptr: *anyopaque,
        open: *const fn (*anyopaque, std.mem.Allocator, []const u8) anyerror!ManagedEmbedder,
    } = null,
    io: ?std.Io = null,
    request_context: ?@import("antfly_local_sources").storage_db_enrichment_asset_producer.InvocationContext = null,
    /// Consult current serving configuration at execution, including provider
    /// replacement, process-isolated inference endpoints and the keystore.
    producer_options: ?struct {
        ptr: *anyopaque,
        get: *const fn (*anyopaque) @import("antfly_local_sources").asset_producer_runtime.Runtime.Options,
    } = null,
    catalog_binding: ?@import("antfly_local_sources").system_catalog_domain.BindingSource = null,
    /// Read consistency for blocking queries. Resolution runs leader-only, so
    /// `read_index` keeps candidates consistent with committed writes; callers
    /// can relax this to `stale` to trade freshness for latency.
    consistency: raft_mod.ReadConsistency = .read_index,
    /// A resolver holds its work turn while calling this adapter. Bound reads
    /// so owner transitions can finish instead of waiting on a callback that
    /// is itself waiting for that owner. Expiry retries the entire turn.
    read_timeout_ns: u64 = 5 * std.time.ns_per_s,

    /// Serving callers supply a request-owned, authorized predicate for each
    /// pinned physical table. Background replay retains its independent grants.
    read_filter: ?struct {
        ptr: *anyopaque,
        get: *const fn (*anyopaque, std.mem.Allocator, []const u8) anyerror![]const u8,
        confirm: *const fn (*anyopaque) anyerror!void,
    } = null,

    fn confirmRead(self: *const @This()) !void {
        if (self.read_filter) |policy| try policy.confirm(policy.ptr);
    }

    /// Point, bulk and ranked reads all bind the physical table's own grant.
    /// Derive after binding so candidate selectors survive but cached predicate
    /// results or authorization from a previous operation cannot carry over.
    fn queryCandidates(self: *@This(), a: std.mem.Allocator, physical: []const u8, input: @import("query_authorization.zig").Operation) !?@import("antfly_local_sources").api_query.QueryResponse {
        const filter = if (self.read_filter) |policy| try policy.get(policy.ptr, a, physical) else "";
        const req = @import("query_authorization.zig").derive(.{
            .authorization_filter_query_json = filter,
            .execution_deadline_ns = self.readDeadline(),
            .cancellation = if (self.request_context) |context| context.cancellation else null,
        }, .authorized_rows, input);
        var result = try self.reads.query(a, physical, req, self.consistency);
        errdefer if (result) |*response| response.deinit(a);
        // Even absence is a result. Confirm before inspecting the owner reply.
        try self.confirmRead();
        return result;
    }

    fn lookupDocument(self: *@This(), a: std.mem.Allocator, physical: []const u8, key: []const u8, options: db_mod.types.LookupOptions) !?[]u8 {
        if (self.read_filter != null) {
            // Filter before projection in one query snapshot. A projected
            // description lookup must not evaluate policy on missing fields
            // or admit an asset using a separate, racy primary-document read.
            var response = (try self.queryCandidates(a, physical, .{
                .filter_doc_ids = &.{key},
                .filter_doc_ids_positive = true,
                .limit = 1,
                .include_stored = true,
                .fields = options.fields,
                .include_all_fields = options.include_all_fields,
            })) orelse return null;
            defer response.deinit(a);
            const One = struct {
                a: std.mem.Allocator,
                key: []const u8,
                value: ?[]u8 = null,
                fn consume(ptr: *anyopaque, id: []const u8, json: []const u8) !void {
                    const one: *@This() = @ptrCast(@alignCast(ptr));
                    if (!std.mem.eql(u8, id, one.key) or one.value != null) return error.InvalidCandidateResponse;
                    one.value = try one.a.dupe(u8, json);
                }
            };
            var one: One = .{ .a = a, .key = key };
            errdefer if (one.value) |bytes| a.free(bytes);
            try consumeQueryHits(self, a, response.json, &one, One.consume);
            return one.value;
        }
        var opts = options;
        opts.execution_deadline_ns = self.readDeadline();
        if (self.request_context) |context| {
            opts.cancellation = context.cancellation;
        }
        var row = (try self.reads.lookup(a, physical, key, opts, self.consistency)) orelse return null;
        defer row.deinit(a);
        return try a.dupe(u8, row.json);
    }

    fn readDeadline(self: *const DistributedCandidateSource) u64 {
        const bounded = @import("antfly_platform").time.monotonicNs() +| self.read_timeout_ns;
        if (self.request_context) |context| if (context.deadline_ns) |deadline| return @min(bounded, deadline);
        return bounded;
    }

    pub fn candidateSource(self: *DistributedCandidateSource) CandidateSource {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = CandidateSource.VTable{
        .begin_batch = beginBatch,
        .adjudicate = adjudicate,
        .adjudicate_batch = adjudicateBatch,
        .adjudicator_model_revision = adjudicatorModelRevision,
        .get_description = getDescription,
        .get_many = getManyFn,
        .get = getFn,
        .scan_prefix = scanPrefixFn,
        .nearest = nearestFn,
        .nearest_many = nearestManyFn,
    };

    fn getDescription(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, key: []const u8, artifact: []const u8) anyerror!?[]u8 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const field = try std.fmt.allocPrint(a, "_artifacts.{s}", .{artifact});
        defer a.free(field);
        const physical = if (self.catalog_binding) |binding| try binding.bindOne(a, table) else table;
        defer if (self.catalog_binding != null) a.free(physical);
        const row = (try self.lookupDocument(a, physical, key, .{ .fields = &.{field}, .include_all_fields = false })) orelse return null;
        defer a.free(row);
        return @import("antfly_local_sources").functions_resolver_adjudication.projectedDescription(a, row, artifact);
    }

    fn adjudicatorModelRevision(ptr: *anyopaque, a: std.mem.Allocator, specification: []const u8, timeout_ms: u32) anyerror!?[32]u8 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const io = self.io orelse return error.MissingAdjudicator;
        var runtime = try @import("antfly_local_sources").asset_producer_runtime.Runtime.createOwned(a, io, if (self.producer_options) |options| options.get(options.ptr) else .{});
        defer {
            runtime.deinit();
            a.destroy(runtime);
        }
        var context = self.request_context orelse @import("antfly_local_sources").storage_db_enrichment_asset_producer.InvocationContext{};
        context.io = io;
        try self.confirmRead();
        return @import("antfly_local_sources").functions_resolver_adjudication.modelRevision(a, runtime.producer(), context, specification, timeout_ms);
    }

    fn adjudicateBatch(ptr: *anyopaque, a: std.mem.Allocator, requests: []const @import("antfly_resolver").adjudication.Request) anyerror![]@import("antfly_resolver").adjudication.Result {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const io = self.io orelse return error.MissingAdjudicator;
        var runtime = try @import("antfly_local_sources").asset_producer_runtime.Runtime.createOwned(a, io, if (self.producer_options) |options| options.get(options.ptr) else .{});
        defer {
            runtime.deinit();
            a.destroy(runtime);
        }
        var context = self.request_context orelse @import("antfly_local_sources").storage_db_enrichment_asset_producer.InvocationContext{};
        context.io = io;
        try self.confirmRead();
        return @import("antfly_local_sources").functions_resolver_adjudication.executeBatch(a, runtime.producer(), context, requests);
    }

    fn adjudicate(ptr: *anyopaque, a: std.mem.Allocator, request: @import("antfly_resolver").adjudication.Request) anyerror![]u8 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const io = self.io orelse return error.MissingAdjudicator;
        var runtime = try @import("antfly_local_sources").asset_producer_runtime.Runtime.createOwned(a, io, if (self.producer_options) |options| options.get(options.ptr) else .{});
        defer {
            runtime.deinit();
            a.destroy(runtime);
        }
        const deadline = try request.deadline(@import("antfly_platform").time.monotonicNs());
        var context = self.request_context orelse @import("antfly_local_sources").storage_db_enrichment_asset_producer.InvocationContext{};
        context.io = io;
        context.deadline_ns = if (context.deadline_ns) |caller| @min(caller, deadline) else deadline;
        try self.confirmRead();
        return runtime.producer().withInvocationContext(context).produce(a, .{ .producer_type = .decision, .config_json = request.specification_json, .source_text = request.input, .source_fingerprint = request.source_fingerprint });
    }

    const BoundBatch = struct {
        arena: std.heap.ArenaAllocator,
        raw: DistributedCandidateSource,
        callbacks: CandidateSource.VTable = BoundBatch.vtable,
        embedders: std.StringHashMapUnmanaged(*ManagedEmbedder) = .empty,

        binding: @import("antfly_local_sources").system_catalog_domain.BindingSource,
        names: []const []const u8,
        physical: ?[][]u8 = null,
        external_physical: std.StringArrayHashMapUnmanaged([]const u8) = .empty,

        fn embedMentions(ptr: *anyopaque, a: std.mem.Allocator, name: []const u8, index: []const u8, texts: []const []const u8, dims: u32) ![]const []const f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const table = (try self.resolve(name)) orelse return error.TableNotFound;
            const embedder = self.embedders.get(table) orelse blk: {
                const factory = self.raw.entity_embedder.?;
                const arena = self.arena.allocator();
                const value = try arena.create(ManagedEmbedder);
                value.* = try factory.open(factory.ptr, arena, table);
                errdefer value.deinit();
                try self.embedders.put(arena, table, value);
                break :blk value;
            };
            try self.raw.confirmRead();
            return embedder.denseInterface().embedDenseBatch(a, index, texts, dims);
        }
        fn resolve(self: *@This(), table: []const u8) !?[]const u8 {
            // Curated endpoints outside this resolver's declared target retain
            // their independent promotion binding; never guess physical names.
            for (self.names, 0..) |name, i| if (std.mem.eql(u8, name, table)) {
                if (self.physical == null) self.physical = try self.binding.bind(self.arena.allocator(), self.names);
                if (self.physical.?.len != self.names.len) return error.InvalidCatalogRecord;
                return self.physical.?[i];
            };
            return null;
        }
        fn boundTable(ptr: *anyopaque, table: []const u8) anyerror!?[]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (try self.resolve(table)) |physical| return physical;
            // Curated endpoints may target a table outside this resolver's
            // candidate set. Pin that table independently when writing the
            // resolution artifact, so promotion can later redirect its old
            // document even if the logical name is rebound.
            if (self.external_physical.get(table)) |physical| return physical;
            const a = self.arena.allocator();
            const physical = try self.binding.bindOne(a, table);
            try self.external_physical.put(a, try a.dupe(u8, table), physical);
            return physical;
        }
        fn get(ptr: *anyopaque, alloc: std.mem.Allocator, table: []const u8, key: []const u8) anyerror!?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return getFn(&self.raw, alloc, (try boundTable(ptr, table)) orelse return error.TableNotFound, key);
        }
        fn getMany(ptr: *anyopaque, alloc: std.mem.Allocator, table: []const u8, keys: []const []const u8, ctx: *anyopaque, consume: CandidateSource.Consume) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return getManyFn(&self.raw, alloc, (try boundTable(ptr, table)) orelse return error.TableNotFound, keys, ctx, consume);
        }
        fn scan(ptr: *anyopaque, alloc: std.mem.Allocator, table: []const u8, prefix: []const u8, opts: CandidateSource.ScanOptions, ctx: *anyopaque, consume: CandidateSource.Consume) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return scanPrefixFn(&self.raw, alloc, (try self.resolve(table)) orelse return error.TableNotFound, prefix, opts, ctx, consume);
        }
        fn nearest(ptr: *anyopaque, alloc: std.mem.Allocator, table: []const u8, query: CandidateSource.NearestQuery, ctx: *anyopaque, consume: CandidateSource.Consume) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return nearestFn(&self.raw, alloc, (try self.resolve(table)) orelse return error.TableNotFound, query, ctx, consume);
        }
        fn nearestMany(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, queries: []const CandidateSource.NearestQuery) ![]const []const CandidateSource.CandidateDocument {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return nearestManyFn(&self.raw, a, (try self.resolve(table)) orelse return error.TableNotFound, queries);
        }
        fn release(ptr: *anyopaque, alloc: std.mem.Allocator) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var it = self.embedders.valueIterator();
            while (it.next()) |value| value.*.deinit();
            self.arena.deinit();
            alloc.destroy(self);
        }
        fn descriptionBound(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, key: []const u8, artifact: []const u8) anyerror!?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return getDescription(&self.raw, a, (try boundTable(ptr, table)) orelse return error.TableNotFound, key, artifact);
        }
        fn adjudicateBound(ptr: *anyopaque, a: std.mem.Allocator, request: @import("antfly_resolver").adjudication.Request) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return adjudicate(&self.raw, a, request);
        }
        const vtable: CandidateSource.VTable = .{ .nearest_many = nearestMany, .get_description = descriptionBound, .adjudicate = adjudicateBound, .get = get, .get_many = getMany, .scan_prefix = scan, .nearest = nearest, .bound_table = boundTable };
    };

    fn beginBatch(ptr: *anyopaque, alloc: std.mem.Allocator, names: []const []const u8) anyerror!CandidateSource.Batch {
        const self: *DistributedCandidateSource = @ptrCast(@alignCast(ptr));
        const binding = self.catalog_binding orelse return .{ .source = self.candidateSource() };
        const batch = try alloc.create(BoundBatch);
        errdefer alloc.destroy(batch);
        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const owned = try arena.allocator().alloc([]const u8, names.len);
        for (names, owned) |name, *copy| copy.* = try arena.allocator().dupe(u8, name);
        var raw = self.*;
        raw.catalog_binding = null;
        batch.* = .{ .arena = arena, .raw = raw, .binding = binding, .names = owned };
        if (raw.entity_embedder != null) batch.callbacks.embed_mentions = BoundBatch.embedMentions;
        return .{ .source = .{ .ptr = batch, .vtable = &batch.callbacks }, .release = BoundBatch.release };
    }

    fn getFn(
        ptr: *anyopaque,
        allocator: std.mem.Allocator,
        table: []const u8,
        key: []const u8,
    ) anyerror!?[]u8 {
        const self: *DistributedCandidateSource = @ptrCast(@alignCast(ptr));
        const physical = if (self.catalog_binding) |binding| try binding.bindOne(allocator, table) else table;
        defer if (self.catalog_binding != null) allocator.free(physical);
        return self.lookupDocument(allocator, physical, key, .{});
    }

    fn getManyFn(ptr: *anyopaque, alloc: std.mem.Allocator, table: []const u8, keys: []const []const u8, ctx: *anyopaque, consume: CandidateSource.Consume) anyerror!void {
        if (keys.len == 0) return;
        const self: *DistributedCandidateSource = @ptrCast(@alignCast(ptr));
        const physical = if (self.catalog_binding) |binding| try binding.bindOne(alloc, table) else table;
        defer if (self.catalog_binding != null) alloc.free(physical);
        // A bounded exact-ID query reuses the routing layer's fenced fanout and
        // document-value path. It requires no text or embedding index and avoids
        // a separate metadata/read-index round trip for every mention.
        const max_keys = 256;
        var start: usize = 0;
        while (start < keys.len) {
            const end = @min(start + max_keys, keys.len);
            var response = (try self.queryCandidates(alloc, physical, .{
                .filter_doc_ids = keys[start..end],
                .filter_doc_ids_positive = true,
                .limit = @intCast(end - start),
                .include_stored = true,
                .include_all_fields = true,
            })) orelse return error.TableNotFound;
            defer response.deinit(alloc);
            try consumeQueryHits(self, alloc, response.json, ctx, consume);
            start = end;
        }
    }

    fn scanPrefixFn(
        ptr: *anyopaque,
        allocator: std.mem.Allocator,
        table: []const u8,
        prefix: []const u8,
        opts: CandidateSource.ScanOptions,
        ctx: *anyopaque,
        consume: CandidateSource.Consume,
    ) anyerror!void {
        const self: *DistributedCandidateSource = @ptrCast(@alignCast(ptr));
        const physical = if (self.catalog_binding) |binding| try binding.bindOne(allocator, table) else table;
        defer if (self.catalog_binding != null) allocator.free(physical);
        // [prefix, prefixUpperBound) covers exactly the keys under `prefix`.
        const upper = (try prefixUpperBoundAlloc(allocator, prefix)) orelse return;
        defer allocator.free(upper);

        var scan_options: db_mod.types.ScanOptions = .{
            .execution_deadline_ns = self.readDeadline(),
            .inclusive_from = true,
            .exclusive_to = true,
            .include_documents = false,
            .limit = @intCast(@min(opts.limit, std.math.maxInt(u32))),
        };
        if (self.read_filter) |policy| scan_options.filter_query_json = try policy.get(policy.ptr, allocator, physical);
        if (self.request_context) |context| {
            scan_options.cancellation = context.cancellation;
        }
        var result = try self.reads.scan(allocator, physical, prefix, upper, scan_options, self.consistency);
        defer if (result) |*response| response.deinit(allocator);
        try self.confirmRead();
        const resp = result orelse return;

        // Scan envelopes differ between legacy and relational tables. Only
        // `_id` is shared and reserved. Hydrate logical documents through the
        // existing bounded bulk reader rather than guessing from user fields.
        var scratch = std.heap.ArenaAllocator.init(allocator);
        defer scratch.deinit();
        const a = scratch.allocator();
        var keys: std.ArrayListUnmanaged([]const u8) = .empty;
        var lines = std.mem.splitScalar(u8, resp.ndjson, '\n');
        while (lines.next()) |line| {
            if (line.len == 0) continue;
            if (opts.limit > 0 and keys.items.len >= opts.limit) return error.InvalidCandidateResponse;
            try keys.append(a, try scanLineKey(a, line));
        }
        if (keys.items.len > 0) {
            var bound = self.*;
            bound.catalog_binding = null;
            try getManyFn(&bound, allocator, physical, keys.items, ctx, consume);
        }
    }

    fn nearestManyFn(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, queries: []const CandidateSource.NearestQuery) ![]const []const CandidateSource.CandidateDocument {
        const self: *DistributedCandidateSource = @ptrCast(@alignCast(ptr));
        if (queries.len > 64) return error.InvalidArgument;
        const Job = struct {
            source: *DistributedCandidateSource,
            table: []const u8,
            query: CandidateSource.NearestQuery,
            arena: std.heap.ArenaAllocator = .init(std.heap.smp_allocator),
            documents: std.ArrayList(CandidateSource.CandidateDocument) = .empty,
            failure: ?anyerror = null,
            fn consume(raw: *anyopaque, key: []const u8, json: []const u8) !void {
                const job: *@This() = @ptrCast(@alignCast(raw));
                const alloc = job.arena.allocator();
                try job.documents.append(alloc, .{ .key = try alloc.dupe(u8, key), .json = try alloc.dupe(u8, json) });
            }
            fn run(job: *@This()) void {
                nearestFn(job.source, job.arena.allocator(), job.table, job.query, job, consume) catch |err| {
                    job.failure = err;
                };
            }
        };
        const jobs = try a.alloc(Job, queries.len);
        defer a.free(jobs);
        for (jobs, queries) |*job, query| job.* = .{ .source = self, .table = table, .query = query };
        defer for (jobs) |*job| job.arena.deinit();
        var offset: usize = 0;
        while (offset < jobs.len) {
            const end = @min(offset + 8, jobs.len);
            if (self.io) |io| {
                var group: std.Io.Group = .init;
                defer group.cancel(io);
                for (jobs[offset..end]) |*job| group.async(io, Job.run, .{job});
                group.await(io) catch return error.Canceled;
            } else for (jobs[offset..end]) |*job| job.run();
            for (jobs[offset..end]) |job| if (job.failure) |err| return err;
            offset = end;
        }
        try self.confirmRead();
        const result = try a.alloc([]const CandidateSource.CandidateDocument, jobs.len);
        for (jobs, result) |job, *out| {
            const docs = try a.alloc(CandidateSource.CandidateDocument, job.documents.items.len);
            for (job.documents.items, docs) |doc, *copy| copy.* = .{ .key = try a.dupe(u8, doc.key), .json = try a.dupe(u8, doc.json) };
            out.* = docs;
        }
        return result;
    }

    fn nearestFn(
        ptr: *anyopaque,
        allocator: std.mem.Allocator,
        table: []const u8,
        query: CandidateSource.NearestQuery,
        ctx: *anyopaque,
        consume: CandidateSource.Consume,
    ) anyerror!void {
        const self: *DistributedCandidateSource = @ptrCast(@alignCast(ptr));
        const physical = if (self.catalog_binding) |binding| try binding.bindOne(allocator, table) else table;
        defer if (self.catalog_binding != null) allocator.free(physical);
        const limit: u32 = @intCast(@min(query.k, std.math.maxInt(u32)));
        const dense_query = db_mod.types.DenseKnnQuery{ .vector = query.embedding, .k = limit };
        const named_queries = [_]db_mod.types.NamedDenseQuery{.{
            .name = "resolver_candidates",
            .index_name = query.index_name,
            .query = dense_query,
        }};
        var resp = (try self.queryCandidates(allocator, physical, .{
            .query = if (query.lexical) |l| .{ .match = .{ .field = l.field, .text = l.text } } else .{ .match_all = {} },
            .index_name = if (query.lexical != null) query.index_name else null,
            .dense = if (query.lexical == null and query.index_name.len == 0) dense_query else null,
            .dense_queries = if (query.lexical != null or query.index_name.len == 0) &.{} else named_queries[0..],
            .limit = limit,
            .include_stored = true,
            .fields = query.fields,
            .include_all_fields = query.fields.len == 0,
            .filter_prefix = query.key_prefix,
        })) orelse return error.TableNotFound;
        defer resp.deinit(allocator);
        try consumeQueryHits(self, allocator, resp.json, ctx, consume);
    }
};

/// Smallest key strictly greater than every key sharing `prefix`, obtained by
/// incrementing the last non-`0xff` byte and truncating after it. Returns null
/// when `prefix` is empty or all `0xff` (an unbounded range), in which case the
/// caller skips the scan rather than reading the whole table.
fn prefixUpperBoundAlloc(allocator: std.mem.Allocator, prefix: []const u8) !?[]u8 {
    var end = prefix.len;
    while (end > 0 and prefix[end - 1] == 0xff) end -= 1;
    if (end == 0) return null;
    const out = try allocator.alloc(u8, end);
    @memcpy(out, prefix[0..end]);
    out[end - 1] += 1;
    return out;
}

/// Both scan formats reserve `_id`; every other document field is opaque.
fn scanLineKey(a: std.mem.Allocator, line: []const u8) ![]const u8 {
    const wire = record_reader.parseFromSliceLeaky(struct { _id: []const u8 }, a, line, .{ .ignore_unknown_fields = true }) catch |err| return if (err == error.OutOfMemory) err else error.InvalidCandidateResponse;
    return wire._id;
}

/// The public query envelope is `{"responses":[{"hits":{"hits":[{"_id","_source"}]}}]}`
/// (see `query_contract`). Re-serialize each hit's `_source` document and hand
/// it to the worker keyed by `_id`.
fn consumeQueryHits(
    source: *const DistributedCandidateSource,
    allocator: std.mem.Allocator,
    body: []const u8,
    ctx: *anyopaque,
    consume: CandidateSource.Consume,
) !void {
    const Wire = struct { responses: []const struct { status: ?u16 = null, hits: struct { hits: []const struct { _id: []const u8, _source: @import("antfly-json").BorrowedValue } } } };
    const decoded = record_reader.parseFromSlice(Wire, allocator, body, .{ .ignore_unknown_fields = true }) catch |err| return if (err == error.OutOfMemory) err else error.InvalidCandidateResponse;
    defer decoded.deinit();
    const parsed = decoded.value;
    if (parsed.responses.len != 1 or (parsed.responses[0].status != null and parsed.responses[0].status.? >= 400)) return error.InvalidCandidateResponse;
    for (parsed.responses[0].hits.hits) |hit| {
        if (hit._source.json.len == 0 or hit._source.json[0] != '{') return error.InvalidCandidateResponse;
        // A previous consumer can block or trigger a policy change.
        try source.confirmRead();
        try consume(ctx, hit._id, hit._source.json);
    }
}

const testing = std.testing;

/// Fake routing-aware read source: serves a single table from in-memory maps so
/// the adapter's three blocking modes can be exercised without a live cluster.
const FakeTableReadSource = struct {
    revoke_on_read: ?*bool = null,
    alloc: std.mem.Allocator,
    table: []const u8,
    docs: std.StringHashMapUnmanaged([]const u8) = .empty,
    /// Canned query envelope returned by `query` (the vector path).
    query_body: []const u8 = "",
    last_query_k: u32 = 0,
    point_query_calls: usize = 0,
    last_query_index: []const u8 = "",
    expected_filter: ?[]const u8 = null,
    expected_key_prefix: ?[]const u8 = null,

    fn source(self: *FakeTableReadSource) table_reads.TableReadSource {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = table_reads.TableReadSource.VTable{
        .lookup = lookup,
        .scan = scan,
        .query = query,
    };

    fn lookup(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        key: []const u8,
        opts: db_mod.types.LookupOptions,
        consistency: raft_mod.ReadConsistency,
    ) !?table_reads.LookupResponse {
        try testing.expect(opts.execution_deadline_ns != null);
        _ = consistency;
        const self: *FakeTableReadSource = @ptrCast(@alignCast(ptr));
        if (!std.mem.eql(u8, table_name, self.table)) return null;
        if (self.expected_filter != null) return error.RawServingLookup;
        const doc = self.docs.get(key) orelse return null;
        return .{ .json = try alloc.dupe(u8, doc), .version = 1 };
    }

    fn scan(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        from_key: []const u8,
        to_key: []const u8,
        opts: db_mod.types.ScanOptions,
        consistency: raft_mod.ReadConsistency,
    ) !?table_reads.ScanResponse {
        try testing.expect(opts.execution_deadline_ns != null);
        _ = consistency;
        const self: *FakeTableReadSource = @ptrCast(@alignCast(ptr));
        defer if (self.revoke_on_read) |denied| {
            denied.* = true;
        };
        if (self.expected_filter) |filter| try testing.expectEqualStrings(filter, opts.filter_query_json);
        if (!std.mem.eql(u8, table_name, self.table)) return null;

        var out = std.ArrayListUnmanaged(u8).empty;
        defer out.deinit(alloc);
        var emitted: usize = 0;
        var it = self.docs.iterator();
        while (it.next()) |e| {
            const key = e.key_ptr.*;
            if (std.mem.order(u8, key, from_key) == .lt) continue;
            if (std.mem.order(u8, key, to_key) != .lt) continue;
            if (opts.limit > 0 and emitted >= opts.limit) break;
            emitted += 1;
            try testing.expect(!opts.include_documents);
            try @import("antfly_local_sources").api_local_query_contract.appendScanLine(alloc, &out, key, null, null);
        }
        return .{ .ndjson = try out.toOwnedSlice(alloc) };
    }

    fn query(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        req: db_mod.types.SearchRequest,
        consistency: raft_mod.ReadConsistency,
    ) !?@import("antfly_local_sources").api_query.QueryResponse {
        _ = consistency;
        try testing.expect(req.execution_deadline_ns != null);
        const self: *FakeTableReadSource = @ptrCast(@alignCast(ptr));
        defer if (self.revoke_on_read) |denied| {
            denied.* = true;
        };
        if (self.expected_filter) |filter| {
            try testing.expectEqualStrings(filter, req.filter_query_json);
            try testing.expectEqualStrings(filter, req.authorization_filter_query_json);
        }
        if (!std.mem.eql(u8, table_name, self.table)) return null;
        if (req.filter_doc_ids_positive) {
            try testing.expect(req.filter_doc_ids.len <= 256);
            try testing.expectEqual(@as(u32, @intCast(req.filter_doc_ids.len)), req.limit);
            self.point_query_calls += 1;
            var out: std.Io.Writer.Allocating = .init(alloc);
            defer out.deinit();
            try out.writer.writeAll("{\"responses\":[{\"hits\":{\"hits\":[");
            var first = true;
            for (req.filter_doc_ids) |key| if (self.docs.get(key)) |value| {
                if (!first) try out.writer.writeByte(',');
                first = false;
                try out.writer.print("{{\"_id\":{f},\"_source\":{s}}}", .{ std.json.fmt(key, .{}), value });
            };
            try out.writer.writeAll("]}}]}");
            return .{ .json = try out.toOwnedSlice() };
        }
        if (self.expected_key_prefix) |prefix| try testing.expectEqualStrings(prefix, req.filter_prefix);
        if (req.dense_queries.len > 0) {
            self.last_query_k = req.dense_queries[0].query.k;
            self.last_query_index = req.dense_queries[0].index_name;
        } else {
            self.last_query_k = if (req.dense) |d| d.k else 0;
            self.last_query_index = "";
        }
        return .{ .json = try alloc.dupe(u8, self.query_body) };
    }
};

const CollectCtx = struct {
    alloc: std.mem.Allocator,
    keys: std.ArrayListUnmanaged([]u8) = .empty,
    values: std.ArrayListUnmanaged([]u8) = .empty,

    pub fn deinit(self: *CollectCtx) void {
        for (self.keys.items) |k| self.alloc.free(k);
        for (self.values.items) |v| self.alloc.free(v);
        self.keys.deinit(self.alloc);
        self.values.deinit(self.alloc);
    }

    fn consume(ptr: *anyopaque, entity_key: []const u8, value: []const u8) anyerror!void {
        const self: *CollectCtx = @ptrCast(@alignCast(ptr));
        try self.keys.append(self.alloc, try self.alloc.dupe(u8, entity_key));
        try self.values.append(self.alloc, try self.alloc.dupe(u8, value));
    }
};

test "prefixUpperBoundAlloc increments the last byte and handles 0xff tails" {
    const alloc = testing.allocator;
    {
        const ub = (try prefixUpperBoundAlloc(alloc, "person/")).?;
        defer alloc.free(ub);
        try testing.expectEqualStrings("person0", ub); // '/' (0x2f) -> '0' (0x30)
    }
    {
        const ub = (try prefixUpperBoundAlloc(alloc, &.{ 'a', 0xff, 0xff })).?;
        defer alloc.free(ub);
        try testing.expectEqualSlices(u8, &.{'b'}, ub);
    }
    try testing.expect((try prefixUpperBoundAlloc(alloc, "")) == null);
    try testing.expect((try prefixUpperBoundAlloc(alloc, &.{ 0xff, 0xff })) == null);
}

test "DistributedCandidateSource get fetches an entity document across the read source" {
    const alloc = testing.allocator;
    var fake = FakeTableReadSource{ .alloc = alloc, .table = "entities" };
    defer fake.docs.deinit(alloc);
    try fake.docs.put(alloc, "person/ada_lovelace",
        \\{"canonical_name":"Ada Lovelace","label":"person"}
    );

    var dcs = DistributedCandidateSource{ .reads = fake.source() };
    const src = dcs.candidateSource();

    const got = (try src.get(alloc, "entities", "person/ada_lovelace")).?;
    defer alloc.free(got);
    try testing.expect(std.mem.indexOf(u8, got, "Ada Lovelace") != null);

    try testing.expect((try src.get(alloc, "entities", "person/missing")) == null);
}

test "DistributedCandidateSource scan_prefix returns only keys under the prefix" {
    const alloc = testing.allocator;
    var fake = FakeTableReadSource{ .alloc = alloc, .table = "entities" };
    defer fake.docs.deinit(alloc);
    try fake.docs.put(alloc, "person/ada_lovelace",
        \\{"canonical_name":"Ada Lovelace","label":"person","version":1,"schema_version":1,"row":{"nested":true},"generation":18446744073709551615}
    );
    try fake.docs.put(alloc, "person/alan_turing",
        \\{"canonical_name":"Alan Turing","label":"person"}
    );
    try fake.docs.put(alloc, "org/antfly",
        \\{"canonical_name":"Antfly","label":"org"}
    );

    var dcs = DistributedCandidateSource{ .reads = fake.source() };
    const src = dcs.candidateSource();

    var ctx = CollectCtx{ .alloc = alloc };
    defer ctx.deinit();
    try src.scanPrefix(alloc, "entities", "person/", .{}, &ctx, CollectCtx.consume);

    try testing.expectEqual(@as(usize, 2), ctx.keys.items.len);
    for (ctx.keys.items) |k| try testing.expect(std.mem.startsWith(u8, k, "person/"));
    // Hydration preserves application fields even when they resemble either
    // storage envelope, including exact integers beyond float precision.
    for (ctx.keys.items, ctx.values.items) |key, value| try testing.expectEqualStrings(fake.docs.get(key).?, value);
    try testing.expectEqual(@as(usize, 1), fake.point_query_calls);
}

test "DistributedCandidateSource scans reserve only document identity" {
    var scratch = std.heap.ArenaAllocator.init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const contract = @import("antfly_local_sources").api_local_query_contract;
    const doc = "{\"canonical_name\":\"Alice\",\"version\":1,\"schema_version\":1,\"row\":{\"nested\":true},\"generation\":18446744073709551615}";
    var out = std.ArrayListUnmanaged(u8).empty;
    try contract.appendScanLine(a, &out, "person/alice", doc, null);
    try testing.expectEqualStrings("person/alice", try scanLineKey(a, std.mem.trimEnd(u8, out.items, "\n")));
    out.clearRetainingCapacity();
    try contract.appendRelationalScanLine(a, &out, .{ .id = "person/alice", .hash = 42, .document_json = doc }, 1);
    try testing.expectEqualStrings("person/alice", try scanLineKey(a, std.mem.trimEnd(u8, out.items, "\n")));
    try testing.expectError(error.InvalidCandidateResponse, scanLineKey(a, "{\"row\":{}}"));
}

test "DistributedCandidateSource nearest parses query hits into candidates" {
    const alloc = testing.allocator;
    var fake = FakeTableReadSource{ .alloc = alloc, .table = "entities" };
    defer fake.docs.deinit(alloc);
    fake.expected_key_prefix = "person/";
    fake.query_body =
        \\{"responses":[{"hits":{"total":{"value":1,"relation":"exact"},"hits":[
        \\  {"_id":"person/ada_lovelace","_score":0.98,"_source":{"canonical_name":"Ada Lovelace","label":"person"}}
        \\]}}]}
    ;

    var dcs = DistributedCandidateSource{ .reads = fake.source() };
    const src = dcs.candidateSource();

    var ctx = CollectCtx{ .alloc = alloc };
    defer ctx.deinit();
    const embedding = [_]f32{ 0.1, 0.2, 0.3, 0.4 };
    try testing.expectError(error.TableNotFound, src.nearest(alloc, "missing", .{
        .index_name = "name_embedding",
        .embedding = &embedding,
        .k = 25,
    }, &ctx, CollectCtx.consume));
    try src.nearest(alloc, "entities", .{
        .index_name = "name_embedding",
        .embedding = &embedding,
        .k = 25,
        .key_prefix = "person/",
    }, &ctx, CollectCtx.consume);

    try testing.expectEqual(@as(u32, 25), fake.last_query_k);
    try testing.expectEqualStrings("name_embedding", fake.last_query_index);
    try testing.expectEqual(@as(usize, 1), ctx.keys.items.len);
    try testing.expectEqualStrings("person/ada_lovelace", ctx.keys.items[0]);
    try testing.expect(std.mem.indexOf(u8, ctx.values.items[0], "Ada Lovelace") != null);
}

test "DistributedCandidateSource system catalog batch binds once and retains the old destination" {
    const alloc = testing.allocator;
    const Binding = struct {
        calls: usize = 0,
        physical: []const u8 = "table:old",
        opens: usize = 0,
        fn open(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8) !DistributedCandidateSource.ManagedEmbedder {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.opens += 1;
            try testing.expectEqualStrings("table:old", table);
            return DistributedCandidateSource.ManagedEmbedder.initFromIndexesJsonWithOptions(a, "{}", .{});
        }
        fn bind(ptr: *anyopaque, a: std.mem.Allocator, names: []const []const u8) anyerror![][]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try testing.expectEqual(@as(usize, 1), names.len);
            try testing.expectEqualStrings("entities", names[0]);
            const result = try a.alloc([]u8, 1);
            errdefer a.free(result);
            result[0] = try a.dupe(u8, self.physical);
            return result;
        }
    };
    var binding: Binding = .{};
    var fake = FakeTableReadSource{ .alloc = alloc, .table = "table:old" };
    defer fake.docs.deinit(alloc);
    try fake.docs.put(alloc, "person/ada", "{\"canonical_name\":\"Ada\"}");
    var adapter = DistributedCandidateSource{ .reads = fake.source(), .entity_embedder = .{ .ptr = &binding, .open = Binding.open }, .catalog_binding = .{ .ptr = &binding, .bind_fn = Binding.bind } };
    const batch = try adapter.candidateSource().beginBatch(alloc, &.{"entities"});
    defer batch.deinit(alloc);
    // Beginning a batch with no source artifact performs no metadata I/O.
    try testing.expectEqual(@as(usize, 0), binding.calls);
    for (0..100) |_| {
        const doc = (try batch.source.get(alloc, "entities", "person/ada")).?;
        alloc.free(doc);
        binding.physical = "table:replacement";
    }
    try testing.expectEqual(@as(usize, 1), binding.calls);
    try testing.expectEqualStrings("table:old", (try batch.source.boundTable("entities")).?);
    try testing.expectEqual(@as(usize, 0), binding.opens);
    var receiver = batch.source.receive();
    for (0..2) |_| try testing.expectError(error.EmbeddingIndexNotFound, receiver.sourceView().embedMentions(alloc, "entities", "name_vec", &.{"Ada"}, 4));
    try testing.expectEqual(@as(usize, 1), binding.opens);
    const next = try adapter.candidateSource().beginBatch(alloc, &.{"entities"});
    defer next.deinit(alloc);
    try testing.expectEqualStrings("table:replacement", (try next.source.boundTable("entities")).?);
    try testing.expectEqual(@as(usize, 2), binding.calls);
}

test "DistributedCandidateSource pins a curated endpoint outside the candidate table" {
    const alloc = testing.allocator;
    const Binding = struct {
        calls: usize = 0,
        external: []const u8 = "table:old",
        fn bind(ptr: *anyopaque, a: std.mem.Allocator, names: []const []const u8) anyerror![][]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try testing.expectEqual(@as(usize, 1), names.len);
            try testing.expectEqualStrings("events", names[0]);
            const result = try a.alloc([]u8, 1);
            result[0] = try a.dupe(u8, self.external);
            return result;
        }
    };
    var binding: Binding = .{};
    var fake = FakeTableReadSource{ .alloc = alloc, .table = "table:old" };
    defer fake.docs.deinit(alloc);
    try fake.docs.put(alloc, "event:one", "{\"canonical_name\":\"One\"}");
    var adapter = DistributedCandidateSource{ .reads = fake.source(), .catalog_binding = .{ .ptr = &binding, .bind_fn = Binding.bind } };
    const batch = try adapter.candidateSource().beginBatch(alloc, &.{"entities"});
    defer batch.deinit(alloc);
    try testing.expectEqualStrings("table:old", (try batch.source.boundTable("events")).?);
    const doc = (try batch.source.get(alloc, "events", "event:one")).?;
    defer alloc.free(doc);
    try @import("antfly-json").testing.expectSubsetJsonText(alloc, "{\"canonical_name\":\"One\"}", doc);
    binding.external = "table:new";
    var collected = CollectCtx{ .alloc = alloc };
    defer collected.deinit();
    try batch.source.vtable.get_many.?(batch.source.ptr, alloc, "events", &.{"event:one"}, &collected, CollectCtx.consume);
    try testing.expectEqual(@as(usize, 1), fake.point_query_calls);
    try testing.expectEqual(@as(usize, 1), collected.keys.items.len);
    try @import("antfly-json").testing.expectSubsetJsonText(alloc, "{\"canonical_name\":\"One\"}", collected.values.items[0]);
    try testing.expectEqualStrings("table:old", (try batch.source.boundTable("events")).?);
    try testing.expectEqual(@as(usize, 1), binding.calls);
}

test "DistributedCandidateSource system catalog bulk reads are bounded and preserve missing keys" {
    const alloc = testing.allocator;
    var fake = FakeTableReadSource{ .alloc = alloc, .table = "table:old" };
    defer fake.docs.deinit(alloc);
    try fake.docs.put(alloc, "first", "{\"canonical_name\":\"First\"}");
    try fake.docs.put(alloc, "last", "{\"canonical_name\":\"Last\"}");
    var adapter = DistributedCandidateSource{ .reads = fake.source() };
    var keys: [257][]const u8 = @splat("missing");
    keys[0] = "first";
    keys[256] = "last";
    var collected = CollectCtx{ .alloc = alloc };
    defer collected.deinit();
    try DistributedCandidateSource.getManyFn(&adapter, alloc, "table:old", &keys, &collected, CollectCtx.consume);
    try testing.expectEqual(@as(usize, 2), fake.point_query_calls);
    try testing.expectEqual(@as(usize, 2), collected.keys.items.len);
    try testing.expectEqualStrings("first", collected.keys.items[0]);
    try testing.expectEqualStrings("last", collected.keys.items[1]);
    try testing.expectError(error.InvalidCandidateResponse, consumeQueryHits(&adapter, alloc, "{\"responses\":[{\"status\":503}]}", &collected, CollectCtx.consume));
}

test "DistributedCandidateSource serving policy survives binding and protects every read mode" {
    const a = testing.allocator;
    const Policy = struct {
        denied: bool = false,
        fn bind(_: *anyopaque, alloc: std.mem.Allocator, names: []const []const u8) ![][]u8 {
            const out = try alloc.alloc([]u8, names.len);
            for (out) |*name| name.* = try alloc.dupe(u8, "table:entities");
            return out;
        }
        fn confirm(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.denied) return error.Forbidden;
        }
        fn filter(ptr: *anyopaque, _: std.mem.Allocator, physical: []const u8) ![]const u8 {
            try confirm(ptr);
            try testing.expectEqualStrings("table:entities", physical);
            return "{\"term\":{\"tier\":\"public\"}}";
        }
    };
    var policy: Policy = .{};
    var fake = FakeTableReadSource{ .alloc = a, .table = "table:entities", .expected_filter = "{\"term\":{\"tier\":\"public\"}}" };
    defer fake.docs.deinit(a);
    const doc = "{\"canonical_name\":\"Visible\",\"_artifacts\":{\"summary\":{\"value\":\"Visible description\"}}}";
    try fake.docs.put(a, "concept/a", doc);
    fake.query_body = "{\"responses\":[{\"hits\":{\"hits\":[{\"_id\":\"concept/a\",\"_source\":{\"canonical_name\":\"Visible\"}}]}}]}";
    var adapter = DistributedCandidateSource{ .reads = fake.source(), .read_filter = .{ .ptr = &policy, .get = Policy.filter, .confirm = Policy.confirm }, .catalog_binding = .{ .ptr = &policy, .bind_fn = Policy.bind } };
    const batch = try adapter.candidateSource().beginBatch(a, &.{"entities"});
    defer batch.deinit(a);
    const value = (try batch.source.get(a, "entities", "concept/a")).?;
    defer a.free(value);
    const description = (try batch.source.getDescription(a, "entities", "concept/a", "summary")).?;
    defer a.free(description);
    try testing.expectEqualStrings("\"Visible description\"", description);
    var rows: CollectCtx = .{ .alloc = a };
    defer rows.deinit();
    try batch.source.getMany(a, "entities", &.{"concept/a"}, &rows, CollectCtx.consume);
    try batch.source.scanPrefix(a, "entities", "concept/", .{ .limit = 10 }, &rows, CollectCtx.consume);
    try batch.source.nearest(a, "entities", .{ .embedding = &.{ 1, 0 }, .k = 10, .index_name = "names" }, &rows, CollectCtx.consume);
    try testing.expectEqual(@as(usize, 3), rows.keys.items.len);
    // A consumer can block long enough for permission to change between
    // hits in a single response. Only the first hit may cross the boundary.
    const RevokeAfterFirst = struct {
        policy: *Policy,
        delivered: usize = 0,
        fn consume(raw: *anyopaque, _: []const u8, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.delivered += 1;
            self.policy.denied = true;
        }
    };
    var consumer = RevokeAfterFirst{ .policy = &policy };
    const two_hits =
        \\{"responses":[{"hits":{"hits":[{"_id":"a","_source":{}},{"_id":"b","_source":{}}]}}]}
    ;
    try testing.expectError(error.Forbidden, consumeQueryHits(&adapter, a, two_hits, &consumer, RevokeAfterFirst.consume));
    try testing.expectEqual(@as(usize, 1), consumer.delivered);
    policy.denied = false;

    // Revoke between owner dispatch and delivery, including a missing table,
    // an empty scan and a missing document. No consumer should see another row.
    fake.revoke_on_read = &policy.denied;
    fake.table = "other";
    try testing.expectError(error.Forbidden, batch.source.get(a, "entities", "concept/a"));
    fake.table = "table:entities";
    policy.denied = false;
    try testing.expectError(error.Forbidden, batch.source.get(a, "entities", "missing"));
    policy.denied = false;
    try testing.expectError(error.Forbidden, batch.source.get(a, "entities", "concept/a"));
    policy.denied = false;
    try testing.expectError(error.Forbidden, batch.source.getDescription(a, "entities", "concept/a", "summary"));
    policy.denied = false;
    try testing.expectError(error.Forbidden, batch.source.getMany(a, "entities", &.{"concept/a"}, &rows, CollectCtx.consume));
    policy.denied = false;
    try testing.expectError(error.Forbidden, batch.source.scanPrefix(a, "entities", "missing/", .{ .limit = 10 }, &rows, CollectCtx.consume));
    policy.denied = false;
    try testing.expectError(error.Forbidden, batch.source.nearest(a, "entities", .{ .embedding = &.{ 1, 0 }, .k = 10, .index_name = "names" }, &rows, CollectCtx.consume));
    try testing.expect(policy.denied);
    try testing.expectEqual(@as(usize, 3), rows.keys.items.len);

    fake.revoke_on_read = null;
    try testing.expectError(error.Forbidden, batch.source.getMany(a, "entities", &.{"concept/a"}, &rows, CollectCtx.consume));
    try testing.expectError(error.Forbidden, batch.source.scanPrefix(a, "entities", "concept/", .{ .limit = 10 }, &rows, CollectCtx.consume));
    try testing.expectError(error.Forbidden, batch.source.nearest(a, "entities", .{ .embedding = &.{ 1, 0 }, .k = 10, .index_name = "names" }, &rows, CollectCtx.consume));
    try testing.expectEqual(@as(usize, 3), rows.keys.items.len);
    try testing.expectError(error.Forbidden, batch.source.get(a, "entities", "concept/a"));
    try testing.expectError(error.Forbidden, batch.source.getDescription(a, "entities", "concept/a", "summary"));
}

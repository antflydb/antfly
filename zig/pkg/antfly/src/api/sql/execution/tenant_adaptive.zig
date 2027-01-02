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

//! Versioned indexes in the private control table. Primary changes,
//! postings and the coverage checkpoint share the stream-head predicate.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const time = @import("antfly_platform").time;
const local = @import("antfly_local_sources");
const docs = @import("tenant_documents.zig");
const engine = local.sql_runtime.tenant_retrieval.document_search;
const layout = engine.partitions;
const Access = docs.Access;
const Stream = docs.Stream;
const S = []const u8;
const A = std.mem.Allocator;
const Json = std.json.Value;
const Writes = std.ArrayList(local.storage_db_types.BatchWrite);
const Edits = std.StringArrayHashMapUnmanaged(std.ArrayList(layout.Change));

const Budget = struct {
    reads: usize = 0,
    bytes_read: usize = 0,
    writes: usize = 0,
    bytes_written: usize = 0,
};

// Keys and serialized output live through commit. Decoded documents, term
// lists and page contents live only through one update or traversal.
const Store = struct {
    a: A,
    x: Access,
    stream: Stream,
    writes: ?*Writes = null,
    deletes: ?*std.ArrayList(S) = null,
    budget: *Budget,

    pub fn read(self: Store, key: S) !?S {
        if (self.budget.reads >= 4096) return error.SqlProgramLimitExceeded;
        self.budget.reads += 1;
        var scoped = self.x;
        scoped.a = self.a;
        const row = try Stream.read(scoped, self.stream.name, key) orelse return null;
        self.budget.bytes_read += row.json.len;
        if (row.json.len > layout.max_record or self.budget.bytes_read > self.x.rule().limits.index_read_bytes) return error.SqlProgramLimitExceeded;
        return row.json;
    }

    pub fn write(self: Store, key: S, value: S) !void {
        self.budget.bytes_written += key.len + value.len;
        self.budget.writes += 1;
        if (self.budget.writes > 4096 or value.len > layout.max_record or self.budget.bytes_written > self.x.rule().limits.index_write_bytes) return error.SqlProgramLimitExceeded;
        try self.writes.?.append(self.x.a, .{ .key = try self.x.a.dupe(u8, key), .value = try self.x.a.dupe(u8, value) });
        @import("antfly_local_sources").storage_write_amplification_trace.Process.record(.posting_bytes, key.len + value.len);
    }

    pub fn remove(self: Store, key: S) !void {
        self.budget.bytes_written += key.len;
        self.budget.writes += 1;
        if (self.budget.writes > 4096 or self.budget.bytes_written > self.x.rule().limits.index_write_bytes) return error.SqlProgramLimitExceeded;
        try self.deletes.?.append(self.x.a, try self.x.a.dupe(u8, key));
    }

    fn address(self: Store, kind: S, id: S) !S {
        return std.fmt.allocPrint(self.a, "{s}i2/{s}/{s}", .{ self.stream.prefix, kind, id });
    }

    fn reverse(self: Store, key: S, generation: u64) !?layout.Reverse {
        const bytes = try self.read(key) orelse return null;
        const prior = try record_reader.parseFromSliceLeaky(layout.Reverse, self.a, bytes, .{});
        if (prior.generation < generation) return null;
        if (prior.generation != generation or prior.terms.len > 260) return error.VersionConflict;
        return prior;
    }
};

fn edit(a: A, changes: *Edits, state: *layout.State, term: S, id: S, insert: bool) !void {
    const item = try changes.getOrPut(a, term);
    if (!item.found_existing) {
        if (changes.count() > 512) return error.SqlProgramLimitExceeded;
        item.key_ptr.* = try a.dupe(u8, term);
        item.value_ptr.* = .empty;
    }
    try item.value_ptr.append(a, .{ .id = id, .insert = insert });
    const size = term.len + id.len;
    if (insert) {
        state.postings += 1;
        state.posting_bytes += size;
    } else {
        if (state.postings == 0 or state.posting_bytes < size) return error.VersionConflict;
        state.postings -= 1;
        state.posting_bytes -= size;
    }
}

fn update(store: Store, state: *layout.State, changes: *Edits, id: S, doc: ?Json) !void {
    try store.x.context.ensureActive();
    const key = try store.address("r", id);
    const label = if (doc) |image| image.object.get("label") else null;
    if (label) |v| if (v != .string) return error.InvalidQueryRequest;
    const vector = if (doc) |image| image.object.get("embedding") else null;
    const terms = try engine.terms(store.a, if (label) |v| v.string else null, vector);
    var previous: engine.Terms = .empty;
    if (try store.reverse(key, state.generation)) |prior| {
        if (state.documents == 0 or (prior.label and state.labels == 0) or (prior.vector and state.vectors == 0)) return error.VersionConflict;
        state.documents -= 1;
        state.labels -= @intFromBool(prior.label);
        state.vectors -= @intFromBool(prior.vector);
        for (prior.terms) |term| {
            if ((try previous.getOrPut(store.a, term)).found_existing) return error.VersionConflict;
            if (!terms.contains(term)) try edit(store.x.a, changes, state, term, id, false);
        }
        if (doc == null) return store.remove(key);
    } else if (doc == null) return;
    for (terms.keys()) |term| {
        if (!previous.contains(term)) try edit(store.x.a, changes, state, term, id, true);
    }
    state.documents += 1;
    state.labels += @intFromBool(label != null);
    state.vectors += @intFromBool(vector != null);
    const next: layout.Reverse = .{ .generation = state.generation, .label = label != null, .vector = vector != null, .terms = terms.keys() };
    try store.write(key, try std.json.Stringify.valueAlloc(store.a, next, .{}));
}

// Only an unfiltered, whole-tenant policy cut can prove absence. Never infer
// exhaustion from a short page (shards and byte limits can both cause one).
// Concurrent writers invalidate the same head CAS, including writes behind
// the checkpoint. Every such write already maintains its own membership.
fn advance(store: Store, state: *layout.State, data: docs.Batch) !void {
    const x = store.x;
    var removed: std.StringHashMapUnmanaged(void) = .empty;
    for (data.deletes) |id| try removed.put(x.a, id, {});
    for (0..2) |pass| {
        const scan = try std.json.Stringify.valueAlloc(x.a, .{ .from = state.through, .limit = if (pass == 0) @as(usize, 128) else 1, .inclusive_from = false }, .{});
        const page = try x.scan(scan, false);
        var lines = std.mem.tokenizeScalar(u8, page, '\n');
        var count: usize = 0;
        while (lines.next()) |line| {
            if (pass != 0) return;
            count += 1;
            const id = (try record_reader.parseFromSliceLeaky(struct { _id: S }, x.a, line, .{ .ignore_unknown_fields = true }))._id;
            try x.key(id);
            if (count > 128 or !std.mem.lessThan(u8, state.through, id)) return error.InvalidSqlBackendResponse;
            if (!data.inserts.object.contains(id) and !removed.contains(id)) {
                _ = try store.reverse(try store.address("r", id), state.generation) orelse return;
            }
            state.through = id;
        }
        if (count == 0) {
            state.complete = true;
            state.through = "";
            return;
        }
    }
}

pub fn prepare(x: Access, stream: Stream, tx: *docs.Control, data: docs.Batch, sequence: u64, whole: bool) !layout.State {
    const started = time.monotonicNs();
    var state = stream.state.search orelse layout.State{ .generation = sequence, .schema = x.table.schema_version };
    if (state.schema != x.table.schema_version) state = .{ .generation = sequence, .schema = x.table.schema_version };
    var budget: Budget = .{};
    var scratch = std.heap.ArenaAllocator.init(x.scratchAllocator());
    defer scratch.deinit();
    var deletes: std.ArrayList(S) = .empty;
    const store = Store{ .a = scratch.allocator(), .x = x, .stream = stream, .writes = &tx.writes, .deletes = &deletes, .budget = &budget };
    var changes: Edits = .empty;
    for (data.inserts.object.keys(), data.inserts.object.values()) |id, doc| {
        try update(store, &state, &changes, id, doc);
        _ = scratch.reset(.{ .retain_with_limit = 64 << 10 });
    }
    for (data.deletes) |id| {
        try update(store, &state, &changes, id, null);
        _ = scratch.reset(.{ .retain_with_limit = 64 << 10 });
    }
    const rule = x.rule();
    if (rule.limits.posting_bytes) |quota| {
        const previous = if (stream.state.search) |old| old.posting_bytes else 0;
        if (state.posting_bytes > quota and state.posting_bytes > previous) return error.TenantOverloaded;
    }
    const prefer_pages = switch (rule.indexes) {
        .shared => false,
        .adaptive => state.documents > layout.exact_limit or x.server.tenant_search_activity.busy(stream.prefix, started, false) or
            (state.partitioned and state.documents > layout.exact_limit / 2),
        .dedicated => true,
    };
    const promote_above: usize = if (rule.indexes == .dedicated) 0 else if (prefer_pages) 31 else layout.inline_limit;
    for (changes.keys(), changes.values()) |term, edits| {
        try layout.applyWithLimits(store, try store.address("p", term), &state, edits.items, promote_above, if (prefer_pages) 0 else layout.inline_limit / 2);
        _ = scratch.reset(.{ .retain_with_limit = 64 << 10 });
    }
    state.partitioned = prefer_pages or state.partitioned_lists != 0;
    if (whole and !state.complete) try advance(store, &state, data);
    if (deletes.items.len != 0) tx.deletes = try std.mem.concat(x.a, S, &.{ tx.deletes, deletes.items });
    state.maintenance_bytes +|= budget.bytes_written;
    state.maintenance_writes +|= budget.writes;
    state.maintenance_ns +|= time.monotonicNs() -| started;
    return state;
}

const Sink = struct {
    x: Access,
    ids: engine.Terms = .empty,

    pub fn add(self: *Sink, id: S) !void {
        try self.x.key(id);
        const item = try self.ids.getOrPut(self.x.a, id);
        if (!item.found_existing) {
            if (self.ids.count() > self.x.rule().limits.candidates) return error.SqlProgramLimitExceeded;
            item.key_ptr.* = try self.x.a.dupe(u8, id);
        }
    }
};

// Native predicates travel over the retained, typed owner-read path.
// Each owner pins a primary cut and returns the same predicate digest.
// Reject an older owner that ignored the field, including on empty pages.
fn native(x: Access, q: engine.Query) !engine.Terms {
    const R = local.storage_db_types.RelationalRowQuery;
    var req = @import("../../http_route_helpers.zig").OwnedScanKeysRequest{
        .from = x.bounds.from,
        .to = x.bounds.to,
        .opts = .{
            .inclusive_from = true,
            .exclusive_to = true,
            .include_documents = true,
            .limit = 256,
            .row_policy_database = "default",
            .row_policy_principal_proof = x.proof,
            .execution_deadline_ns = x.context.deadline_ns,
            .cancellation = x.context.cancellation,
            .relational_query = .{ .fields = &.{}, .auto_index = true, .page_bytes = 256 << 10, .schema_version = x.table.schema_version },
        },
    };
    var digest: [32]u8 = undefined;
    if (q.full_text) |query_text| {
        const name = x.entry.native_text_index orelse return error.Forbidden;
        req.opts.relational_query.?.text_filter = .{ .query = query_text, .index = name, .memory_bytes = x.rule().limits.index_read_bytes };
        std.crypto.hash.sha2.Sha256.hash(query_text, &digest, .{});
    } else {
        const vector = q.vector.?.array.items;
        const values = try x.a.alloc(f32, vector.len);
        for (values, vector) |*v, n| v.* = @floatCast(try engine.scoring.component(n));
        const filter: R.TenantVector = .{
            .index = x.entry.native_vector_index orelse return error.Forbidden,
            .vector = values,
            .k = @intCast(@min(x.rule().limits.candidates, 4095, @max(@as(usize, 64), 4 * (q.offset + q.limit)))),
        };
        req.opts.relational_query.?.tenant_vector = filter;
        digest = filter.digest();
    }
    if (x.filter) |f| try @import("antfly_source_root").antfly_sources.http_server.injectRowFilterIntoScanRequest(x.a, &req, f);
    const source = x.server.table_reads orelse return error.ReadUnavailable;
    const view = (try source.openRelationalRead(x.a, x.table.physical_name, req.from, req.to, req.opts, .read_index)) orelse return error.SqlStatementReadUnavailable;
    defer view.deinit();
    if (!std.meta.eql(view.text_filter_digest, @as(?[32]u8, digest))) return error.UnsupportedSqlExecution;
    var sink = Sink{ .x = x };
    var work: usize = 0;
    while (true) {
        try x.context.ensureActive();
        var page = try view.next(x.scratchAllocator(), 256);
        defer page.deinit();
        work += 1;
        if (work > 4096 or page.rows.len > 256) return error.SqlProgramLimitExceeded;
        for (page.rows) |row| {
            if (row.schema_version != x.table.schema_version) return error.PreparedGenerationChanged;
            try sink.add(row.id);
        }
        if (page.after == null) break;
    }
    return sink.ids;
}

fn candidates(x: Access, stream: Stream, q: engine.Query, budget: *Budget) !engine.Terms {
    var sink = Sink{ .x = x };
    var scratch = std.heap.ArenaAllocator.init(x.scratchAllocator());
    defer scratch.deinit();
    const store = Store{ .a = scratch.allocator(), .x = x, .stream = stream, .budget = budget };
    const terms = try engine.terms(x.a, q.text, q.vector);
    for (terms.keys()) |term| {
        try layout.collect(store, try store.address("p", term), stream.state.search.?.generation, &sink);
        _ = scratch.reset(.{ .retain_with_limit = 64 << 10 });
    }
    return sink.ids;
}

// On dense hits a single signed range read avoids hundreds of remote
// point lookups. A short page cannot prove a miss. Only use the scan if
// it actually contains every candidate, otherwise fall back to points.
fn denseRows(x: Access, ids: engine.Terms) !?S {
    // This scan is speculative. Leave room for the retained response.
    // If unrelated rows fill this local allowance, retry with point reads.
    const backing = x.scratchAllocator();
    const free = local.sql_memory_budget.headroom(backing) orelse std.math.maxInt(usize);
    var budget: local.sql_memory_budget = .{ .backing = backing, .limit = @min(free / 2, 2 * layout.max_bytes) };
    return denseRowsWithin(x, ids, budget.allocator()) catch |err| {
        if (err == error.OutOfMemory and budget.allocationFailureIsLocal()) return null;
        return err;
    };
}

fn denseRowsWithin(x: Access, ids: engine.Terms, allocator: A) !?S {
    var scratch = std.heap.ArenaAllocator.init(allocator);
    defer scratch.deinit();
    var scoped = x;
    scoped.a = scratch.allocator();
    const data = try scoped.scan("{}", true);
    if (data.len > layout.max_bytes) return null;
    var remaining = try ids.clone(scoped.a);
    var lines = std.mem.tokenizeScalar(u8, data, '\n');
    var out: std.ArrayList(u8) = .empty;
    while (lines.next()) |line| {
        try x.context.ensureActive();
        const id = (try record_reader.parseFromSliceLeaky(struct { _id: S }, scoped.a, line, .{ .ignore_unknown_fields = true }))._id;
        if (!ids.contains(id)) continue;
        if (!remaining.swapRemove(id)) return error.InvalidSqlBackendResponse;
        try out.appendSlice(scoped.a, line);
        try out.append(scoped.a, '\n');
    }
    if (remaining.count() != 0) return null;
    return try x.a.dupe(u8, out.items);
}

const Ranked = struct {
    responses: []const struct { hits: struct { hits: []const struct { _id: S } } },

    fn parse(a: A, result: S) !Ranked {
        const ranked = try record_reader.parseFromSliceLeaky(Ranked, a, result, .{ .ignore_unknown_fields = true });
        if (ranked.responses.len != 1) return error.InvalidSqlBackendResponse;
        return ranked;
    }
};

fn recallAtK(a: A, sample: S, reference: S) !f64 {
    const actual = (try Ranked.parse(a, sample)).responses[0].hits.hits;
    const expected = (try Ranked.parse(a, reference)).responses[0].hits.hits;
    if (expected.len == 0) return 1;
    var ids: std.StringHashMapUnmanaged(void) = .empty;
    for (actual) |hit| try ids.put(a, hit._id, {});
    var n: usize = 0;
    for (expected) |hit| n += @intFromBool(ids.contains(hit._id));
    return @as(f64, @floatFromInt(n)) / @as(f64, @floatFromInt(expected.len));
}

pub fn query(x: Access, input: engine.Input, name: S, whole: bool, adapter: *@import("execution.zig").Adapter, work: *@import("antfly_local_sources").common_config.TenantProfile.placement_types.control.Work) !S {
    const postings = @import("tenant_postings.zig");
    const start = time.monotonicNs();
    const q = input.query;
    const stream = try Stream.open(x);
    const state = stream.state.search orelse layout.State{ .generation = 0, .schema = x.table.schema_version };
    _ = x.server.tenant_search_activity.busy(stream.prefix, start, true);
    var plan = if (q.query == null and q.filter_query == null)
        state.plan(x.table.schema_version, q.text != null, q.vector != null, q.indexed)
    else
        layout.Plan.scan;
    var budget: Budget = .{};
    var ids: engine.Terms = .empty;
    var secondary = if (whole and (q.full_text != null or (q.vector != null and plan != .scan)))
        try @import("tenant_controller.zig").secondary(x, adapter, stream, q.full_text != null)
    else
        null;
    const index_owner = if (secondary) |s| s.access else x;
    if (q.full_text != null) {
        if (index_owner.entry.native_text_index == null) return error.Forbidden;
        if (!state.complete or state.schema != x.table.schema_version) return error.VersionConflict;
        ids = try native(index_owner, q);
        plan = .full_text;
    } else if (plan != .scan) {
        // A scoped HBC top K is sound only for a whole-tenant reader.
        // Never fill K with forbidden rows and filter the shortlist later.
        const hbc: ?engine.Terms = if (whole and q.vector != null and index_owner.entry.native_vector_index != null)
            native(index_owner, q) catch |err| switch (err) {
                error.IndexNotFound, error.IndexRebuilding, error.DenseSnapshotNeedsPrimary, error.UnsupportedSqlExecution, error.SqlStatementReadUnavailable, error.IncompletePublishedSnapshot => null,
                else => return err,
            }
        else
            null;
        if (hbc) |hits| {
            var unioned = Sink{ .x = x, .ids = hits };
            if (q.text) |text| {
                const lexical = try candidates(x, stream, .{ .text = text }, &budget);
                for (lexical.keys()) |id| try unioned.add(id);
            }
            ids = unioned.ids;
            plan = if (q.text != null) .hbc_hybrid else .hbc;
        } else {
            // The angular fallback uses only the primary's postings.
            secondary = null;
            ids = try candidates(x, stream, q, &budget);
        }
    }
    const dense = if (whole and ids.count() >= 64 and state.documents <= 512 and ids.count() * 2 >= state.documents)
        try denseRows(x, ids)
    else
        null;
    const rows = if (plan == .scan)
        try x.scan(try input.scanBody(x.a), true)
    else
        dense orelse try postings.hydrate(x, ids.keys());
    const result = try engine.run(x.a, rows, input, x.tenant, x.bounds.from, x.entry.tenant_column, name, x.context);
    const elapsed = time.monotonicNs() -| start;
    const recall: ?f64 = if (!q.audit_recall) null else if (plan == .scan) 1 else blk: {
        const full = try x.scan("{}", true);
        const exact = try engine.run(x.a, full, input, x.tenant, x.bounds.from, x.entry.tenant_column, name, x.context);
        break :blk try recallAtK(x.a, result, exact);
    };
    if (secondary) |s| try s.recheck(adapter);
    try postings.recheck(x, stream);
    work.candidates = if (plan == .scan) std.mem.countScalar(u8, rows, '\n') else ids.count();
    work.index_bytes = budget.bytes_read;
    if (!q.index_stats) return result;
    const visible = std.mem.countScalar(u8, rows, '\n');
    const stats = .{
        .plan = plan,
        .secondary = secondary != null,
        .sequence = stream.state.sequence,
        .generation = state.generation,
        .complete = state.complete and state.schema == x.table.schema_version,
        .documents = state.documents,
        .labels = state.labels,
        .vectors = state.vectors,
        .postings = state.postings,
        .posting_bytes = state.posting_bytes,
        .partitioned = state.partitioned,
        .partitioned_lists = state.partitioned_lists,
        .maintenance_bytes = state.maintenance_bytes,
        .maintenance_writes = state.maintenance_writes,
        .maintenance_ns = state.maintenance_ns,
        .index_reads = budget.reads,
        .index_bytes_read = budget.bytes_read,
        .candidates = if (plan == .scan) visible else ids.count(),
        .dense_read = dense != null,
        .visible = visible,
        .elapsed_ns = elapsed,
        .recall_at_k = recall,
    };
    var response = try std.json.parseFromSliceLeaky(Json, x.a, result, .{ .parse_numbers = false });
    try response.object.put(x.a, "index_stats", try std.json.parseFromSliceLeaky(
        Json,
        x.a,
        try std.json.Stringify.valueAlloc(x.a, stats, .{ .emit_null_optional_fields = false }),
        .{},
    ));
    return std.json.Stringify.valueAlloc(x.a, response, .{});
}

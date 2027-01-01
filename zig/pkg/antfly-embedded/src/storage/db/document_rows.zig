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

//! Retained document SQL read view. Shares docstore snapshot, schema epoch,
//! owner-prefix traversal, TTL and authorization machinery with native reads.
const std = @import("std");
const Types = @import("read_session_types").types;
const Source = @import("read_session_source_types").types;
const store_mod = Source.store;
const registry = Source.schema_registry;
const types = Types.types;
const internal = Source.internal;
const time = Source.platform.time;
const ttl = Source.ttl;
const graph = Source.graph;
const document = Source.document;
const catalog = Source.catalog;
const scalar = Source.scalar;
const View = Types.view;

pub const Session = Implementation;

pub const Implementation = struct {
    privacy: ?Source.privacy_read.PolicySnapshot = null,
    required_indexes: ?Source.required_sql_indexes.Lease = null,
    policy: ?*Source.row_policy_bundle.ReadEvaluation = null,
    row_policy_lease: ?Source.row_policy_gate.Gate.Lease = null,
    range_proofs: ?[]const Types.range_protection.Proof = null,
    text: ?*Source.text_rows.Owner = null,
    vector_keys: ?[]const []const u8 = null,
    vector_digest: ?[32]u8 = null,
    vector_position: usize = 0,
    preparation_runtime: ?Source.relational_expression.PreparationRuntime = null,
    alloc: std.mem.Allocator,
    arena: std.heap.ArenaAllocator,
    store: *store_mod.DocStore,
    txn: store_mod.DocStore.Txn,
    schema: ?registry.SchemaView,
    table: catalog.Table,
    projection: document.Projection,
    include_document: bool,
    page_bytes: usize,
    include_primary_digest: bool,
    condition_projection: document.Projection,
    conditions: []const types.RelationalRowQuery.Condition,
    filter: ?graph.PreparedPatternFilter,
    range: types.ByteRange,
    from: []const u8,
    to: []const u8,
    inclusive_from: bool,
    exclusive_to: bool,
    lower: []const u8,
    upper: []const u8,
    after: std.ArrayListUnmanaged(u8) = .empty,
    count_candidate: bool,
    started: bool = false,
    done: bool = false,
    failed: bool = false,
    now_ns: u64,
    cancellation: @FieldType(types.ScanOptions, "cancellation"),
    deadline_ns: ?u64,

    /// Takes ownership of txn on every outcome; clones the borrowed epoch.
    pub fn openSnapshot(alloc: std.mem.Allocator, store: *store_mod.DocStore, txn: store_mod.DocStore.Txn, schema: ?registry.SchemaView, range: types.ByteRange, from: []const u8, to: []const u8, opts: types.ScanOptions, now_ns: u64) !*Session {
        return openSnapshotImpl(alloc, store, txn, schema, range, from, to, opts, now_ns, null);
    }
    /// Selection transfers only on success; txn transfers on every outcome.
    pub fn openTextSnapshot(alloc: std.mem.Allocator, store: *store_mod.DocStore, txn: store_mod.DocStore.Txn, schema: ?registry.SchemaView, range: types.ByteRange, from: []const u8, to: []const u8, opts: types.ScanOptions, now_ns: u64, text: *Source.text_rows.Owner) !*Session {
        return openSnapshotImpl(alloc, store, txn, schema, range, from, to, opts, now_ns, text);
    }
    fn openSnapshotImpl(alloc: std.mem.Allocator, store: *store_mod.DocStore, txn: store_mod.DocStore.Txn, schema: ?registry.SchemaView, range: types.ByteRange, from: []const u8, to: []const u8, opts: types.ScanOptions, now_ns: u64, text: ?*Source.text_rows.Owner) !*Session {
        var read = txn;
        errdefer read.abort();
        try Source.transactions.checkExternalReadAdmission(&read);
        if (schema) |view| if (view.storageMode() != .document) return error.UnsupportedSqlExecution;
        if (opts.include_range_proofs) if (schema) |view| if (view.tableSchema().ttl_duration_ns != 0) return error.UnsupportedSqlExecution;
        if (opts.relational_query_json.len > 1024 * 1024 or opts.limit > 4096) return error.InvalidRelationalRowsRequest;
        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const owned = arena.allocator();
        const input = opts.relational_query orelse try Source.record_reader.parseFromSliceLeaky(types.RelationalRowQuery, owned, opts.relational_query_json, .{ .allocate = .alloc_always, .parse_numbers = false, .ignore_unknown_fields = true });
        if (input.page_bytes == 0 or input.page_bytes > 16 * 1024 * 1024) return error.InvalidRelationalRowsRequest;
        if (input.fields.len > 256 or input.conditions.len > 256 or input.index != null or input.after != null or input.lower != null or input.upper != null) return error.InvalidRelationalRowsRequest;
        if (input.text_filter) |filter| {
            if (text == null or !text.?.matches(filter)) return error.InvalidTextFilterOwner;
            if (input.auto_index != (filter.format == .query_string)) return error.UnsupportedSqlExecution;
        } else if (text != null) return error.InvalidTextFilterOwner;
        const version = if (schema) |view| view.version() else 0;
        if (input.schema_version) |expected| if (expected != version) return error.PreparedGenerationChanged;
        const layout = if (schema) |view| if (view.validator()) |validator| validator.document_layout else null else null;
        const columns = if (layout) |value| value.columns else &.{};
        const table: catalog.Table = .{ .id = 0, .physical_name = "", .schema_version = version, .storage_mode = .document, .columns = columns, .column_index = if (layout) |value| &value.by_name else null };
        const projection = try document.Projection.init(owned, table, input.fields);
        const condition_fields = try owned.alloc([]const u8, input.conditions.len);
        for (input.conditions, condition_fields) |condition, *field| {
            _ = try table.column(condition.column);
            field.* = condition.column;
            if (condition.collation) |collation| if (!std.mem.eql(u8, collation, "binary")) return error.UnsupportedSqlExecution;
            switch (condition.op) {
                .eq, .ne, .lt, .lte, .gt, .gte, .is_null, .is_not_null => {},
                else => return error.UnsupportedSqlExecution,
            }
        }
        const condition_projection = try document.Projection.init(owned, table, condition_fields);
        const conditions = try owned.alloc(types.RelationalRowQuery.Condition, input.conditions.len);
        for (input.conditions, conditions) |condition, *copy| {
            copy.* = condition;
            copy.column = try owned.dupe(u8, condition.column);
            copy.collation = if (condition.collation) |collation| try owned.dupe(u8, collation) else null;
            copy.value = if (condition.value) |value| try Source.typed_json.clone(owned, value) else null;
        }
        var filter = if (opts.filter_query_json.len != 0) try graph.PreparedPatternFilter.init(alloc, opts.filter_query_json) else null;
        errdefer if (filter) |*compiled| compiled.deinit();
        const lower_raw = if (from.len == 0 or std.mem.order(u8, from, range.start) == .lt) range.start else from;
        const upper_raw = if (to.len == 0 or (range.end.len != 0 and std.mem.order(u8, range.end, to) == .lt)) range.end else to;
        const session = try alloc.create(Implementation);
        errdefer alloc.destroy(session);
        session.* = .{
            .text = text,
            .range_proofs = if (opts.include_range_proofs) try Types.range_protection.capture(owned, &read, lower_raw, upper_raw) else null,
            .alloc = alloc,
            .arena = undefined,
            .store = store,
            .txn = read,
            .schema = null,
            .table = table,
            .projection = projection,
            .include_document = opts.sql_document_preimage,
            .page_bytes = input.page_bytes,
            .include_primary_digest = opts.include_content_hashes or opts.sql_document_preimage,
            .condition_projection = condition_projection,
            .conditions = conditions,
            .filter = filter,
            .range = .{ .start = try owned.dupe(u8, range.start), .end = try owned.dupe(u8, range.end) },
            .count_candidate = input.fields.len == 0 and opts.row_policy_principal_proof.len == 0 and input.expression_equalities.len == 0,
            .from = try owned.dupe(u8, from),
            .to = try owned.dupe(u8, to),
            .inclusive_from = opts.inclusive_from,
            .exclusive_to = opts.exclusive_to,
            .lower = try internal.documentRangeLowerAlloc(owned, lower_raw),
            .upper = if (upper_raw.len != 0) (try internal.documentRangeUpperAlloc(owned, upper_raw)) orelse &.{internal.user_namespace + 1} else &.{internal.user_namespace + 1},
            .now_ns = now_ns,
            .cancellation = opts.cancellation,
            .deadline_ns = opts.execution_deadline_ns,
        };
        // Epoch retain is the last fallible initialization boundary.
        session.schema = if (schema) |view| view.clone() else null;
        // Move arena state only after all initializer allocations. Copying it
        // before bounds/proofs allocate a new chunk loses that chunk on close.
        session.arena = arena;
        return session;
    }

    pub fn requiredIndexesDigest(self: *const Implementation) ?[32]u8 {
        return if (self.required_indexes) |lease| lease.digest else null;
    }

    pub fn textFilterDigest(self: *const Implementation) ?[32]u8 {
        return if (self.text) |text| text.query_digest else self.vector_digest;
    }

    pub fn deinit(self: *Implementation) void {
        if (self.required_indexes) |*lease| lease.deinit();
        if (self.text) |text| text.deinit();
        if (self.policy) |evaluation| evaluation.deinit();
        if (self.row_policy_lease) |*lease| lease.release();
        self.txn.abort();
        if (self.schema) |*schema| schema.release();
        if (self.filter) |*filter| filter.deinit();
        self.after.deinit(self.alloc);
        self.arena.deinit();
        self.alloc.destroy(self);
    }

    pub fn rangeProofs(self: *Implementation, alloc: std.mem.Allocator) ![]Types.range_protection.Proof {
        try self.checkpoint();
        return alloc.dupe(Types.range_protection.Proof, self.range_proofs orelse return error.SqlRangeTrackingRequired);
    }

    fn checkpoint(self: *const Implementation) !void {
        if (self.failed) return error.InvalidSqlBackendResponse;
        if (self.cancellation) |token| try token.check();
        if (self.deadline_ns) |deadline| if (time.monotonicNs() >= deadline) return error.DeadlineExceeded;
        if (self.row_policy_lease) |*lease| try lease.checkAt(@intCast(@divFloor(time.realtimeNs(), std.time.ns_per_s)));
    }

    /// Uses the same pinned public validator as native schema admission. SQL
    /// does not implement a second defaults/coercion/generated-value engine.
    /// All output belongs to the bounded caller arena.
    pub fn normalizeRows(self: *Implementation, alloc: std.mem.Allocator, writes: []const types.BatchWrite) ![]types.BatchWrite {
        if (self.privacy) |policy| if (policy.prepared.policy.mode != .monitor) return error.UnsupportedSqlExecution;
        if (writes.len > 4096) return error.InvalidArgument;
        const result = try alloc.alloc(types.BatchWrite, writes.len);
        // Parse/validator scratch is row-local, not retained for the batch.
        // Only canonical bytes and null provenance cross the commit boundary.
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        var total: usize = 0;
        for (writes, result) |write, *out| {
            try self.checkpoint();
            _ = scratch.reset(.retain_capacity);
            const temporary = scratch.allocator();
            var value = try std.json.parseFromSliceLeaky(std.json.Value, temporary, write.value, .{ .parse_numbers = false });
            if (value != .object) return error.InvalidBatchRequest;
            // A JSON column's SQL NULL is represented by absence, whereas a
            // JSON null datum is an explicit null member in document storage.
            for (self.table.columns) |column| if (column.document_path.len == 0 and column.type == .json) {
                if (value.object.get(column.path)) |cell| if (cell == .null) {
                    const explicit = for (write.json_null_fields) |name| {
                        if (std.mem.eql(u8, name, column.path)) break true;
                    } else false;
                    if (!explicit) _ = value.object.orderedRemove(column.path);
                };
            };
            var authoritative_nulls: ?[]const []const u8 = null;
            if (self.schema) |view| if (view.validator()) |validator| {
                const preparation = if (self.preparation_runtime) |runtime| validator.forPreparation(runtime) else validator;
                const prepared = try preparation.prepareTypedValueWithNulls(temporary, temporary, &value, write.json_null_fields, false);
                authoritative_nulls = prepared.fields;
            };
            var null_set: std.StringHashMapUnmanaged(void) = .empty;
            if (authoritative_nulls) |names| for (names) |name| try null_set.put(temporary, name, {});
            var json_nulls: std.ArrayList([]const u8) = .empty;
            for (self.table.columns) |column| if (column.type == .json) {
                if (value.object.get(column.path)) |cell| if (cell == .null) {
                    if (authoritative_nulls != null and !null_set.contains(column.path)) {
                        // Generated SQL NULL remains absence in document
                        // storage, not an accidental JSON null datum.
                        _ = value.object.orderedRemove(column.path);
                    } else try json_nulls.append(alloc, try alloc.dupe(u8, column.path));
                };
            };
            const bytes = try std.json.Stringify.valueAlloc(alloc, value, .{});
            total = std.math.add(usize, total, bytes.len +| write.key.len) catch return error.RelationalRowResultTooLarge;
            if (total > 16 * 1024 * 1024) return error.RelationalRowResultTooLarge;
            out.* = .{ .key = try alloc.dupe(u8, write.key), .value = bytes, .json_null_fields = try json_nulls.toOwnedSlice(alloc) };
        }
        try self.checkpoint();
        return result;
    }

    /// The persisted cardinality covers the entire owned range, including
    /// rows awaiting TTL cleanup. Only use it when physical and visible
    /// membership agree. A declined probe must leave the cursor untouched.
    pub fn countRows(self: *Implementation) !?u64 {
        try self.checkpoint();
        if (!self.count_candidate or self.started or self.done or self.from.len != 0 or self.to.len != 0 or
            self.conditions.len != 0 or self.filter != null or self.privacy != null or self.range_proofs != null or
            self.include_document or self.include_primary_digest or self.text != null or self.vector_keys != null) return null;
        if (self.schema) |schema| if (schema.visibilityTtlDurationNs() != 0) return null;
        // A late-opened scan may pair newer ownership bounds with a
        // statement's older transaction. Its counter belongs to the range
        // in the transaction. Decline if the cursor would clip that range.
        const raw = self.txn.get(Source.range_state.range_key) catch |err| switch (err) {
            error.NotFound => null, // The implicit owner range is unbounded.
            else => return err,
        };
        const pinned = if (raw) |bytes| try Source.range_state.decodeRangeBorrowed(bytes) else types.ByteRange{ .start = "", .end = "" };
        if (!std.mem.eql(u8, pinned.start, self.range.start) or !std.mem.eql(u8, pinned.end, self.range.end)) return null;
        const count = try Source.range_cardinality.loadOrProveEmptyFromTxn(&self.txn);
        try self.checkpoint();
        return count;
    }

    pub fn next(self: *Implementation, alloc: std.mem.Allocator, limit: u32) !View.Page {
        if (limit == 0 or limit > 4096) return error.InvalidRelationalRowsBudget;
        try self.checkpoint();
        errdefer self.failed = true;
        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const owned = arena.allocator();
        if (self.done) return .{ .arena = arena, .rows = &.{}, .after = null };
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        const lower = if (self.started) blk: {
            const prefix = try internal.documentExactPrefixAlloc(owned, self.after.items);
            prefix[prefix.len - 1] = 1;
            break :blk prefix;
        } else self.lower;
        const Context = struct {
            session: *Implementation,
            owned: std.mem.Allocator,
            scratch: *std.heap.ArenaAllocator,
            rows: std.ArrayList(View.Row) = .empty,
            limit: u32,
            visited: usize = 0,
            bytes: usize = 0,
            begin: u64,
            more: bool = false,
            previous_after: []const u8 = "",

            fn admit(raw: ?*anyopaque, candidate: []const u8) !store_mod.DocStore.ScanAction {
                const ctx: *@This() = @ptrCast(@alignCast(raw.?));
                try ctx.session.checkpoint();
                if (ctx.visited != 0 and (ctx.rows.items.len >= ctx.limit or ctx.visited >= 1024 or ctx.bytes >= ctx.session.page_bytes or time.monotonicNs() -| ctx.begin >= 5 * std.time.ns_per_ms)) {
                    ctx.more = true;
                    return .stop;
                }
                _ = ctx.scratch.reset(.retain_capacity);
                ctx.previous_after = try ctx.scratch.allocator().dupe(u8, ctx.session.after.items);
                const key = (try internal.decodePrimaryDocumentKeyAlloc(ctx.scratch.allocator(), candidate)) orelse return error.InvalidInternalUserKey;
                if (ctx.session.to.len != 0) {
                    const order = std.mem.order(u8, key, ctx.session.to);
                    if (order == .gt or (order == .eq and ctx.session.exclusive_to)) return .stop;
                }
                if (ctx.session.range.end.len != 0 and std.mem.order(u8, key, ctx.session.range.end) != .lt) return .stop;
                try ctx.session.after.resize(ctx.session.alloc, key.len);
                @memcpy(ctx.session.after.items, key);
                ctx.session.started = true;
                ctx.visited += 1;
                return .@"continue";
            }

            fn visit(raw: ?*anyopaque, _: []const u8, bytes: []const u8) !store_mod.DocStore.ScanAction {
                const ctx: *@This() = @ptrCast(@alignCast(raw.?));
                const session = ctx.session;
                const key = session.after.items;
                if (!session.range.contains(key) or (session.from.len != 0 and !session.inclusive_from and std.mem.eql(u8, session.from, key))) return .@"continue";
                if (bytes.len > 16 * 1024 * 1024) return error.RelationalRowResultTooLarge;
                const temporary = ctx.scratch.allocator();
                const duration = if (session.schema) |schema| schema.visibilityTtlDurationNs() else 0;
                const version: u64 = version: {
                    const ttl_key = try internal.ttlKeyAlloc(temporary, key);
                    const timestamp = session.txn.get(ttl_key) catch |err| switch (err) {
                        error.NotFound => null,
                        else => return err,
                    };
                    if (timestamp) |value| {
                        const source = ttl.sourceTimestamp(value) orelse return error.InvalidData;
                        if (duration != 0 and ttl.isExpired(source, duration, session.now_ns)) return .@"continue";
                        break :version std.mem.readInt(u64, value[0..8], .little);
                    }
                    break :version 0;
                };
                if (session.policy) |evaluation| if (!try evaluation.permitsDocument(bytes)) return .@"continue";
                const visible = if (session.privacy) |policy| try Source.privacy_read.project(temporary, policy, key, bytes, &session.txn) else bytes;
                const root = try std.json.parseFromSliceLeaky(std.json.Value, temporary, visible, .{ .parse_numbers = false });
                if (session.filter) |*filter| if (!try filter.compiled.matchesPreservedNumbers(temporary, key, root)) return .@"continue";
                if (session.conditions.len != 0) {
                    const condition_row = try session.condition_projection.projectValue(temporary, key, 0, root);
                    for (session.conditions) |condition| {
                        const cell = try condition_row.cell(condition.column);
                        const rhs = condition.value orelse .null;
                        const matched = switch (condition.op) {
                            .is_null => cell.sql_null,
                            .is_not_null => !cell.sql_null,
                            else => blk: {
                                if (cell.sql_null or rhs == .null) break :blk false;
                                const order = try compareCondition(temporary, session.condition_projection, condition.column, cell, rhs);
                                break :blk switch (condition.op) {
                                    .eq => order == .eq,
                                    .ne => order != .eq,
                                    .lt => order == .lt,
                                    .lte => order != .gt,
                                    .gt => order == .gt,
                                    .gte => order != .lt,
                                    else => unreachable,
                                };
                            },
                        };
                        if (!matched) return .@"continue";
                    }
                }
                const charge = bytes.len +| key.len +| session.projection.columns.len *| 128 +| @sizeOf(View.Row);
                if (charge > 16 * 1024 * 1024) return error.RelationalRowResultTooLarge;
                if (charge > 16 * 1024 * 1024 - ctx.bytes) {
                    try session.after.resize(session.alloc, ctx.previous_after.len);
                    @memcpy(session.after.items, ctx.previous_after);
                    ctx.more = true;
                    return .stop;
                }
                const projected = try session.projection.projectValue(ctx.owned, key, version, root);
                const digest: ?[32]u8 = if (session.include_primary_digest) blk: {
                    var result: [32]u8 = undefined;
                    std.crypto.hash.sha2.Sha256.hash(bytes, &result, .{});
                    break :blk result;
                } else null;
                ctx.bytes += charge;
                try ctx.rows.append(ctx.owned, .{ .id = projected.id, .version = projected.version, .schema_version = session.table.schema_version, .value = projected.value, .typed_cells = projected.typed_cells, .sql_nulls = projected.sql_nulls, .expected_content_digest = digest, .document = if (session.include_document) try Source.typed_json.clone(ctx.owned, root) else null });
                return .@"continue";
            }
        };
        var context = Context{ .session = self, .owned = owned, .scratch = &scratch, .limit = limit, .begin = time.monotonicNs() };
        if (self.vector_keys) |keys| {
            while (self.vector_position < keys.len) : (self.vector_position += 1) {
                try self.checkpoint();
                const key = keys[self.vector_position];
                if (!self.range.contains(key) or (self.from.len != 0 and std.mem.lessThan(u8, key, self.from)) or
                    (self.to.len != 0 and std.mem.order(u8, key, self.to) != .lt)) continue;
                const physical = try internal.documentKeyAlloc(owned, key);
                if (try Context.admit(&context, physical) == .stop) break;
                const raw = self.txn.get(physical) catch |err| switch (err) {
                    error.NotFound => return error.IndexRebuilding,
                    else => return err,
                };
                if (raw.len > 16 * 1024 * 1024) return error.RelationalRowResultTooLarge;
                const bytes = try context.scratch.allocator().dupe(u8, raw);
                if (try Context.visit(&context, physical, bytes) == .stop) break;
            }
        } else if (self.text) |text| {
            var candidates = std.heap.ArenaAllocator.init(alloc);
            defer candidates.deinit();
            while (true) {
                try self.checkpoint();
                if (context.visited != 0 and (context.rows.items.len >= limit or context.visited >= 1024 or context.bytes >= self.page_bytes or time.monotonicNs() -| context.begin >= 5 * std.time.ns_per_ms)) {
                    context.more = true;
                    break;
                }
                if (text.position == text.count) {
                    if (text.exhausted) break;
                    const page = try text.cursor.?.nextPage(&text.pending, 4);
                    text.count = page.len;
                    text.position = 0;
                    text.exhausted = page.exhausted;
                    if (page.len == 0) {
                        context.more = !page.exhausted;
                        break;
                    }
                }
                _ = candidates.reset(.retain_capacity);
                const ca = candidates.allocator();
                const stored = try text.cursor.?.key(ca, text.pending[text.position]);
                const key = if (internal.isStoredDocumentRowKey(stored)) (try internal.decodePrimaryDocumentKeyAlloc(ca, stored)) orelse return error.InvalidInternalUserKey else stored;
                const from_order = std.mem.order(u8, key, self.from);
                const to_order = std.mem.order(u8, key, self.to);
                if (!self.range.contains(key) or (self.from.len != 0 and (from_order == .lt or (from_order == .eq and !self.inclusive_from))) or
                    (self.to.len != 0 and (to_order == .gt or (to_order == .eq and self.exclusive_to))))
                {
                    context.visited += 1;
                    text.position += 1;
                    continue;
                }
                const physical = try internal.documentKeyAlloc(ca, key);
                if (try Context.admit(&context, physical) == .stop) break;
                const raw = self.txn.get(physical) catch |err| switch (err) {
                    error.NotFound => {
                        text.position += 1;
                        continue;
                    },
                    else => return err,
                };
                // A subsequent timestamp lookup may retire a borrowed point
                // value. Keep the body in this candidate's resettable scratch.
                if (raw.len > 16 * 1024 * 1024) return error.RelationalRowResultTooLarge;
                const bytes = try context.scratch.allocator().dupe(u8, raw);
                if (try Context.visit(&context, physical, bytes) == .stop) break;
                text.position += 1;
            }
        } else try self.store.scanDocumentRowsReadTxnWithContext(&self.txn, lower, self.upper, &context, Context.admit, Context.visit);
        try self.checkpoint();
        self.done = !context.more;
        const owned_result_rows = try context.rows.toOwnedSlice(owned);
        const owned_result_after = if (context.more) if (self.text) |text| progress: {
            text.page_sequence = std.math.add(u64, text.page_sequence, 1) catch return error.SqlProgramLimitExceeded;
            break :progress try std.fmt.allocPrint(owned, "text:{d}", .{text.page_sequence});
        } else try owned.dupe(u8, self.after.items) else null;
        return .{ .arena = arena, .rows = owned_result_rows, .after = owned_result_after };
    }
};

/// Typed columns (timestamps, exact numerics, arrays, ranges) carry native
/// cells rather than JSON, so their pushed-down literal is decoded under the
/// same column declaration before comparing. Plain columns keep JSON order.
fn compareCondition(alloc: std.mem.Allocator, projection: document.Projection, name: []const u8, cell: catalog.Row.Cell, rhs: std.json.Value) !std.math.Order {
    if (cell.value != .null) return scalar.compare(cell.value, rhs);
    const column = for (projection.columns) |column| {
        if (std.mem.eql(u8, column.name, name)) break column;
    } else return error.InvalidSqlBackendResponse;
    const literal = try document.declaredCell(alloc, column, .{ .value = rhs, .sql_null = false });
    return scalar.compareDatums(cell, literal);
}

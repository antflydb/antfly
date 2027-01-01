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

//! Resolve logical images for a catalog-committed Iceberg WAL group.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const ingestion = @import("../serverless/lake_ingestion.zig");
const lookup = @import("lake_sql_cursor.zig").lookupSnapshotRow;
const A = std.mem.Allocator;
const CatalogTable = local.serverless_external_source_mod.lake_catalog.types.Table;
const Options = @import("../serverless/configured_object_store_support.zig").BindingObjectStoreOpenOptions;
const Context = local.api_operation.RequestContext;
const Table = local.sql_catalog.Table;
const projection = local.api_local_table_writes.table_write_source.changefeed_projection;

const LookupKey = @import("lake_sql_cursor.zig").LookupKey;

const IndexedGroup = struct {
    committed: ingestion.CommittedWalGroup,
    first_keys: []const ?LookupKey,

    fn init(a: A, group: ingestion.CommittedWalGroup, context: Context) !IndexedGroup {
        const batch = group.group.batch;
        const first = try a.alloc(?LookupKey, batch.changes.len);
        var seen: std.StringHashMap(void) = .init(a);
        defer seen.deinit();
        for (batch.changes, first) |change, *entry| {
            try context.ensureActive();
            const identity = try ingestion.rowId(a, batch.key_fields, change.row);
            if ((try seen.getOrPut(identity)).found_existing) {
                a.free(identity);
                entry.* = null;
            } else {
                entry.* = .{ .identity = identity, .row = change.row };
            }
        }
        return .{ .committed = group, .first_keys = first };
    }
};

/// Cache immutable committed WAL and its first-occurrence index. Re-read the
/// authoritative catalog on every request to qualify the interval and lineage.
pub const GroupCache = struct {
    const Owner = struct {
        identity: control.Digest,
        refs: std.atomic.Value(usize) = .init(1),
        arena: std.heap.ArenaAllocator,
        group: IndexedGroup,
        row_window_hint: std.atomic.Value(usize) = .init(64),
        key_window_hint: std.atomic.Value(usize) = .init(64),
        used: u64 = 0,

        fn release(self: *Owner) void {
            if (self.refs.fetchSub(1, .acq_rel) != 1) return;
            self.arena.deinit();
            std.heap.smp_allocator.destroy(self);
        }
    };

    mutex: std.atomic.Mutex = .unlocked,
    entries: [4]?*Owner = @splat(null),
    tick: u64 = 0,

    pub fn deinit(self: *GroupCache) void {
        for (&self.entries) |*entry| if (entry.*) |owner| {
            owner.release();
            entry.* = null;
        };
    }

    fn lookupLocked(self: *GroupCache, identity: control.Digest) ?*Owner {
        for (self.entries) |entry| if (entry) |owner| {
            if (!std.mem.eql(u8, &owner.identity, &identity)) continue;
            self.tick +%= 1;
            owner.used = self.tick;
            _ = owner.refs.fetchAdd(1, .monotonic);
            return owner;
        };
        return null;
    }

    fn acquire(self: *GroupCache, identity: control.Digest, binding: local.serverless_external_source_catalog_binding.Binding, options: Options, catalog_context: local.serverless_external_source_mod.lake_catalog.types.Context, metadata: CatalogTable, snapshot: i64, context: Context) !*Owner {
        const sync = @import("antfly_platform").sync;
        sync.lockYielding(&self.mutex);
        const cached = self.lookupLocked(identity);
        self.mutex.unlock();
        if (cached) |owner| return owner;

        const heap = std.heap.smp_allocator;
        const owner = try heap.create(Owner);
        errdefer heap.destroy(owner);
        var arena = std.heap.ArenaAllocator.init(heap);
        errdefer arena.deinit();
        const a = arena.allocator();
        const committed = try ingestion.readCommittedWalGroup(a, binding, options, catalog_context, metadata, snapshot);
        owner.* = .{ .identity = identity, .group = try IndexedGroup.init(a, committed, context), .arena = arena };
        if (arena.queryCapacity() > 32 * 1024 * 1024) return owner;

        sync.lockYielding(&self.mutex);
        defer self.mutex.unlock();
        if (self.lookupLocked(identity)) |winner| {
            owner.release();
            return winner;
        }
        var target: ?usize = null;
        var oldest: u64 = std.math.maxInt(u64);
        for (self.entries, 0..) |entry, index| {
            const existing = entry orelse {
                target = index;
                break;
            };
            if (existing.refs.load(.acquire) != 1 or existing.used > oldest) continue;
            oldest = existing.used;
            target = index;
        }
        if (target) |index| {
            if (self.entries[index]) |retired| retired.release();
            self.entries[index] = owner;
            self.tick +%= 1;
            owner.used = self.tick;
            _ = owner.refs.fetchAdd(1, .monotonic);
        }
        return owner;
    }
};

/// Resolve one logical commit from a durable position. The schema resolver
/// supplies the relation view for each physical snapshot selected by the
/// catalog. The returned position is suitable for acknowledgment after the
/// whole transaction is delivered.
const CommittedGroup = struct {
    position: ingestion.CommittedWalPosition,
    indexed: IndexedGroup,
    cached: ?*GroupCache.Owner,
    before_table: ?Table,
    after_table: Table,
};

fn loadNext(a: A, binding: local.serverless_external_source_catalog_binding.Binding, options: Options, metadata: CatalogTable, after: ingestion.CommittedWalPosition, schemas: anytype, context: Context, cache: ?*GroupCache, table_binding: control.Digest) !?CommittedGroup {
    const interval = (try ingestion.nextCommittedWalInterval(a, metadata, after)) orelse return null;
    const normalized = try context.platformDeadline();
    const catalog_context: local.serverless_external_source_mod.lake_catalog.types.Context = .{
        .io = options.io,
        .deadline_ns = normalized.deadline_ns,
        .cancellation = local.storage_object_storage.CancellationToken.fromCallback(normalized.cancellation.ptr, normalized.cancellation.is_cancelled_fn),
    };
    const cached = if (cache) |owner| try owner.acquire(
        control.hash(.{ .domain = "antfly:committed-iceberg-group:v1", .binding = table_binding, .uuid = after.table_uuid, .interval = interval }),
        binding,
        options,
        catalog_context,
        metadata,
        interval.snapshot,
        context,
    ) else null;
    errdefer if (cached) |owner| owner.release();
    const indexed = if (cached) |owner| owner.group else try IndexedGroup.init(a, try ingestion.readCommittedWalGroup(a, binding, options, catalog_context, metadata, interval.snapshot), context);
    const before_table = if (interval.parent) |parent| try schemas.tableAt(a, parent, metadata, context) else null;
    const after_table = try schemas.tableAt(a, interval.snapshot, metadata, context);
    return .{
        .position = .{ .table_uuid = try a.dupe(u8, after.table_uuid), .snapshot = interval.snapshot, .through = interval.through },
        .indexed = indexed,
        .cached = cached,
        .before_table = before_table,
        .after_table = after_table,
    };
}

fn validatePosition(position: ingestion.CommittedWalPosition) !void {
    if (position.table_uuid.len == 0 or position.table_uuid.len > 128 or !std.unicode.utf8ValidateSlice(position.table_uuid))
        return error.ChangefeedResynchronizationRequired;
    if (position.snapshot) |id| {
        if (id <= 0) return error.ChangefeedResynchronizationRequired;
    } else if (position.through != 0) return error.ChangefeedResynchronizationRequired;
}

/// Private continuation for the delivery receipt. The caller derives scope
/// from the enrolled feed identity and epoch and obtains the value from
/// metadata, so it carries no authorization on its own.
pub fn encodePosition(a: A, scope: [32]u8, table_id: u64, position: ingestion.CommittedWalPosition) ![]const u8 {
    return encodeVector(a, scope, &.{.{ .table_id = table_id, .position = position }});
}

pub const TablePosition = struct {
    table_id: u64,
    position: ingestion.CommittedWalPosition,
};

const StreamVector = struct {
    version: std.json.Value,
    scope: [32]u8,
    tables: []const TablePosition,
};

fn validateVector(tables: []const TablePosition) !void {
    if (tables.len == 0 or tables.len > control.max_tables) return error.ChangefeedResynchronizationRequired;
    for (tables, 0..) |entry, index| {
        if (entry.table_id == 0 or (index != 0 and tables[index - 1].table_id >= entry.table_id))
            return error.ChangefeedResynchronizationRequired;
        try validatePosition(entry.position);
    }
}

pub fn encodeVector(a: A, scope: [32]u8, tables: []const TablePosition) ![]const u8 {
    try validateVector(tables);
    const bytes = try std.json.Stringify.valueAlloc(a, StreamVector{ .version = .{ .integer = 3 }, .scope = scope, .tables = tables }, .{});
    defer a.free(bytes);
    const codec = std.base64.url_safe_no_pad.Encoder;
    const len = codec.calcSize(bytes.len);
    if (len > control.max_provider_context_bytes) return error.ChangefeedBackpressure;
    return codec.encode(try a.alloc(u8, len), bytes);
}

fn decodeVector(a: A, scope: [32]u8, text: []const u8) ![]const TablePosition {
    if (text.len == 0 or text.len > control.max_provider_context_bytes) return error.ChangefeedResynchronizationRequired;
    const codec = std.base64.url_safe_no_pad.Decoder;
    const len = codec.calcSizeForSlice(text) catch return error.ChangefeedResynchronizationRequired;
    const bytes = try a.alloc(u8, len);
    codec.decode(bytes, text) catch return error.ChangefeedResynchronizationRequired;
    const vector = record_reader.parseFromSliceLeaky(StreamVector, a, bytes, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.ChangefeedResynchronizationRequired,
    };
    if (vector.version != .integer or vector.version.integer != 3 or !std.mem.eql(u8, &vector.scope, &scope)) return error.ChangefeedResynchronizationRequired;
    try validateVector(vector.tables);
    return vector.tables;
}

pub fn decodePosition(a: A, scope: [32]u8, table_id: u64, text: []const u8) !ingestion.CommittedWalPosition {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    for (try decodeVector(arena.allocator(), scope, text)) |entry| {
        if (entry.table_id != table_id) continue;
        var position = entry.position;
        position.table_uuid = try a.dupe(u8, position.table_uuid);
        return position;
    }
    return error.ChangefeedResynchronizationRequired;
}

fn advancePosition(a: A, scope: [32]u8, table_id: u64, saved: []const TablePosition, position: ingestion.CommittedWalPosition) ![]const u8 {
    const tables = try a.dupe(TablePosition, saved);
    defer a.free(tables);
    for (tables) |*entry| {
        if (entry.table_id != table_id) continue;
        if (!std.mem.eql(u8, entry.position.table_uuid, position.table_uuid) or position.through <= entry.position.through)
            return error.ChangefeedResynchronizationRequired;
        entry.position = position;
        return encodeVector(a, scope, tables);
    }
    return error.ChangefeedResynchronizationRequired;
}

const control = @import("../metadata/changefeed_control.zig");
const native = @import("../metadata/native_changefeed_delivery.zig");
const delivery = @import("../metadata/changefeed_delivery.zig");
const wire_json = @import("../metadata/changefeed_json.zig");

pub const Page = struct { body: []const u8, events: u32, next_ordinal: u32, complete: bool, proof: control.Digest };

pub fn feedScope(state: control.State) control.Digest {
    return control.hash(.{ .domain = "antfly:iceberg-feed-scope:v1", .consumer = state.consumerId(), .definition = state.definition.?.identity() });
}

/// One catalog-backed root. The delivery service persists the receipt before
/// exposing the body and reconstructs the same fragment on retry.
pub fn Provider(comptime Schemas: type, comptime Policy: type) type {
    return struct {
        namespace: control.Namespace,
        binding: local.serverless_external_source_catalog_binding.Binding,
        options: Options,
        metadata: CatalogTable,
        schemas: Schemas,
        policy: *Policy,
        provider_context_override: ?[]const u8 = null,
        group_cache: ?*GroupCache = null,
        const Self = @This();

        pub fn authorize(self: *Self, state: control.State, request: Context) !void {
            try self.policy.authorize(state, request);
        }

        pub fn nowSeconds(self: *Self, request: Context) !u64 {
            return self.policy.nowSeconds(request);
        }

        pub fn prepare(self: *Self, a: A, state: control.State, before: control.Digest, limits: delivery.Limits, request: Context) !delivery.Prepared {
            return self.page(a, state, before, null, limits, request);
        }

        pub fn replay(self: *Self, a: A, state: control.State, receipt: control.Delivery, limits: delivery.Limits, request: Context) !delivery.Prepared {
            return self.page(a, state, receipt.before, receipt, limits, request);
        }

        fn heartbeat(a: A, feed: control.Digest, before: control.Digest, saved: []const u8) !delivery.Prepared {
            return .{
                .body = try std.json.Stringify.valueAlloc(a, native.Envelope{ .events = &.{}, .transaction = null }, .{}),
                .events = 0,
                .proof = control.hash(.{ .domain = "antfly:iceberg-feed-heartbeat:v1", .scope = feed, .before = before, .position = saved }),
                .advances = &.{},
                .provider_context = try a.dupe(u8, saved),
            };
        }

        fn bootstrap(self: *Self, a: A, state: control.State, root: control.Root, selector: control.Table, position: ingestion.CommittedWalPosition, saved: []const u8, other_roots_done: bool, target: ?control.BootstrapPosition, limits: delivery.Limits, request: Context) !delivery.Prepared {
            try limits.validate();
            const previous = root.snapshot_delivered;
            if (previous.done) return error.ChangefeedBackpressure;
            const keys = (self.binding.row_identity orelse return error.ChangefeedCapabilityUnsupported).key_columns;
            const cut = root.snapshot orelse return error.ChangefeedResynchronizationRequired;
            const feed = feedScope(state);
            const table_id = try std.fmt.allocPrint(a, "{d}", .{selector.table_id});
            const mode: projection.Projection = if (state.definition.?.projection == .rows) .rows else .keys_and_versions;
            var continuation = previous.continuation;
            var done = position.snapshot == null;
            var events: std.ArrayList(wire_json.Raw) = .empty;
            var occupied = try wire_json.size(native.SnapshotEnvelope{ .events = &.{}, .snapshot = .{ .complete = false } });
            if (position.snapshot) |id| {
                const table = try self.schemas.tableAt(a, id, self.metadata, request);
                const fields = try a.alloc([]const u8, table.columns.len);
                for (table.columns, fields) |column, *field| field.* = column.name;
                const scan = @import("lake_sql_cursor.zig");
                const cursor = try scan.openSnapshot(a, table, id, self.metadata, .{ .fields = fields, .after = if (previous.continuation.len == 0) null else previous.continuation, .limit = 1 }, request, self.options);
                defer cursor.close(cursor.ptr);
                for (0..1024) |_| {
                    try request.ensureActive();
                    if (target) |end| if (!end.done and std.mem.eql(u8, end.continuation, continuation)) break;
                    const page_result = try cursor.next(cursor.ptr, a, 1);
                    defer page_result.deinit();
                    if (page_result.rows.len > 1) return error.ChangefeedResynchronizationRequired;
                    if (page_result.rows.len == 1) {
                        const row = page_result.rows[0];
                        const identity = try ingestion.rowId(a, keys, row.value);
                        const visible = try self.policy.snapshotImageFor(a, state, selector.table_id, identity, row.value, request);
                        if (try projection.project(a, selector, mode, .{}, visible)) |effect| {
                            const event: native.SnapshotEvent = .{
                                .event_id = try native.hex(a, control.hash(.{ .domain = "antfly:iceberg-bootstrap-event:v1", .scope = feed, .pin = cut.digest, .row = row.id })),
                                .table_id = table_id,
                                .key = try native.key(a, identity),
                                .version = try native.hex(a, control.hash(.{ .domain = "antfly:iceberg-bootstrap-version:v1", .scope = feed, .pin = cut.digest, .row = row.id })),
                                .after = if (effect.after) |image| .{ .a = a, .value = image } else null,
                            };
                            const bytes = try wire_json.size(event);
                            if (events.items.len == limits.events or occupied +| bytes +| @as(u64, @intFromBool(events.items.len != 0)) > limits.bytes) {
                                if (std.mem.eql(u8, continuation, previous.continuation) and occupied +| bytes > delivery.max_page_bytes) return error.ChangefeedEventTooLarge;
                                if (target != null or std.mem.eql(u8, continuation, previous.continuation)) return error.ChangefeedBackpressure;
                                break;
                            }
                            occupied += bytes + @intFromBool(events.items.len != 0);
                            try events.append(a, .{ .value = try std.json.Stringify.valueAlloc(a, event, .{}) });
                        }
                    }
                    if (page_result.after) |next| {
                        if (next.len > 4096 or std.mem.eql(u8, next, continuation)) return error.ChangefeedResynchronizationRequired;
                        continuation = try a.dupe(u8, next);
                    } else {
                        done = true;
                        break;
                    }
                }
            }
            const next: control.BootstrapPosition = .{ .page = try std.math.add(u64, previous.page, 1), .continuation = continuation, .done = done };
            if (target) |expected| if (expected.page != next.page or expected.done != next.done or !std.mem.eql(u8, expected.continuation, next.continuation))
                return error.ChangefeedResynchronizationRequired;
            return .{
                .body = try std.json.Stringify.valueAlloc(a, native.SnapshotEnvelope{ .events = events.items, .snapshot = .{ .complete = done and other_roots_done } }, .{}),
                .events = @intCast(events.items.len),
                .proof = control.hash(.{ .domain = "antfly:iceberg-bootstrap-page:v1", .scope = feed, .pin = cut.digest, .previous = previous, .next = next }),
                .advances = try a.dupe(control.Advance, &.{.{ .namespace = root.namespace, .position = .{ .sequence = root.start }, .snapshot = next }}),
                .provider_context = try a.dupe(u8, saved),
            };
        }

        /// Version 3 offsets track raw WAL ordinals and whether the client
        /// has seen a visible event. Only keys in this bounded window open
        /// snapshot cursors. Earlier ordinals are used for deduplication only.
        fn boundedPage(self: *Self, a: A, state: control.State, selector: control.Table, next: CommittedGroup, start: control.Position, bound: ?control.Position, limits: delivery.Limits, request: Context) !Page {
            const batch = next.indexed.committed.group.batch;
            const from = start.event / 2;
            var stop = if (bound) |target|
                if (target.sequence == start.sequence) target.event / 2 else batch.changes.len
            else
                @min(batch.changes.len, @as(usize, from) + @min(limits.events, 64));
            if (from > stop or stop > batch.changes.len or stop - from > 64)
                return error.ChangefeedResynchronizationRequired;
            const keys_only = if (comptime @hasDecl(Policy, "requiresRowImages"))
                state.definition.?.projection != .rows and selector.predicates.len == 0 and
                    !try self.policy.requiresRowImages(selector.table_id)
            else
                false;
            const cache_hint = if (bound == null)
                if (next.cached) |cached| (if (keys_only) &cached.key_window_hint else &cached.row_window_hint) else null
            else
                null;
            const hint = if (cache_hint) |cached| cached.load(.monotonic) else 64;
            stop = @min(stop, from + hint);
            var reduced = false;
            while (true) {
                const rendered = self.boundedPageWindow(a, state, selector, next, start, from, stop, keys_only, bound != null, limits, request) catch |err| switch (err) {
                    error.IcebergChangefeedImageBudgetExceeded => {
                        if (bound != null or stop - from <= 1) return error.ChangefeedBackpressure;
                        const smaller = (stop - from) / 2;
                        if (cache_hint) |cached| _ = cached.fetchMin(smaller, .monotonic);
                        stop = from + smaller;
                        reduced = true;
                        continue;
                    },
                    else => return err,
                };
                if (bound == null and !reduced and hint < 64 and stop - from == hint) {
                    if (cache_hint) |cached| {
                        const wider = @min(64, hint + @max(1, hint / 8));
                        _ = cached.cmpxchgStrong(hint, wider, .monotonic, .monotonic);
                    }
                }
                return rendered;
            }
        }

        fn boundedPageWindow(self: *Self, a: A, state: control.State, selector: control.Table, next: CommittedGroup, start: control.Position, from: usize, stop: usize, keys_only: bool, replaying: bool, limits: delivery.Limits, request: Context) !Page {
            const batch = next.indexed.committed.group.batch;
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const scratch = arena.allocator();
            const transaction = control.hash(.{ .domain = "antfly:iceberg-feed-transaction:v1", .scope = feedScope(state), .table_id = selector.table_id, .position = next.position });
            const transaction_id = try native.hex(scratch, transaction);
            const table_id = try std.fmt.allocPrint(scratch, "{d}", .{selector.table_id});
            const mode: projection.Projection = if (state.definition.?.projection == .rows) .rows else .keys_and_versions;
            const overhead = try wire_json.size(native.Envelope{ .events = &.{}, .transaction = .{ .transaction_id = transaction_id, .complete = false } });
            const cursor = @import("lake_sql_cursor.zig");
            const indexes = try scratch.alloc(?usize, stop - from);
            var keys: std.ArrayList(cursor.LookupKey) = .empty;
            for (next.indexed.first_keys[from..stop], indexes) |entry, *index| {
                try request.ensureActive();
                index.* = if (entry != null) keys.items.len else null;
                if (entry) |key| try keys.append(scratch, key);
            }
            const prior_images = if (next.indexed.committed.interval.parent) |parent|
                cursor.lookupSnapshotRows(scratch, next.before_table.?, parent, self.metadata, batch.key_fields, keys.items, keys_only, request, self.options) catch |err| switch (err) {
                    error.IcebergChangefeedImageBudgetExceeded => if (replaying or stop - from == 1) null else return err,
                    else => return err,
                }
            else
                null;
            const committed_images = cursor.lookupSnapshotRows(scratch, next.after_table, next.indexed.committed.interval.snapshot, self.metadata, batch.key_fields, keys.items, keys_only, request, self.options) catch |err| switch (err) {
                error.IcebergChangefeedImageBudgetExceeded => if (replaying or stop - from == 1) null else return err,
                else => return err,
            };

            var events: std.ArrayList(wire_json.Raw) = .empty;
            var occupied = overhead;
            var ordinal: usize = from;
            while (ordinal < stop) : (ordinal += 1) {
                try request.ensureActive();
                const index = indexes[ordinal - from] orelse continue;
                const key = keys.items[index];
                const identity = key.identity;
                var row_arena = std.heap.ArenaAllocator.init(a);
                defer row_arena.deinit();
                const row_alloc = row_arena.allocator();
                const before = if (prior_images) |images|
                    images[index]
                else if (next.indexed.committed.interval.parent) |parent|
                    try lookup(row_alloc, next.before_table.?, parent, self.metadata, batch.key_fields, key.row, keys_only, request, self.options)
                else
                    null;
                const after = if (committed_images) |images|
                    images[index]
                else
                    try lookup(row_alloc, next.after_table, next.indexed.committed.interval.snapshot, self.metadata, batch.key_fields, key.row, keys_only, request, self.options);
                const authorized = try self.policy.imagesFor(row_alloc, selector.table_id, identity, before, after, request);
                const effect = (try projection.project(row_alloc, selector, mode, authorized.before, authorized.after)) orelse continue;
                const event: native.Event = .{
                    .event_id = try native.hex(row_alloc, control.hash(.{ .domain = "antfly:iceberg-feed-event:v1", .transaction = transaction, .key = identity })),
                    .transaction_id = transaction_id,
                    .table_id = table_id,
                    .key = try native.key(row_alloc, identity),
                    .operation = effect.operation,
                    .version = try native.hex(row_alloc, control.hash(.{ .domain = "antfly:iceberg-feed-version:v1", .transaction = transaction, .key = identity })),
                    .before = if (effect.before) |value| .{ .a = row_alloc, .value = value } else null,
                    .after = if (effect.after) |value| .{ .a = row_alloc, .value = value } else null,
                };
                const bytes = try wire_json.size(event);
                const total = occupied +| bytes +| @as(u64, @intFromBool(events.items.len != 0));
                if (total > limits.bytes or events.items.len == limits.events) {
                    if (ordinal == from and overhead +| bytes > delivery.max_page_bytes) return error.ChangefeedEventTooLarge;
                    if (replaying or ordinal == from) return error.ChangefeedBackpressure;
                    break;
                }
                try events.append(scratch, .{ .value = try std.json.Stringify.valueAlloc(scratch, event, .{}) });
                occupied = total;
            }
            if (replaying and ordinal != stop) return error.ChangefeedBackpressure;
            const complete = ordinal == batch.changes.len;
            const visible = start.event % 2 != 0 or events.items.len != 0;
            const next_offset = @as(u32, @intCast(ordinal * 2)) + @intFromBool(visible);
            const envelope: native.Envelope = .{
                .events = events.items,
                .transaction = if (visible) .{ .transaction_id = transaction_id, .complete = complete } else null,
            };
            if (try wire_json.size(envelope) > limits.bytes) return error.ChangefeedBackpressure;
            return .{
                .body = try std.json.Stringify.valueAlloc(a, envelope, .{}),
                .events = @intCast(events.items.len),
                .next_ordinal = next_offset,
                .complete = complete,
                .proof = control.hash(.{ .domain = "antfly:iceberg-feed-page:v2", .transaction = transaction, .start = start.event, .end = next_offset, .complete = complete }),
            };
        }

        fn page(self: *Self, a: A, state: control.State, before: control.Digest, original: ?control.Delivery, limits: delivery.Limits, request: Context) !delivery.Prepared {
            try request.ensureActive();
            if (state.phase != .streaming and state.phase != .bootstrap) return error.ChangefeedCapabilityUnsupported;
            const definition = state.definition orelse return error.ChangefeedResynchronizationRequired;
            const table_id = std.mem.readInt(u64, self.namespace[0..8], .big);
            const selector = for (definition.tables) |value| {
                if (value.table_id == table_id) break value;
            } else return error.ChangefeedResynchronizationRequired;
            if (selector.contract != .writable_iceberg_rows) return error.ChangefeedResynchronizationRequired;
            const feed = feedScope(state);
            const saved = self.provider_context_override orelse try state.contextAt(before);
            const tables = try decodeVector(a, feed, saved);
            const position = for (tables) |entry| {
                if (entry.table_id == table_id) break entry.position;
            } else return error.ChangefeedResynchronizationRequired;
            const roots = try state.rootsAt(a, before);
            const root = for (roots) |root| {
                if (std.mem.eql(u8, &root.namespace, &self.namespace)) break root;
            } else return error.ChangefeedResynchronizationRequired;
            if (state.phase == .bootstrap) {
                const target = if (original) |receipt| blk: {
                    if (receipt.advances.len != 1 or !std.mem.eql(u8, &receipt.advances[0].namespace, &root.namespace)) return error.ChangefeedResynchronizationRequired;
                    break :blk receipt.advances[0].snapshot orelse return error.ChangefeedResynchronizationRequired;
                } else null;
                const other_roots_done = for (roots) |item| {
                    if (!std.mem.eql(u8, &item.namespace, &root.namespace) and !item.snapshot_delivered.done) break false;
                } else true;
                return self.bootstrap(a, state, root, selector, position, saved, other_roots_done, target, limits, request);
            }
            const start = root.delivered;
            if (start.sequence != position.through) return error.ChangefeedResynchronizationRequired;
            const target = if (original) |receipt| blk: {
                if (receipt.advances.len == 0) return heartbeat(a, feed, before, saved);
                if (receipt.advances.len != 1 or !std.mem.eql(u8, &receipt.advances[0].namespace, &self.namespace) or receipt.advances[0].snapshot != null) return error.ChangefeedResynchronizationRequired;
                break :blk receipt.advances[0].position;
            } else null;
            const next = (try loadNext(a, self.binding, self.options, self.metadata, position, self.schemas, request, self.group_cache, selector.binding)) orelse {
                if (original != null or start.event != 0) return error.ChangefeedResynchronizationRequired;
                return heartbeat(a, feed, before, saved);
            };
            defer if (next.cached) |cached| cached.release();
            try limits.validate();
            const encoded = try self.boundedPage(a, state, selector, next, start, target, limits, request);
            const advance: control.Position = if (encoded.complete) .{ .sequence = next.position.through } else .{ .sequence = start.sequence, .event = encoded.next_ordinal };
            if (target) |bound| if (advance.order(bound) != .eq) return error.ChangefeedResynchronizationRequired;
            const continuation = if (encoded.complete) try advancePosition(a, feed, table_id, tables, next.position) else try a.dupe(u8, saved);
            return .{
                .body = encoded.body,
                .events = encoded.events,
                .proof = encoded.proof,
                .advances = try a.dupe(control.Advance, &.{.{ .namespace = self.namespace, .position = advance }}),
                .provider_context = continuation,
            };
        }
    };
}

test "external lake filesystem WAL feed context advances one table independently" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const scope: control.Digest = @splat(9);
    const first: ingestion.CommittedWalPosition = .{ .table_uuid = "table-one", .snapshot = 10, .through = 3 };
    const next: ingestion.CommittedWalPosition = .{ .table_uuid = "table-one", .snapshot = 11, .through = 5 };
    const other: ingestion.CommittedWalPosition = .{ .table_uuid = "table-two", .snapshot = 21, .through = 7 };
    const saved = try encodeVector(a, scope, &.{ .{ .table_id = 1, .position = first }, .{ .table_id = 2, .position = other } });
    const advanced = try advancePosition(a, scope, 1, try decodeVector(a, scope, saved), next);
    try std.testing.expectEqual(@as(u64, 5), (try decodePosition(a, scope, 1, advanced)).through);
    try std.testing.expectEqual(@as(u64, 7), (try decodePosition(a, scope, 2, advanced)).through);
    try std.testing.expectError(error.ChangefeedResynchronizationRequired, advancePosition(a, scope, 1, try decodeVector(a, scope, advanced), first));
    try std.testing.expectError(error.ChangefeedResynchronizationRequired, encodeVector(a, scope, &.{ .{ .table_id = 1, .position = first }, .{ .table_id = 1, .position = other } }));
    const v1 = try std.json.Stringify.valueAlloc(a, .{ .version = 1, .scope = scope, .table_id = 1, .position = first }, .{});
    const v2 = try std.json.Stringify.valueAlloc(a, StreamVector{ .version = .{ .integer = 2 }, .scope = scope, .tables = &.{.{ .table_id = 1, .position = first }} }, .{});
    const string_version = try std.json.Stringify.valueAlloc(a, StreamVector{ .version = .{ .string = "3" }, .scope = scope, .tables = &.{.{ .table_id = 1, .position = first }} }, .{});
    for ([_][]const u8{ v1, v2, string_version }) |bytes| {
        const codec = std.base64.url_safe_no_pad.Encoder;
        const retired = codec.encode(try a.alloc(u8, codec.calcSize(bytes.len)), bytes);
        try std.testing.expectError(error.ChangefeedResynchronizationRequired, decodePosition(a, scope, 1, retired));
    }
}

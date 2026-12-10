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

//! Bounded, copy-on-write object WAL. Authenticated record and receipt trees,
//! plus an optional document projection, publish through one small HEAD CAS.
//! A failed CAS publishes neither tree. Old roots are immutable, so a captured
//! read never changes underneath its cursor. No LIST or full-log rewrite is
//! required for append, idempotency lookup, latest LSN, or a bounded tail read.
const std = @import("std");
const objectstore = @import("objectstore");
const tree = @import("../graph_segment/page_tree.zig");
const codec = @import("record_codec.zig");
const payload_store = @import("payload.zig");
const types = @import("types.zig");
const WalStore = @import("store.zig").WalStore;
const A = std.mem.Allocator;
const DeferredTail = @import("deferred_tail.zig").Tail;
const Sha256 = std.crypto.hash.sha2.Sha256;

pub const IndexedObjectStore = struct {
    pub const max_batch_payload_bytes: usize = 8 * 1024 * 1024;
    // At most one encoded record/descriptor (bounded by the page-tree limit)
    // and its decoded Record accompany the admitted catalog payload.
    pub const catalog_recovery_bytes: usize = max_batch_payload_bytes + tree.max_record_bytes + @sizeOf(types.Record);
    alloc: A,
    client: objectstore.Client,
    bucket: []u8,
    prefix: []u8,
    max_attempts: usize = 8,
    /// Selected explicitly by the persisted catalog-capable WAL layout.
    catalog_fences_enabled: bool = false,
    /// Required for every mutation after native serving ownership is claimed.
    native_owner: ?[16]u8 = null,
    cancellation: ?objectstore.CancellationToken = null,
    /// Optional host admission ceiling. Existing receipts bypass this limit.
    max_new_lsn: ?u64 = null,
    /// Enable only after every WAL reader supports HEAD format 3.
    inline_tail_enabled: bool = false,
    read_state_enabled: bool = false,
    document_index_enabled: bool = false,
    /// Requires compatible readers; persisted format five keeps this contract.
    packed_pages_enabled: bool = false,
    deferred_indexes_enabled: bool = false,
    /// Selected only by the managed-layout bootstrap on a pristine prefix.
    /// A persisted HEAD contract remains authoritative when this hint is off.
    managed_reads: bool = false,
    read_clock: RootClock = .{},

    pub const root_lifetime_ms: u32 = 30_000;
    pub fn managedClockAvailable() bool {
        const value = RootClock.read(.{});
        return value != 0 and value != std.math.maxInt(u64);
    }
    pub const RootClock = struct {
        ptr: ?*const anyopaque = null,
        now_fn: *const fn (?*const anyopaque) u64 = now,
        fn now(_: ?*const anyopaque) u64 {
            const platform = @import("antfly_platform").time;
            const os = @import("builtin").os.tag;
            if (comptime os == .macos) {
                // UPTIME/awake clocks omit suspension and cannot bound roots.
                var ts: std.posix.timespec = undefined;
                if (std.posix.errno(std.posix.system.clock_gettime(.MONOTONIC_RAW, &ts)) != .SUCCESS) return std.math.maxInt(u64);
                return @intCast(@as(i128, ts.sec) * std.time.ns_per_s + ts.nsec);
            }
            if (comptime os == .linux) return platform.authorityNs();
            if (comptime os == .freestanding or os == .wasi) {
                if (!platform.hasHostAuthorityClock()) return std.math.maxInt(u64);
                return platform.authorityNs();
            }
            return std.math.maxInt(u64);
        }
        pub fn read(self: @This()) u64 {
            return self.now_fn(self.ptr);
        }
    };

    /// A bounded copy of the last record is committed by the same HEAD CAS as
    /// both trees. A one-record tail read needs no dependent page fetches.
    pub const InlineTail = struct {
        bytes: [1536]u8 = @splat(0),
        len: u16 = 0,
        fn fromRecord(bytes: []const u8) ?InlineTail {
            if (bytes.len == 0 or bytes.len > 1536) return null;
            var out: InlineTail = .{ .len = @intCast(bytes.len) };
            @memcpy(out.bytes[0..bytes.len], bytes);
            return out;
        }
        pub fn jsonStringify(self: InlineTail, writer: anytype) !void {
            var encoded: [2048]u8 = undefined;
            return writer.write(std.base64.standard.Encoder.encode(&encoded, self.bytes[0..self.len]));
        }
        pub fn jsonParse(a: A, source: anytype, options: std.json.ParseOptions) !InlineTail {
            const text = try std.json.innerParse([]const u8, a, source, options);
            const len = std.base64.standard.Decoder.calcSizeForSlice(text) catch return error.UnexpectedToken;
            if (len == 0 or len > 1536) return error.UnexpectedToken;
            var out: InlineTail = .{ .len = @intCast(len) };
            std.base64.standard.Decoder.decode(out.bytes[0..len], text) catch return error.UnexpectedToken;
            return out;
        }
    };

    pub const DocumentIndex = struct { first_lsn: u64, root: ?tree.Ref = null };
    pub const ReadParent = struct { latest_lsn: u64, write_epoch: u64, physical_first_lsn: u64, records: ?tree.Ref = null };
    pub const RetentionPin = struct {
        owner: [16]u8,
        through: u64,
        expires_ms: u64,
        snapshot: ?i64 = null,
        retired: ?bool = null,
    };
    const max_retention_pins = 16;

    pub const Head = struct {
        // Keep unfenced HEAD encodings readable by legacy binaries. Format 8
        // deliberately exposes the new fields and requires upgraded readers.
        pub fn jsonStringify(self: Head, writer: anytype) !void {
            try writer.beginObject();
            inline for (comptime std.meta.fieldNames(Head)) |name| {
                const control = comptime std.mem.startsWith(u8, name, "catalog_");
                if (!control or self.catalog_fenced) {
                    const value = @field(self, name);
                    if (@typeInfo(@TypeOf(value)) != .optional or value != null) {
                        try writer.objectField(name);
                        try writer.write(value);
                    }
                }
            }
            try writer.endObject();
        }

        pub fn retentionCut(self: Head, requested: u64, now_ms: u64) u64 {
            var cut = requested;
            if (self.retention_pins) |pins| for (pins) |entry| {
                if (entry) |pin| {
                    if (pin.retired != true and pin.expires_ms > now_ms) cut = @min(cut, pin.through);
                }
            };
            return cut;
        }

        retention_pins: ?[max_retention_pins]?RetentionPin = null,
        native_owner: ?[16]u8 = null,
        catalog_fenced: bool = false,
        catalog_epoch: u64 = 0,
        catalog_pending_lsn: ?u64 = null,
        format: u32 = 2,
        external_payloads: ?bool = null,
        packed_pages: ?bool = null,
        deferred_indexes: ?bool = null,
        deferred_tail: ?DeferredTail = null,
        root_lifetime_ms: ?u32 = null,
        write_epoch: u64 = 1,
        physical_first_lsn: u64 = 1,
        gc_attempt: [16]u8 = @splat(0),
        gc_records: ?tree.Ref = null,
        gc_operations: ?tree.Ref = null,
        gc_documents: ?tree.Ref = null,
        gc_retired_before: u64 = 0,
        latest_lsn: u64 = 0,
        first_lsn: u64 = 1,
        records: ?tree.Ref = null,
        operations: ?tree.Ref = null,
        inline_tail: ?InlineTail = null,
        document_index: ?DocumentIndex = null,
        read_parent: ?ReadParent = null,
    };

    pub fn init(alloc: A, client: objectstore.Client, bucket: []const u8, prefix: []const u8) !@This() {
        const owned_bucket = try alloc.dupe(u8, bucket);
        errdefer alloc.free(owned_bucket);
        var view = client;
        view.allocator = alloc;
        return .{ .alloc = alloc, .client = view, .bucket = owned_bucket, .prefix = try alloc.dupe(u8, prefix) };
    }

    pub fn deinit(self: *@This()) void {
        self.alloc.free(self.bucket);
        self.alloc.free(self.prefix);
        self.* = undefined;
    }

    pub fn walStore(self: *@This()) WalStore {
        return .{ .allocator = self.alloc, .ptr = self, .vtable = if (self.catalog_fences_enabled) &catalog_vtable else &vtable };
    }

    pub fn append(self: *@This(), namespace: []const u8, timestamp: u64, payload: []const u8) !u64 {
        return (try self.commit(namespace, timestamp, payload, null, null, null)).?;
    }

    pub fn appendIdempotent(self: *@This(), namespace: []const u8, timestamp: u64, payload: []const u8, operation_id: []const u8) !u64 {
        return (try self.commit(namespace, timestamp, payload, operation_id, null, null)).?;
    }

    pub fn appendIdempotentIfLatest(self: *@This(), namespace: []const u8, timestamp: u64, payload: []const u8, operation_id: []const u8, latest: u64) !?u64 {
        return self.commit(namespace, timestamp, payload, operation_id, latest, null);
    }

    fn commit(self: *@This(), namespace: []const u8, timestamp: u64, payload: []const u8, operation_id: ?[]const u8, expected_latest: ?u64, initial: ?*Admission) !?u64 {
        // Bound opaque transaction admission before any object write. Large
        // transactions use authenticated payload pages in this WAL epoch.
        if (payload.len > payload_store.max_bytes) return error.WalRecordTooLarge;
        if (operation_id) |id| if (id.len == 0 or id.len > 4096) return error.InvalidWalOperationId;
        var ctx = try Context.init(self, namespace, null);
        defer ctx.deinit();
        if (initial) |admission| {
            if (admission.consumed) return error.WalAdmissionConsumed;
            admission.consumed = true;
            if (admission.accepted) |lsn| return lsn;
            ctx.opened_ns = admission.captured.observed_ns;
            ctx.bounded_roots = admission.current.value.root_lifetime_ms != null;
            ctx.pack_enabled = self.packed_pages_enabled or (admission.current.value.packed_pages orelse false);
        }
        for (0..self.max_attempts) |attempt| {
            // Only the first CAS can use the operation-owned observation.
            // Contention must refresh both HEAD and durable receipts.
            const borrowed = initial != null and attempt == 0;
            var current = if (borrowed) initial.?.current else try ctx.readHead();
            defer if (!borrowed) current.deinit(self.alloc);
            try Context.check(&ctx);
            try self.requireOwner(current.value);
            ctx.setEpoch(current.value.write_epoch);
            var uploads = tree.Forest{ .alloc = self.alloc, .underlying = ctx.store() };
            defer uploads.deinit();
            var cache = tree.Cache{ .alloc = self.alloc, .underlying = uploads.store() };
            defer cache.deinit();
            const pages = cache.store();
            var receipt: [48]u8 = undefined;
            std.mem.writeInt(u64, receipt[8..16], timestamp, .little);
            Sha256.hash(payload, receipt[16..48], .{});
            if (!borrowed) if (operation_id) |id| {
                const found = try self.lookupReceipts(self.alloc, pages, current.value, &.{id});
                defer self.alloc.free(found);
                defer if (found[0]) |value| value.deinit(self.alloc);
                if (found[0]) |value| {
                    if (value.value.len != receipt.len) return error.WalIdempotencyConflict;
                    if (!std.mem.eql(u8, value.value[8..], receipt[8..])) return error.WalIdempotencyConflict;
                    const committed = std.mem.readInt(u64, value.value[0..8], .little);
                    if (committed == 0 or committed > current.value.latest_lsn) return error.InvalidWal;
                    return committed;
                }
            };
            if (expected_latest) |latest| if (current.value.latest_lsn != latest) return null;
            const next = std.math.add(u64, current.value.latest_lsn, 1) catch return error.WalLsnExhausted;
            // Reserve maxInt for the exclusive upper bound and retained floor.
            if (self.max_new_lsn) |maximum| if (next > maximum) return error.PublicationLagExceeded;
            if (next == std.math.maxInt(u64)) return error.WalLsnExhausted;
            const encoded = try encodeStoredRecord(self.alloc, ctx.store(), next, timestamp, payload, operation_id);
            defer self.alloc.free(encoded);
            if (encoded.len + 8 > tree.max_record_bytes) return error.WalRecordTooLarge;
            var lsn_key: [8]u8 = undefined;
            std.mem.writeInt(u64, &lsn_key, next, .big);
            const changes = [_]tree.Mutation{.{ .key = &lsn_key, .value = encoded }};
            std.mem.writeInt(u64, receipt[0..8], next, .little);
            var receipt_change: [1]tree.Mutation = undefined;
            const operation_changes: []const tree.Mutation = if (operation_id) |id| blk: {
                receipt_change[0] = .{ .key = id, .value = &receipt };
                break :blk &receipt_change;
            } else &.{};
            switch (if ((try codec.parseRecord(encoded, 0)).external_payload) @as(DeferredResult, .materialize) else try self.tryDeferred(&ctx, current, &changes, operation_changes, next)) {
                .committed => return next,
                .contended => continue,
                .materialize => {},
            }
            var updated = try self.applyChanges(pages, current.value, &changes, operation_changes);
            updated.latest_lsn = next;
            if ((try codec.parseRecord(encoded, 0)).external_payload) updated.external_payloads = true;
            updated.inline_tail = if (self.inline_tail_enabled) InlineTail.fromRecord(encoded) else null;
            try ctx.finishForest(&uploads, &updated);
            ctx.writeHead(updated, current.revision) catch |err| switch (err) {
                error.PreconditionFailed => continue,
                else => return err,
            };
            return next;
        }
        return error.WalCommitContended;
    }

    fn encodeStoredRecord(a: A, pages: tree.Store, lsn: u64, timestamp: u64, payload: []const u8, operation_id: ?[]const u8) ![]u8 {
        const overhead = 128 + if (operation_id) |id| id.len else @as(usize, 0);
        if (payload.len <= tree.max_record_bytes -| overhead) return if (operation_id) |id| codec.encodeIdempotentRecordAlloc(a, lsn, timestamp, payload, id) else codec.encodeRecordAlloc(a, lsn, timestamp, payload);
        const descriptor = try payload_store.store(a, pages, payload);
        defer a.free(descriptor);
        return codec.encodeExternalRecordAlloc(a, lsn, timestamp, descriptor, operation_id);
    }

    pub const BatchResult = types.BatchResult;

    /// One atomic visibility boundary for a bounded batch. Tree path copies
    /// are shared within the sorted update, and HEAD is written once rather
    /// than once per document. The operation ID identifies the entire batch.
    pub fn appendBatchIdempotent(self: *@This(), namespace: []const u8, timestamp: u64, payloads: []const []const u8, id: []const u8) !BatchResult {
        const results = try self.appendGroupsIdempotent(namespace, &.{.{ .timestamp = timestamp, .payloads = payloads, .id = id }});
        defer self.alloc.free(results);
        return results[0];
    }

    pub const Group = struct { timestamp: u64, payloads: []const []const u8, id: []const u8 };
    const PendingGroup = struct { timestamp: u64, payloads: []const []const u8, id: ?[]const u8 };
    pub fn appendBatch(self: *@This(), namespace: []const u8, timestamp: u64, payloads: []const []const u8) !BatchResult {
        const results = try self.appendGroups(namespace, &.{.{ .timestamp = timestamp, .payloads = payloads, .id = null }});
        defer self.alloc.free(results);
        return results[0];
    }

    /// Share path copies and one HEAD CAS across independent caller receipts.
    /// Existing receipts keep their original interval, including duplicates in
    /// this group. No receipt or record becomes visible before the shared CAS.
    pub fn appendGroupsIdempotent(self: *@This(), namespace: []const u8, groups: []const Group) ![]BatchResult {
        if (groups.len == 0 or groups.len > 16) return error.InvalidWalBatch;
        var pending: [16]PendingGroup = undefined;
        for (groups, pending[0..groups.len]) |group, *item| item.* = .{ .timestamp = group.timestamp, .payloads = group.payloads, .id = group.id };
        return self.appendGroups(namespace, pending[0..groups.len]);
    }
    pub fn appendBatchIdempotentIfLatest(self: *@This(), namespace: []const u8, timestamp: u64, payloads: []const []const u8, id: []const u8, expected_latest: u64) !BatchResult {
        const results = try self.appendGroupsGuarded(namespace, &.{.{ .timestamp = timestamp, .payloads = payloads, .id = id }}, expected_latest, null, false, null);
        defer self.alloc.free(results);
        return results[0];
    }

    fn appendGroups(self: *@This(), namespace: []const u8, groups: []const PendingGroup) ![]BatchResult {
        return self.appendGroupsGuarded(namespace, groups, null, null, false, null);
    }
    fn appendGroupsGuarded(self: *@This(), namespace: []const u8, groups: []const PendingGroup, expected_latest: ?u64, catalog: ?u64, begin_catalog: bool, read_set: ?types.PreparedReadSet) ![]BatchResult {
        if (groups.len == 0 or groups.len > 16) return error.InvalidWalBatch;
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const temporary = arena.allocator();
        const receipts = try temporary.alloc([56]u8, groups.len);
        const ids = try temporary.alloc([]const u8, groups.len);
        var count: usize = 0;
        var total: usize = 0;
        for (groups, receipts, ids) |group, *receipt, *id| {
            if (group.payloads.len == 0 or group.payloads.len > 1024) return error.InvalidWalBatch;
            if (group.id) |identity_| if (identity_.len == 0 or identity_.len > 4096) return error.InvalidWalOperationId;
            id.* = group.id orelse "";
            count = std.math.add(usize, count, group.payloads.len) catch return error.InvalidWalBatch;
            if (count > 1024) return error.InvalidWalBatch;
            var hash = Sha256.init(.{});
            for (group.payloads) |payload| {
                if (payload.len > payload_store.max_bytes) return error.WalRecordTooLarge;
                total = std.math.add(usize, total, payload.len + 32) catch return error.WalRecordTooLarge;
                if (total > max_batch_payload_bytes) return error.WalRecordTooLarge;
                var len: [8]u8 = undefined;
                std.mem.writeInt(u64, &len, payload.len, .big);
                hash.update(&len);
                hash.update(payload);
            }
            std.mem.writeInt(u64, receipt[16..24], group.timestamp, .little);
            @memcpy(receipt[24..56], &hash.finalResult());
        }
        const results = try self.alloc.alloc(BatchResult, groups.len);
        errdefer self.alloc.free(results);
        var ctx = try Context.init(self, namespace, null);
        defer ctx.deinit();
        for (0..self.max_attempts) |_| {
            var attempt = std.heap.ArenaAllocator.init(self.alloc);
            defer attempt.deinit();
            const scratch = attempt.allocator();
            var current = try ctx.readHead();
            defer current.deinit(self.alloc);
            try self.requireOwner(current.value);
            ctx.setEpoch(current.value.write_epoch);
            var uploads = tree.Forest{ .alloc = self.alloc, .underlying = ctx.store() };
            defer uploads.deinit();
            var cache = tree.Cache{ .alloc = self.alloc, .underlying = uploads.store() };
            defer cache.deinit();
            const pages = cache.store();
            const found = if (groups.len == 1 and groups[0].id == null) blk: {
                const empty = try scratch.alloc(?tree.BatchEntry, 1);
                empty[0] = null;
                break :blk empty;
            } else try self.lookupReceipts(scratch, pages, current.value, ids);
            var changes = std.ArrayList(tree.Mutation).empty;
            var operations = std.ArrayList(tree.Mutation).empty;
            var last = current.value.latest_lsn;
            var external_payloads = false;
            for (groups, receipts, found, 0..) |group, *receipt, existing, index| {
                var duplicate: ?usize = null;
                for (groups[0..index], 0..) |prior, i| {
                    if (prior.id != null and group.id != null and std.mem.eql(u8, prior.id.?, group.id.?)) {
                        duplicate = i;
                        break;
                    }
                }
                if (duplicate) |i| {
                    if (!std.mem.eql(u8, receipts[i][16..], receipt[16..])) return error.WalIdempotencyConflict;
                    results[index] = results[i];
                    continue;
                }
                if (group.id != null) {
                    if (existing) |value| {
                        if (value.value.len != receipt.len or !std.mem.eql(u8, value.value[16..], receipt[16..])) return error.WalIdempotencyConflict;
                        const first = std.mem.readInt(u64, value.value[0..8], .little);
                        const end = std.mem.readInt(u64, value.value[8..16], .little);
                        if (first == 0 or end < first or end > current.value.latest_lsn or end - first + 1 != group.payloads.len) return error.InvalidWal;
                        results[index] = .{ .start_lsn = first, .end_lsn = end };
                        continue;
                    }
                }
                if (expected_latest) |expected| if (current.value.latest_lsn != expected) return error.VersionConflict;
                if (catalog) |epoch| {
                    if (current.value.catalog_epoch != epoch or current.value.catalog_pending_lsn != null) return error.VersionConflict;
                }
                if (read_set) |reads| try self.requirePreparedReadSet(pages, current.value, reads);
                const first = last + 1;
                last = std.math.add(u64, last, group.payloads.len) catch return error.WalLsnExhausted;
                if (self.max_new_lsn) |maximum| if (last > maximum) return error.PublicationLagExceeded;
                if (last == std.math.maxInt(u64)) return error.WalLsnExhausted;
                for (group.payloads, 0..) |payload, i| {
                    const key = try scratch.create([8]u8);
                    std.mem.writeInt(u64, key, first + i, .big);
                    const encoded = try encodeStoredRecord(scratch, ctx.store(), first + i, group.timestamp, payload, null);
                    external_payloads = external_payloads or (try codec.parseRecord(encoded, 0)).external_payload;
                    try changes.append(scratch, .{ .key = key, .value = encoded });
                }
                std.mem.writeInt(u64, receipt[0..8], first, .little);
                std.mem.writeInt(u64, receipt[8..16], last, .little);
                if (group.id) |identity_| try operations.append(scratch, .{ .key = identity_, .value = receipt });
                results[index] = .{ .start_lsn = first, .end_lsn = last };
            }
            if (changes.items.len == 0) return results;
            switch (if (external_payloads or catalog != null) @as(DeferredResult, .materialize) else try self.tryDeferred(&ctx, current, changes.items, operations.items, last)) {
                .committed => return results,
                .contended => continue,
                .materialize => {},
            }
            var updated = try self.applyChanges(pages, current.value, changes.items, operations.items);
            updated.latest_lsn = last;
            if (catalog != null) updated.catalog_fenced = true;
            if (begin_catalog) {
                updated.catalog_epoch = std.math.add(u64, current.value.catalog_epoch, 1) catch return error.WalLsnExhausted;
                updated.catalog_pending_lsn = last;
            }
            if (external_payloads) updated.external_payloads = true;
            updated.inline_tail = if (self.inline_tail_enabled) InlineTail.fromRecord(changes.items[changes.items.len - 1].value.?) else null;
            try ctx.finishForest(&uploads, &updated);
            ctx.writeHead(updated, current.revision) catch |err| switch (err) {
                error.PreconditionFailed => continue,
                else => return err,
            };
            return results;
        }
        return error.WalCommitContended;
    }

    pub fn catalogFence(self: *@This(), a: A, namespace: []const u8) !types.CatalogTransition {
        if (!self.catalog_fences_enabled) return error.AtomicCatalogAdmissionUnsupported;
        var ctx = try Context.init(self, namespace, null);
        defer ctx.deinit();
        var head = try ctx.readHead();
        defer head.deinit(self.alloc);
        var result = types.CatalogTransition{ .fence = .{ .latest_lsn = head.value.latest_lsn, .epoch = head.value.catalog_epoch, .pending_lsn = head.value.catalog_pending_lsn } };
        if (head.value.catalog_pending_lsn) |lsn| {
            const records = try self.readRangeAlloc(a, namespace, .{ .start_lsn = lsn, .end_lsn = lsn, .max_records = 1, .max_bytes = catalog_recovery_bytes });
            defer types.freeRecords(a, records);
            if (records.len != 1) return error.InvalidWal;
            result.payload = try a.dupe(u8, records[0].payload);
        }
        return result;
    }
    pub fn beginCatalogUpdate(self: *@This(), namespace: []const u8, payload: []const u8, expected_epoch: u64) !u64 {
        if (!self.catalog_fences_enabled) return error.AtomicCatalogAdmissionUnsupported;
        const result = try self.appendGroupsGuarded(namespace, &.{.{ .timestamp = 0, .payloads = &.{payload}, .id = null }}, null, expected_epoch, true, null);
        self.alloc.free(result);
        return expected_epoch + 1;
    }
    pub fn completeCatalogUpdate(self: *@This(), namespace: []const u8, epoch: u64) !void {
        if (!self.catalog_fences_enabled) return error.AtomicCatalogAdmissionUnsupported;
        var ctx = try Context.init(self, namespace, null);
        defer ctx.deinit();
        for (0..self.max_attempts) |_| {
            var head = try ctx.readHead();
            defer head.deinit(self.alloc);
            if (head.value.catalog_epoch != epoch or head.value.catalog_pending_lsn == null) return;
            var next = head.value;
            next.catalog_pending_lsn = null;
            ctx.writeHead(next, head.revision) catch |err| switch (err) {
                error.PreconditionFailed => continue,
                else => return err,
            };
            return;
        }
        return error.WalCommitContended;
    }
    pub fn appendPrepared(self: *@This(), namespace: []const u8, timestamp: u64, payloads: []const []const u8, id: []const u8, fence: types.CatalogFence) !BatchResult {
        return self.appendPreparedWithReadSet(namespace, timestamp, payloads, id, fence, &.{});
    }
    pub fn appendPreparedWithReadSet(self: *@This(), namespace: []const u8, timestamp: u64, payloads: []const []const u8, id: []const u8, fence: types.CatalogFence, documents: []const []const u8) !BatchResult {
        if (!self.catalog_fences_enabled) return error.AtomicCatalogAdmissionUnsupported;
        if (fence.pending_lsn != null) return error.VersionConflict;
        if (documents.len > 1024) return error.CommitRequirementTooLarge;
        var bytes: usize = 0;
        for (documents) |document| {
            bytes = std.math.add(usize, bytes, document.len) catch return error.CommitRequirementTooLarge;
            if (bytes > max_batch_payload_bytes) return error.CommitRequirementTooLarge;
        }
        const result = try self.appendGroupsGuarded(namespace, &.{.{ .timestamp = timestamp, .payloads = payloads, .id = id }}, null, fence.epoch, false, if (documents.len == 0) null else .{ .after_lsn = fence.latest_lsn, .documents = documents });
        defer self.alloc.free(result);
        return result[0];
    }

    /// Validate against exactly the immutable HEAD used by the following CAS.
    /// The document index includes tombstones; a missing key is trustworthy only
    /// when its complete post-read history has not been collected or pre-indexed.
    fn requirePreparedReadSet(self: *@This(), pages: tree.Store, head: Head, reads: types.PreparedReadSet) !void {
        var quota = @import("antfly_platform").allocator.reclamation.Quota.init(self.alloc, 64 * 1024 * 1024);
        defer quota.deinit();
        return validatePreparedReadSet(quota.allocator(), pages, head, reads) catch |err| {
            if (quota.limit_exceeded) return error.CommitRequirementTooLarge;
            return err;
        };
    }

    fn validatePreparedReadSet(a: A, pages: tree.Store, head: Head, reads: types.PreparedReadSet) !void {
        if (reads.after_lsn > head.latest_lsn) return error.VersionConflict;
        if (reads.after_lsn == head.latest_lsn) return;
        if (head.physical_first_lsn > reads.after_lsn + 1) return error.VersionConflict;
        const index = head.document_index orelse return error.CommitRequirementUnavailable;
        if (index.first_lsn > reads.after_lsn + 1) return error.CommitRequirementUnavailable;
        const storage = try a.dupe([]const u8, reads.documents);
        defer a.free(storage);
        std.mem.sort([]const u8, storage, {}, struct {
            fn less(_: void, left: []const u8, right: []const u8) bool {
                return std.mem.lessThan(u8, left, right);
            }
        }.less);
        var count: usize = 0;
        for (storage) |key| {
            if (count != 0 and std.mem.eql(u8, storage[count - 1], key)) continue;
            storage[count] = key;
            count += 1;
        }
        const keys = storage[0..count];
        if (head.deferred_tail) |*tail| {
            const view = try tail.view();
            for (view.records[0..view.record_count]) |encoded| {
                const record = try codec.parseRecord(encoded, 0);
                if (record.lsn <= reads.after_lsn) continue;
                if (record.external_payload) return error.InvalidWal;
                const mutation = try @import("../api/codec.zig").decodeMutationView(record.payload);
                if (mutation.kind != .catalog and containsPreparedDocument(keys, mutation.doc_id)) return error.VersionConflict;
            }
        }
        // All windows observe the same immutable root. Reclaim traversal pages
        // and owned results as we go instead of retaining them in the CAS arena.
        var start: usize = 0;
        while (start < keys.len) {
            const end = @min(keys.len, start + tree.max_lookup_batch);
            const found = try tree.lookupMany(a, pages, index.root, keys[start..end]);
            defer {
                for (found) |entry| if (entry) |value| value.deinit(a);
                a.free(found);
            }
            for (found) |entry| if (entry) |value| {
                if (value.value.len < 8) return error.InvalidWal;
                const lsn = std.mem.readInt(u64, value.value[0..8], .big);
                if (lsn < index.first_lsn or lsn > head.latest_lsn) return error.InvalidWal;
                if (lsn > reads.after_lsn) return error.VersionConflict;
            };
            start = end;
        }
    }

    fn containsPreparedDocument(keys: []const []const u8, key: []const u8) bool {
        var low: usize = 0;
        var high = keys.len;
        while (low < high) {
            const mid = low + (high - low) / 2;
            switch (std.mem.order(u8, keys[mid], key)) {
                .eq => return true,
                .lt => low = mid + 1,
                .gt => high = mid,
            }
        }
        return false;
    }

    fn lookupReceipts(self: *@This(), a: A, pages: tree.Store, head: Head, ids: []const []const u8) ![]?tree.BatchEntry {
        const out = try a.alloc(?tree.BatchEntry, ids.len);
        @memset(out, null);
        errdefer {
            for (out) |entry| if (entry) |value| value.deinit(a);
            a.free(out);
        }
        // A hit in the delta requires no dependent tree read. Misses are still
        // batched against the immutable receipt tree.
        var missing = std.ArrayList([]const u8).empty;
        defer missing.deinit(a);
        var positions = std.ArrayList(usize).empty;
        defer positions.deinit(a);
        for (ids, 0..) |id, i| {
            const pending = if (head.deferred_tail) |*tail| try tail.lookup(id) else null;
            if (pending) |value| {
                const key = try a.dupe(u8, id);
                errdefer a.free(key);
                out[i] = .{ .key = key, .value = try a.dupe(u8, value), .rank = 0 };
            } else {
                try missing.append(a, id);
                try positions.append(a, i);
            }
        }
        if (missing.items.len != 0) {
            const found = try tree.lookupMany(a, pages, head.operations, missing.items);
            defer a.free(found);
            for (found, positions.items) |value, i| out[i] = value;
        }
        _ = self;
        return out;
    }
    const DeferredResult = enum { committed, contended, materialize };
    fn tryDeferred(self: *@This(), ctx: *Context, current: Snapshot, changes: []const tree.Mutation, operations: []const tree.Mutation, latest: u64) !DeferredResult {
        if (!self.deferred_indexes_enabled and current.value.deferred_indexes != true) return .materialize;
        const tail = current.value.deferred_tail orelse DeferredTail{};
        var updated = current.value;
        updated.deferred_tail = (try tail.append(changes, operations)) orelse return .materialize;
        updated.deferred_indexes = true;
        if (self.document_index_enabled or self.catalog_fences_enabled or current.value.document_index != null) {
            for (changes) |change| {
                const encoded = change.value orelse return error.InvalidWal;
                const record = try codec.parseRecord(encoded, 0);
                if (record.external_payload) return .materialize;
                _ = try @import("../api/codec.zig").decodeMutationView(record.payload);
            }
            // Index activation starts at this accepting batch, including when
            // older generic WAL records still live in the bounded delta.
            if (updated.document_index == null) updated.document_index = .{ .first_lsn = current.value.latest_lsn + 1 };
        }
        updated.latest_lsn = latest;
        updated.inline_tail = null;
        updated.read_parent = self.parent(current.value);
        ctx.writeHead(updated, current.revision) catch |err| switch (err) {
            error.PreconditionFailed => return .contended,
            error.WalHeadTooLarge => return .materialize,
            else => return err,
        };
        return .committed;
    }
    fn materialize(self: *@This(), pages: tree.Store, current: Head) !Head {
        return self.applyChanges(pages, current, &.{}, &.{});
    }
    fn applyChanges(self: *@This(), pages: tree.Store, current: Head, appended: []const tree.Mutation, receipts: []const tree.Mutation) !Head {
        var out = current;
        if (self.deferred_indexes_enabled) out.deferred_indexes = true;
        if (current.deferred_tail == null and appended.len == 0) return out;
        const tail = current.deferred_tail;
        const view = if (tail) |*value| try value.view() else DeferredTail.View{};
        // Fold the pending prefix and this accepting batch in one COW update.
        // Intermediate private roots would otherwise be encoded/uploaded twice
        // exactly on the overflow writes that determine tail latency.
        var keys: [DeferredTail.max_records][8]u8 = undefined;
        const merged = if (view.record_count != 0) try self.alloc.alloc(tree.Mutation, view.record_count + appended.len) else null;
        defer if (merged) |value| self.alloc.free(value);
        const changes = if (merged) |value| blk: {
            for (view.records[0..view.record_count], 0..) |encoded, i| {
                const record = try codec.parseRecord(encoded, 0);
                std.mem.writeInt(u64, &keys[i], record.lsn, .big);
                value[i] = .{ .key = &keys[i], .value = encoded };
            }
            @memcpy(value[view.record_count..], appended);
            break :blk @as([]const tree.Mutation, value);
        } else appended;
        var base = current;
        if (base.document_index == null and (self.document_index_enabled or self.catalog_fences_enabled)) base.document_index = .{ .first_lsn = current.latest_lsn + 1 };
        base.latest_lsn -= view.record_count;
        out.document_index = try self.updateDocumentIndex(pages, base, changes);
        out.records = try tree.apply(self.alloc, pages, current.records, changes);
        var operations: [DeferredTail.max_records + 16]tree.Mutation = undefined;
        const n = view.operation_count + receipts.len;
        if (n > operations.len) return error.InvalidWalBatch;
        @memcpy(operations[0..view.operation_count], view.operations[0..view.operation_count]);
        @memcpy(operations[view.operation_count..n], receipts);
        std.mem.sort(tree.Mutation, operations[0..n], {}, struct {
            fn less(_: void, left: tree.Mutation, right: tree.Mutation) bool {
                return std.mem.lessThan(u8, left.key, right.key);
            }
        }.less);
        out.operations = try tree.apply(self.alloc, pages, current.operations, operations[0..n]);
        out.deferred_tail = null;
        out.read_parent = if (appended.len == 0) null else self.parent(current);
        return out;
    }
    /// Bounded background folding. Call only under the runtime's existing
    /// maintenance/leader ownership. CAS failure retries the captured root;
    /// uploaded pages are never authority on their own.
    pub fn materializePending(self: *@This(), namespace: []const u8) !bool {
        return self.materializePendingWithCancellation(namespace, null);
    }
    pub fn materializePendingWithCancellation(self: *@This(), namespace: []const u8, cancellation: ?objectstore.CancellationToken) !bool {
        var ctx = try Context.init(self, namespace, cancellation);
        defer ctx.deinit();
        for (0..self.max_attempts) |_| {
            var head = try ctx.readHead();
            defer head.deinit(self.alloc);
            if (head.value.deferred_tail == null) return false;
            ctx.setEpoch(head.value.write_epoch);
            var uploads = tree.Forest{ .alloc = self.alloc, .underlying = ctx.store() };
            defer uploads.deinit();
            var cache = tree.Cache{ .alloc = self.alloc, .underlying = uploads.store() };
            defer cache.deinit();
            var next = try self.materialize(cache.store(), head.value);
            try ctx.finishForest(&uploads, &next);
            ctx.writeHead(next, head.revision) catch |err| switch (err) {
                error.PreconditionFailed => continue,
                else => return err,
            };
            return true;
        }
        return error.WalCommitContended;
    }

    fn parent(self: *@This(), current: Head) ?ReadParent {
        if (current.deferred_tail != null) return null;
        if (!self.read_state_enabled and !self.document_index_enabled and current.read_parent == null and current.document_index == null) return null;
        return .{ .latest_lsn = current.latest_lsn, .write_epoch = current.write_epoch, .physical_first_lsn = current.physical_first_lsn, .records = current.records };
    }
    fn updateDocumentIndex(self: *@This(), pages: tree.Store, current: Head, changes: []const tree.Mutation) !?DocumentIndex {
        if (!self.document_index_enabled and !self.catalog_fences_enabled and current.document_index == null) return null;
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        var index = current.document_index orelse DocumentIndex{ .first_lsn = current.latest_lsn + 1 };
        var documents: std.StringHashMapUnmanaged([]const u8) = .empty;
        for (changes) |change| {
            const encoded = change.value orelse return error.InvalidWal;
            const record = try codec.parseRecord(encoded, 0);
            if (record.next_cursor != encoded.len) return error.InvalidWal;
            if (record.lsn < index.first_lsn) continue;
            const mutation = try @import("../api/codec.zig").decodeMutationView(if (record.external_payload) try payload_store.load(a, pages, record.payload, payload_store.max_bytes) else record.payload);
            if (mutation.kind == .catalog) continue;
            // Store small records in the authenticated index leaf. Large bodies
            // retain only their LSN and use the ordinary record tree on a hit.
            const value = try a.alloc(u8, 8 + if (!record.external_payload and encoded.len <= 1536) encoded.len else @as(usize, 0));
            std.mem.writeInt(u64, value[0..8], record.lsn, .big);
            if (value.len > 8) @memcpy(value[8..], encoded);
            try documents.put(a, mutation.doc_id, value);
        }
        const mutations = try a.alloc(tree.Mutation, documents.count());
        var iterator = documents.iterator();
        var i: usize = 0;
        while (iterator.next()) |item| : (i += 1) mutations[i] = .{ .key = item.key_ptr.*, .value = item.value_ptr.* };
        std.mem.sort(tree.Mutation, mutations, {}, struct {
            fn less(_: void, l: tree.Mutation, r: tree.Mutation) bool {
                return std.mem.lessThan(u8, l.key, r.key);
            }
        }.less);
        index.root = try tree.apply(self.alloc, pages, index.root, mutations);
        return index;
    }
    fn pruneDocumentIndex(self: *@This(), pages: tree.Store, current: Head, requested_end: u64) !struct { index: ?DocumentIndex, end: u64 } {
        var index = current.document_index orelse return .{ .index = null, .end = requested_end };
        var end = requested_end;
        const start = @max(current.physical_first_lsn, index.first_lsn);
        if (start >= end or index.root == null) return .{ .index = index, .end = end };
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        var lower: [8]u8 = undefined;
        var upper: [8]u8 = undefined;
        std.mem.writeInt(u64, &lower, start, .big);
        std.mem.writeInt(u64, &upper, end, .big);
        var cursor = try tree.Cursor.init(self.alloc, pages, current.records, &lower, &upper);
        defer cursor.deinit();
        var identities: std.StringHashMapUnmanaged(void) = .empty;
        var bytes: usize = 0;
        var expected = start;
        while (try cursor.next()) |entry| {
            const record = try codec.parseRecord(entry.value, 0);
            if (record.next_cursor != entry.value.len or record.lsn != expected or entry.key.len != 8 or std.mem.readInt(u64, entry.key[0..8], .big) != expected) return error.InvalidWal;
            // Index cleanup shares the physical record checkpoint. Bound its
            // input bytes as well as record count so retries can make progress
            // with large accepted records under the existing host I/O budget.
            const hydrated_bytes = if (record.external_payload) (try payload_store.reference(a, record.payload)).bytes else 0;
            const work_bytes = entry.value.len + hydrated_bytes;
            if (bytes > 0 and bytes + work_bytes > 2 * 1024 * 1024) {
                end = record.lsn;
                break;
            }
            bytes += work_bytes;
            expected += 1;
            const mutation = try @import("../api/codec.zig").decodeMutationView(if (record.external_payload) try payload_store.load(a, pages, record.payload, payload_store.max_bytes) else record.payload);
            if (mutation.kind == .catalog) continue;
            try identities.put(a, try a.dupe(u8, mutation.doc_id), {});
        }
        if (expected != end) return error.InvalidWal;
        const keys = try a.alloc([]const u8, identities.count());
        var it = identities.keyIterator();
        var n: usize = 0;
        while (it.next()) |key| : (n += 1) keys[n] = key.*;
        std.mem.sort([]const u8, keys, {}, struct {
            fn less(_: void, l: []const u8, r: []const u8) bool {
                return std.mem.lessThan(u8, l, r);
            }
        }.less);
        const entries = try tree.lookupMany(a, pages, index.root, keys);
        var changes = std.ArrayList(tree.Mutation).empty;
        for (keys, entries) |key, entry| if (entry) |value| {
            if (value.value.len < 8) return error.InvalidWal;
            if (std.mem.readInt(u64, value.value[0..8], .big) < end) try changes.append(a, .{ .key = key, .value = null });
        };
        index.root = try tree.apply(self.alloc, pages, index.root, changes.items);
        return .{ .index = index, .end = end };
    }
    fn identity(a: A, domain: [32]u8, value: ReadParent) ![32]u8 {
        const encoded = try std.json.Stringify.valueAlloc(a, .{ .domain = domain, .state = value }, .{});
        defer a.free(encoded);
        var digest: [32]u8 = undefined;
        Sha256.hash(encoded, &digest, .{});
        return digest;
    }
    pub fn readSnapshot(self: *@This(), namespace: []const u8) !types.ReadSnapshot {
        var ctx = try Context.init(self, namespace, null);
        defer ctx.deinit();
        var head = try ctx.readHead();
        defer head.deinit(self.alloc);
        return describeHead(self.alloc, ctx.domain, head.value);
    }
    fn describeHead(a: A, domain: [32]u8, value: Head) !types.ReadSnapshot {
        var lineage: [40]u8 = undefined;
        @memcpy(lineage[0..32], &domain);
        std.mem.writeInt(u64, lineage[32..40], value.write_epoch, .big);
        var lineage_id: [32]u8 = undefined;
        Sha256.hash(&lineage, &lineage_id, .{});
        return .{ .latest_lsn = value.latest_lsn, .first_lsn = value.first_lsn, .identity = try identity(a, domain, .{ .latest_lsn = value.latest_lsn, .write_epoch = value.write_epoch, .physical_first_lsn = value.physical_first_lsn, .records = value.records }), .lineage = lineage_id, .small_tail = value.inline_tail != null or value.deferred_tail != null, .parent_identity = if (value.read_parent) |parent_value| try identity(a, domain, parent_value) else null, .parent_lsn = if (value.read_parent) |parent_value| parent_value.latest_lsn else 0 };
    }
    /// Immutable serving metadata and an original local clock anchor. Callers
    /// may retain owned decoded rows, but cannot renew these lazy references.
    pub const CapturedHead = struct { head: Head, snapshot: types.ReadSnapshot, observed_ns: u64, scope: [32]u8 };
    fn captureScope(self: *@This(), namespace: []const u8) ![32]u8 {
        const bytes = try std.json.Stringify.valueAlloc(self.alloc, .{ self.bucket, self.prefix, namespace }, .{});
        defer self.alloc.free(bytes);
        var digest: [32]u8 = undefined;
        Sha256.hash(bytes, &digest, .{});
        return digest;
    }
    pub fn captureRead(self: *@This(), namespace: []const u8) !CapturedHead {
        var ctx = try Context.init(self, namespace, null);
        defer ctx.deinit();
        var head = try ctx.readHead();
        defer head.deinit(self.alloc);
        return .{ .head = head.value, .snapshot = try describeHead(self.alloc, ctx.domain, head.value), .observed_ns = ctx.opened_ns, .scope = try self.captureScope(namespace) };
    }
    /// An operation-scoped admission observation. Payload/ID/namespace are
    /// borrowed until deinit. HEAD's conditional revision and the receipt
    /// decision stay together; a caller cannot combine unrelated observations.
    pub const Admission = struct {
        owner: *IndexedObjectStore,
        namespace: []const u8,
        timestamp: u64,
        payload: []const u8,
        operation_id: []const u8,
        current: Snapshot,
        captured: CapturedHead,
        accepted: ?u64,
        consumed: bool = false,
        pub fn deinit(self: *@This()) void {
            self.current.deinit(self.owner.alloc);
        }
        pub fn append(self: *@This()) !?u64 {
            return self.owner.commit(self.namespace, self.timestamp, self.payload, self.operation_id, self.current.value.latest_lsn, self);
        }
    };
    fn requireOwner(self: *const @This(), head: Head) !void {
        if (!std.meta.eql(head.native_owner, self.native_owner)) return error.LakeSourceOwnerRequired;
    }
    /// Claim by HEAD CAS: a pre-claim writer can no longer publish its old
    /// observation; old binaries reject the new field on their next read.
    pub fn claimNativeOwner(self: *@This(), namespace_: []const u8, owner: [16]u8) !void {
        if (std.mem.allEqual(u8, &owner, 0)) return error.InvalidWal;
        var ctx = try Context.init(self, namespace_, null);
        defer ctx.deinit();
        for (0..self.max_attempts) |_| {
            var head = try ctx.readHead();
            defer head.deinit(self.alloc);
            if (head.value.native_owner) |previous| {
                if (!std.mem.eql(u8, &previous, &owner)) return error.LakeSourceOwnerRequired;
                self.native_owner = owner;
                return;
            }
            var next = head.value;
            next.native_owner = owner;
            next.write_epoch = std.math.add(u64, next.write_epoch, 1) catch return error.WalLsnExhausted;
            self.native_owner = owner;
            ctx.writeHead(next, head.revision) catch |err| switch (err) {
                error.PreconditionFailed => continue,
                else => return err,
            };
            return;
        }
        return error.LakeCheckpointConflict;
    }
    pub fn beginAdmission(self: *@This(), namespace: []const u8, timestamp: u64, payload: []const u8, operation_id: []const u8) !Admission {
        if (payload.len > payload_store.max_bytes) return error.WalRecordTooLarge;
        if (operation_id.len == 0 or operation_id.len > 4096) return error.InvalidWalOperationId;
        var ctx = try Context.init(self, namespace, null);
        defer ctx.deinit();
        var head = try ctx.readHead();
        errdefer head.deinit(self.alloc);
        try self.requireOwner(head.value);
        const accepted = try self.findReceipt(ctx.store(), head.value, timestamp, payload, operation_id);
        return .{ .owner = self, .namespace = namespace, .timestamp = timestamp, .payload = payload, .operation_id = operation_id, .current = head, .accepted = accepted, .captured = .{ .head = head.value, .snapshot = try describeHead(self.alloc, ctx.domain, head.value), .observed_ns = ctx.opened_ns, .scope = try self.captureScope(namespace) } };
    }
    fn findReceipt(self: *@This(), pages: tree.Store, head: Head, timestamp: u64, payload: []const u8, operation_id: []const u8) !?u64 {
        const found = try self.lookupReceipts(self.alloc, pages, head, &.{operation_id});
        defer self.alloc.free(found);
        const value = found[0] orelse return null;
        defer value.deinit(self.alloc);
        var digest: [32]u8 = undefined;
        Sha256.hash(payload, &digest, .{});
        if (value.value.len != 48 or std.mem.readInt(u64, value.value[8..16], .little) != timestamp or !std.mem.eql(u8, value.value[16..48], &digest)) return error.WalIdempotencyConflict;
        const lsn = std.mem.readInt(u64, value.value[0..8], .little);
        if (lsn == 0 or lsn > head.latest_lsn) return error.InvalidWal;
        return lsn;
    }
    /// Receipt lookup remains available after payload retention. It never
    /// allocates an LSN or mutates HEAD merely to resolve a source retry.
    pub fn findIdempotent(self: *@This(), namespace: []const u8, timestamp: u64, payload: []const u8, operation_id: []const u8) !?u64 {
        if (operation_id.len == 0 or operation_id.len > 4096) return error.InvalidWalOperationId;
        var ctx = try Context.init(self, namespace, null);
        defer ctx.deinit();
        var head = try ctx.readHead();
        defer head.deinit(self.alloc);
        return self.findReceipt(ctx.store(), head.value, timestamp, payload, operation_id);
    }

    pub fn readPointAlloc(self: *@This(), a: A, namespace: []const u8, id: []const u8, range: types.ReadRange) !types.PointRead {
        try range.check();
        if (range.start_lsn == 0 or range.end_lsn == std.math.maxInt(u64) or range.start_lsn > range.end_lsn) return error.InvalidWal;
        if (range.max_records == 0) return error.WalReadBudgetExceeded;
        var ctx = try Context.init(self, namespace, range.cancellation);
        defer ctx.deinit();
        var head = try ctx.readHead();
        defer head.deinit(self.alloc);
        if (range.start_lsn < head.value.first_lsn) return error.WalSnapshotExpired;
        if (range.end_lsn > head.value.latest_lsn) return error.WalVisibilityUnavailable;
        if (range.end_lsn != head.value.latest_lsn) return .{};
        if (head.value.deferred_tail) |*tail| {
            const view = try tail.view();
            var i = view.record_count;
            while (i > 0) {
                i -= 1;
                const encoded = view.records[i];
                const record = try codec.parseRecord(encoded, 0);
                if (record.lsn < range.start_lsn) break;
                // External bodies are never admitted to the deferred inline tail.
                if (record.external_payload) return error.InvalidWal;
                const mutation = @import("../api/codec.zig").decodeMutationView(record.payload) catch return .{};
                if (mutation.kind == .catalog) continue;
                if (!std.mem.eql(u8, id, mutation.doc_id)) continue;
                if (encoded.len + @sizeOf(types.Record) > range.max_bytes) return error.WalReadBudgetExceeded;
                const payload = if (record.external_payload) try payload_store.load(a, ctx.store(), record.payload, range.max_bytes -| (encoded.len + @sizeOf(types.Record))) else try a.dupe(u8, record.payload);
                errdefer a.free(payload);
                const operation_id = if (record.operation_id) |op| try a.dupe(u8, op) else null;
                errdefer if (operation_id) |op| a.free(op);
                try range.check();
                return .{ .indexed = true, .record = .{ .lsn = record.lsn, .timestamp_ns = record.timestamp_ns, .payload = payload, .operation_id = operation_id } };
            }
        }
        const index = head.value.document_index orelse return .{};
        if (range.end_lsn != head.value.latest_lsn or range.start_lsn < index.first_lsn) return .{};
        const found = try tree.lookupMany(a, ctx.store(), index.root, &.{id});
        defer a.free(found);
        defer if (found[0]) |value| value.deinit(a);
        const entry = found[0] orelse return .{ .indexed = true };
        if (entry.value.len < 8) return error.InvalidWal;
        const lsn = std.mem.readInt(u64, entry.value[0..8], .big);
        if (lsn < index.first_lsn or lsn > head.value.latest_lsn) return error.InvalidWal;
        if (lsn < range.start_lsn) return .{ .indexed = true };
        var storage: ?tree.BatchEntry = null;
        defer if (storage) |*value| value.deinit(a);
        const encoded = if (entry.value.len > 8) entry.value[8..] else blk: {
            var key: [8]u8 = undefined;
            std.mem.writeInt(u64, &key, lsn, .big);
            const values = try tree.lookupMany(a, ctx.store(), head.value.records, &.{&key});
            defer a.free(values);
            storage = values[0] orelse return error.InvalidWal;
            break :blk storage.?.value;
        };
        if (encoded.len + @sizeOf(types.Record) > range.max_bytes) return error.WalReadBudgetExceeded;
        const record = try codec.parseRecord(encoded, 0);
        if (record.lsn != lsn or record.next_cursor != encoded.len) return error.InvalidWal;
        const payload = if (record.external_payload) try payload_store.load(a, ctx.store(), record.payload, range.max_bytes -| (encoded.len + @sizeOf(types.Record))) else try a.dupe(u8, record.payload);
        errdefer a.free(payload);
        const mutation = try @import("../api/codec.zig").decodeMutationView(payload);
        if (!std.mem.eql(u8, id, mutation.doc_id)) return error.InvalidWal;
        const operation_id = if (record.operation_id) |op| try a.dupe(u8, op) else null;
        errdefer if (operation_id) |op| a.free(op);
        try range.check();
        return .{ .indexed = true, .record = .{ .lsn = lsn, .timestamp_ns = record.timestamp_ns, .payload = payload, .operation_id = operation_id } };
    }

    pub fn latestLsn(self: *@This(), namespace: []const u8) !u64 {
        var ctx = try Context.init(self, namespace, null);
        defer ctx.deinit();
        var head = try ctx.readHead();
        defer head.deinit(self.alloc);
        return head.value.latest_lsn;
    }

    /// Forward iteration over one authenticated cut. Navigation pages and the
    /// packed-object cache live for the cursor, while payloads are hydrated only
    /// when next() is called. The owner must outlive this operation.
    pub const CapturedReader = struct {
        state: *State,
        const State = struct {
            alloc: A,
            ctx: Context,
            head: Head,
            expected: u64,
            end_lsn: u64,
            max_record_bytes: usize,
            upper: [8]u8,
            cursor: ?tree.Cursor = null,
        };
        pub fn deinit(self: *CapturedReader) void {
            const state = self.state;
            if (state.cursor) |*cursor| cursor.deinit();
            state.ctx.deinit();
            state.alloc.destroy(state);
        }
        /// Returned payload and operation ID belong to `alloc`.
        pub fn next(self: *CapturedReader, alloc: A) !?types.Record {
            const state = self.state;
            try Context.check(&state.ctx);
            if (state.expected > state.end_lsn) return null;
            const base_latest = state.head.latest_lsn - if (state.head.deferred_tail) |*tail| tail.count() else @as(usize, 0);
            const encoded = value: {
                if (state.expected == state.head.latest_lsn) if (state.head.inline_tail) |*tail| break :value tail.bytes[0..tail.len];
                if (state.expected <= base_latest) {
                    if (state.cursor == null) {
                        var lower: [8]u8 = undefined;
                        std.mem.writeInt(u64, &lower, state.expected, .big);
                        state.cursor = try tree.Cursor.init(state.alloc, state.ctx.store(), state.head.records, &lower, &state.upper);
                    }
                    const entry = (try state.cursor.?.next()) orelse return error.InvalidWal;
                    if (entry.key.len != 8 or std.mem.readInt(u64, entry.key[0..8], .big) != state.expected) return error.InvalidWal;
                    break :value entry.value;
                }
                if (state.head.deferred_tail) |*tail| {
                    const view = try tail.view();
                    const index: usize = @intCast(state.expected - base_latest - 1);
                    if (index < view.record_count) break :value view.records[index];
                }
                return error.InvalidWal;
            };
            const record = try codec.parseRecord(encoded, 0);
            if (record.lsn != state.expected or record.next_cursor != encoded.len) return error.InvalidWal;
            const overhead = encoded.len + @sizeOf(types.Record);
            if (overhead > state.max_record_bytes) return error.WalReadBudgetExceeded;
            const payload = if (record.external_payload) try payload_store.load(alloc, state.ctx.store(), record.payload, state.max_record_bytes - overhead) else try alloc.dupe(u8, record.payload);
            errdefer alloc.free(payload);
            const id = if (record.operation_id) |value| try alloc.dupe(u8, value) else null;
            errdefer if (id) |value| alloc.free(value);
            try Context.check(&state.ctx);
            state.expected += 1;
            return .{ .lsn = record.lsn, .timestamp_ns = record.timestamp_ns, .payload = payload, .operation_id = id };
        }
    };
    pub fn capturedReader(self: *@This(), alloc: A, namespace: []const u8, captured: CapturedHead, options: struct {
        start_lsn: u64,
        end_lsn: u64,
        max_record_bytes: usize,
        cancellation: ?objectstore.CancellationToken = null,
    }) !CapturedReader {
        if (options.start_lsn == 0 or options.end_lsn == std.math.maxInt(u64)) return error.InvalidWal;
        const state = try alloc.create(CapturedReader.State);
        errdefer alloc.destroy(state);
        state.* = .{ .alloc = alloc, .ctx = try Context.init(self, namespace, options.cancellation), .head = captured.head, .expected = options.start_lsn, .end_lsn = options.end_lsn, .max_record_bytes = options.max_record_bytes, .upper = undefined };
        errdefer state.ctx.deinit();
        if (!std.mem.eql(u8, &captured.scope, &try self.captureScope(namespace))) return error.WalSnapshotScopeMismatch;
        if (!std.mem.eql(u8, &captured.snapshot.identity, &(try describeHead(self.alloc, state.ctx.domain, captured.head)).identity)) return error.InvalidWal;
        state.ctx.opened_ns = captured.observed_ns;
        state.ctx.bounded_roots = captured.head.root_lifetime_ms != null;
        try Context.check(&state.ctx);
        if (options.start_lsn < captured.head.first_lsn) return error.WalSnapshotExpired;
        if (options.end_lsn > captured.head.latest_lsn) return error.WalVisibilityUnavailable;
        const base_latest = captured.head.latest_lsn - if (captured.head.deferred_tail) |*tail| tail.count() else @as(usize, 0);
        std.mem.writeInt(u64, &state.upper, @min(options.end_lsn, base_latest) + 1, .big);
        return .{ .state = state };
    }

    pub fn readRangeAlloc(self: *@This(), alloc: A, namespace: []const u8, range: types.ReadRange) ![]types.Record {
        return self.readRangeAt(alloc, namespace, range, null);
    }
    pub fn readCapturedRangeAlloc(self: *@This(), alloc: A, namespace: []const u8, captured: CapturedHead, range: types.ReadRange) ![]types.Record {
        return self.readRangeAt(alloc, namespace, range, captured);
    }
    fn readRangeAt(self: *@This(), alloc: A, namespace: []const u8, range: types.ReadRange, captured: ?CapturedHead) ![]types.Record {
        try range.check();
        if (range.start_lsn == 0 or range.end_lsn == std.math.maxInt(u64)) return error.InvalidWal;
        var ctx = try Context.init(self, namespace, range.cancellation);
        defer ctx.deinit();
        var head = if (captured) |cut| pinned: {
            if (!std.mem.eql(u8, &cut.scope, &try self.captureScope(namespace))) return error.WalSnapshotScopeMismatch;
            if (!std.mem.eql(u8, &cut.snapshot.identity, &(try describeHead(self.alloc, ctx.domain, cut.head)).identity)) return error.InvalidWal;
            ctx.opened_ns = cut.observed_ns;
            ctx.bounded_roots = cut.head.root_lifetime_ms != null;
            try Context.check(&ctx);
            break :pinned Snapshot{ .value = cut.head };
        } else try ctx.readHead();
        defer head.deinit(self.alloc);
        if (range.start_lsn > range.end_lsn) return alloc.alloc(types.Record, 0);
        if (range.start_lsn < head.value.first_lsn) return error.WalSnapshotExpired;
        if (range.end_lsn > head.value.latest_lsn) return error.WalVisibilityUnavailable;
        const count = range.end_lsn - range.start_lsn + 1;
        if (count > range.max_records) return error.WalReadBudgetExceeded;
        if (range.start_lsn == head.value.latest_lsn and count == 1) if (head.value.inline_tail) |tail| {
            if (@as(usize, tail.len) + @sizeOf(types.Record) > range.max_bytes) return error.WalReadBudgetExceeded;
            const record = try codec.parseRecord(tail.bytes[0..tail.len], 0);
            const out = try alloc.alloc(types.Record, 1);
            errdefer alloc.free(out);
            const payload = if (record.external_payload) try payload_store.load(alloc, ctx.store(), record.payload, range.max_bytes -| (@as(usize, tail.len) + @sizeOf(types.Record))) else try alloc.dupe(u8, record.payload);
            errdefer alloc.free(payload);
            const id = if (record.operation_id) |value| try alloc.dupe(u8, value) else null;
            errdefer if (id) |value| alloc.free(value);
            try range.check();
            out[0] = .{ .lsn = record.lsn, .timestamp_ns = record.timestamp_ns, .payload = payload, .operation_id = id };
            return out;
        };
        var lower: [8]u8 = undefined;
        var upper: [8]u8 = undefined;
        std.mem.writeInt(u64, &lower, range.start_lsn, .big);
        const base_latest = head.value.latest_lsn - if (head.value.deferred_tail) |*tail| tail.count() else @as(usize, 0);
        std.mem.writeInt(u64, &upper, @min(range.end_lsn, base_latest) + 1, .big);
        var cursor = try tree.Cursor.init(alloc, ctx.store(), head.value.records, &lower, &upper);
        defer cursor.deinit();
        var out: std.ArrayListUnmanaged(types.Record) = .empty;
        errdefer {
            for (out.items) |record| {
                alloc.free(record.payload);
                if (record.operation_id) |id| alloc.free(id);
            }
            out.deinit(alloc);
        }
        var bytes: usize = 0;
        var expected = range.start_lsn;
        while (try cursor.next()) |entry| {
            try range.check();
            const record = try codec.parseRecord(entry.value, 0);
            if (entry.key.len != 8 or record.next_cursor != entry.value.len or record.lsn != expected or
                std.mem.readInt(u64, entry.key[0..8], .big) != expected) return error.InvalidWal;
            bytes = std.math.add(usize, bytes, entry.value.len + @sizeOf(types.Record)) catch return error.WalReadBudgetExceeded;
            if (bytes > range.max_bytes) return error.WalReadBudgetExceeded;
            const payload = if (record.external_payload) try payload_store.load(alloc, ctx.store(), record.payload, range.max_bytes -| bytes) else try alloc.dupe(u8, record.payload);
            errdefer alloc.free(payload);
            if (record.external_payload) bytes = std.math.add(usize, bytes, payload.len) catch return error.WalReadBudgetExceeded;
            const id = if (record.operation_id) |value| try alloc.dupe(u8, value) else null;
            errdefer if (id) |value| alloc.free(value);
            try out.append(alloc, .{ .lsn = record.lsn, .timestamp_ns = record.timestamp_ns, .payload = payload, .operation_id = id });
            expected += 1;
        }
        if (head.value.deferred_tail) |*tail| {
            const view = try tail.view();
            for (view.records[0..view.record_count]) |encoded| {
                const record = try codec.parseRecord(encoded, 0);
                if (record.lsn < range.start_lsn or record.lsn > range.end_lsn) continue;
                if (record.lsn != expected) return error.InvalidWal;
                bytes = std.math.add(usize, bytes, encoded.len + @sizeOf(types.Record)) catch return error.WalReadBudgetExceeded;
                if (bytes > range.max_bytes) return error.WalReadBudgetExceeded;
                const payload = if (record.external_payload) try payload_store.load(alloc, ctx.store(), record.payload, range.max_bytes -| bytes) else try alloc.dupe(u8, record.payload);
                errdefer alloc.free(payload);
                if (record.external_payload) bytes = std.math.add(usize, bytes, payload.len) catch return error.WalReadBudgetExceeded;
                const id = if (record.operation_id) |value| try alloc.dupe(u8, value) else null;
                errdefer if (id) |value| alloc.free(value);
                try out.append(alloc, .{ .lsn = record.lsn, .timestamp_ns = record.timestamp_ns, .payload = payload, .operation_id = id });
                expected += 1;
            }
        }
        if (expected != range.end_lsn + 1) return error.InvalidWal;
        try range.check();
        return out.toOwnedSlice(alloc);
    }

    /// Use the same HEAD CAS as truncation. A successful pin proves that
    /// the required prefix still exists at the instant collection is fenced.
    pub fn pinRetention(self: *@This(), namespace: []const u8, pin: RetentionPin, now_ms: u64) !void {
        if (std.mem.allEqual(u8, &pin.owner, 0) or now_ms == 0 or pin.expires_ms <= now_ms)
            return error.InvalidWal;
        var ctx = try Context.init(self, namespace, null);
        defer ctx.deinit();
        for (0..self.max_attempts) |_| {
            var head = try ctx.readHead();
            defer head.deinit(self.alloc);
            if (pin.through < head.value.first_lsn - 1) return error.WalSnapshotExpired;
            if (pin.through > head.value.latest_lsn) return error.WalVisibilityUnavailable;
            var next = head.value;
            var pins = next.retention_pins orelse @as([max_retention_pins]?RetentionPin, @splat(null));
            var available: ?usize = null;
            var previous: ?usize = null;
            for (&pins, 0..) |*entry, index| {
                if (entry.*) |saved| {
                    if (saved.expires_ms <= now_ms) {
                        entry.* = null;
                    } else if (std.mem.eql(u8, &saved.owner, &pin.owner)) {
                        previous = index;
                    }
                }
                if (entry.* == null and available == null) available = index;
            }
            const slot = previous orelse available orelse return error.WalRetentionQuota;
            if (pins[slot]) |saved| {
                if (saved.retired == true) return error.WalRetentionRetired;
                if (pin.through < saved.through) return error.WalRetentionPositionRegressed;
                pins[slot] = .{ .owner = pin.owner, .through = pin.through, .expires_ms = @max(saved.expires_ms, pin.expires_ms), .snapshot = pin.snapshot };
            } else pins[slot] = pin;
            next.retention_pins = pins;
            ctx.writeHead(next, head.revision) catch |err| switch (err) {
                error.PreconditionFailed => continue,
                else => return err,
            };
            return;
        }
        return error.WalCommitContended;
    }

    /// Fence stale renewals for the rest of the pin's accepted lifetime.
    /// A retired entry consumes no WAL or snapshot retention.
    pub fn retireRetentionPin(self: *@This(), namespace: []const u8, owner: [16]u8, expires_ms: u64, now_ms: u64) !void {
        var ctx = try Context.init(self, namespace, null);
        defer ctx.deinit();
        for (0..self.max_attempts) |_| {
            var head = try ctx.readHead();
            defer head.deinit(self.alloc);
            var next = head.value;
            var pins = next.retention_pins orelse @as([max_retention_pins]?RetentionPin, @splat(null));
            var available: ?usize = null;
            const existing = for (pins, 0..) |entry, index| {
                if (entry) |pin| {
                    if (std.mem.eql(u8, &pin.owner, &owner)) break index;
                    if (pin.expires_ms > now_ms) continue;
                }
                if (available == null) available = index;
            } else null;
            const accepted_expiry = if (existing) |index| @max(expires_ms, pins[index].?.expires_ms) else expires_ms;
            if (accepted_expiry <= now_ms) return;
            const index = existing orelse available orelse return error.WalRetentionQuota;
            if (pins[index]) |saved| if (saved.retired == true and saved.expires_ms == accepted_expiry and
                std.mem.eql(u8, &saved.owner, &owner)) return;
            pins[index] = .{ .owner = owner, .through = head.value.first_lsn - 1, .expires_ms = accepted_expiry, .retired = true };
            next.retention_pins = pins;
            ctx.writeHead(next, head.revision) catch |err| switch (err) {
                error.PreconditionFailed => continue,
                else => return err,
            };
            return;
        }
        return error.WalCommitContended;
    }

    /// Logical retention does not reset the high watermark or idempotency
    /// receipts. Immutable page reclamation must be separately lease-fenced.
    pub fn truncatePrefix(self: *@This(), namespace: []const u8, keep_from: u64) !u64 {
        var ctx = try Context.init(self, namespace, null);
        defer ctx.deinit();
        for (0..self.max_attempts) |_| {
            var head = try ctx.readHead();
            defer head.deinit(self.alloc);
            const now_ms = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
            const requested_floor = @min(keep_from, head.value.latest_lsn + 1);
            const next_floor = if (requested_floor == 0) 0 else head.value.retentionCut(requested_floor - 1, now_ms) + 1;
            if (next_floor <= head.value.first_lsn) return 0;
            var updated = head.value;
            updated.first_lsn = next_floor;
            ctx.writeHead(updated, head.revision) catch |err| switch (err) {
                error.PreconditionFailed => continue,
                else => return err,
            };
            return next_floor - head.value.first_lsn;
        }
        return error.WalCommitContended;
    }

    /// Remove only a bounded prefix of logically expired records. The receipt
    /// index and high watermark survive compaction. A later epoch barrier and
    /// reader grace period are required before deleting unreachable pages.
    pub fn compactPrefixStep(self: *@This(), namespace: []const u8, max_records: usize) !bool {
        return self.compactPrefixStepWithCancellation(namespace, max_records, null);
    }
    pub fn compactPrefixStepWithCancellation(self: *@This(), namespace: []const u8, max_records: usize, cancellation: ?objectstore.CancellationToken) !bool {
        if (max_records == 0 or max_records > 256) return error.InvalidWalBatch;
        var ctx = try Context.init(self, namespace, cancellation);
        defer ctx.deinit();
        for (0..self.max_attempts) |_| {
            var head = try ctx.readHead();
            defer head.deinit(self.alloc);
            if (head.value.physical_first_lsn == head.value.first_lsn) return false;
            ctx.setEpoch(head.value.write_epoch);
            var uploads = tree.Forest{ .alloc = self.alloc, .underlying = ctx.store() };
            defer uploads.deinit();
            var cache = tree.Cache{ .alloc = self.alloc, .underlying = uploads.store() };
            defer cache.deinit();
            const pages = cache.store();
            const materialized = try self.materialize(pages, head.value);
            const pruned = try self.pruneDocumentIndex(pages, materialized, @min(head.value.first_lsn, head.value.physical_first_lsn +| max_records));
            const end = pruned.end;
            var keys: [256][8]u8 = undefined;
            var changes: [256]tree.Mutation = undefined;
            const count: usize = @intCast(end - head.value.physical_first_lsn);
            for (keys[0..count], changes[0..count], 0..) |*key, *change, i| {
                std.mem.writeInt(u64, key, head.value.physical_first_lsn + i, .big);
                change.* = .{ .key = key, .value = null };
            }
            var updated = materialized;
            updated.document_index = pruned.index;
            updated.records = try tree.apply(self.alloc, pages, materialized.records, changes[0..count]);
            updated.physical_first_lsn = end;
            try ctx.finishForest(&uploads, &updated);
            ctx.writeHead(updated, head.revision) catch |err| switch (err) {
                error.PreconditionFailed => continue,
                else => return err,
            };
            return end != updated.first_lsn;
        }
        return error.WalCommitContended;
    }

    pub const Collection = struct { records: ?tree.Ref, operations: ?tree.Ref, documents: ?tree.Ref = null, retired_before: u64, domain: [32]u8 };
    pub const ActiveCollection = struct { id: [16]u8, roots: Collection };

    /// The managed HEAD is the only active-job pointer. A collector must resume
    /// this job rather than recreate a cached job after it has been finished.
    pub fn collectionStatus(self: *@This(), namespace: []const u8, cancellation: ?objectstore.CancellationToken) !?ActiveCollection {
        var ctx = try Context.init(self, namespace, cancellation);
        defer ctx.deinit();
        var head = try ctx.readHead();
        defer head.deinit(self.alloc);
        if (head.value.root_lifetime_ms == null) return error.ManagedCollectionRequired;
        if (std.mem.allEqual(u8, &head.value.gc_attempt, 0)) return null;
        return .{ .id = head.value.gc_attempt, .roots = .{ .records = head.value.gc_records, .operations = head.value.gc_operations, .documents = head.value.gc_documents, .retired_before = head.value.gc_retired_before, .domain = ctx.domain } };
    }

    /// Durable job completion must precede this matching-ID release. Clearing a
    /// newer job, or resurrecting an older one, is never an idempotent retry.
    pub fn finishCollection(self: *@This(), namespace: []const u8, id: [16]u8, retired_before: u64, cancellation: ?objectstore.CancellationToken) !bool {
        if (std.mem.allEqual(u8, &id, 0)) return error.InvalidCollectionId;
        var ctx = try Context.init(self, namespace, cancellation);
        defer ctx.deinit();
        for (0..self.max_attempts) |_| {
            var head = try ctx.readHead();
            defer head.deinit(self.alloc);
            if (head.value.root_lifetime_ms == null) return error.ManagedCollectionRequired;
            if (!std.mem.eql(u8, &head.value.gc_attempt, &id) or head.value.gc_retired_before != retired_before) return false;
            var next = head.value;
            next.gc_attempt = @splat(0);
            next.gc_records = null;
            next.gc_operations = null;
            next.gc_documents = null;
            next.gc_retired_before = 0;
            ctx.writeHead(next, head.revision) catch |err| switch (err) {
                error.PreconditionFailed => continue,
                else => return err,
            };
            return true;
        }
        return error.WalCommitContended;
    }
    /// Atomically fences every writer that could publish an older upload
    /// attempt. Caller must retain these roots and honor bounded reader leases
    /// before sweeping attempts older than retired_before. Idempotent by job ID.
    pub fn beginCollection(self: *@This(), namespace: []const u8, id: [16]u8) !Collection {
        return self.beginCollectionWithCancellation(namespace, id, null);
    }
    pub fn beginCollectionWithCancellation(self: *@This(), namespace: []const u8, id: [16]u8, cancellation: ?objectstore.CancellationToken) !Collection {
        if (std.mem.allEqual(u8, &id, 0)) return error.InvalidCollectionId;
        var ctx = try Context.init(self, namespace, cancellation);
        defer ctx.deinit();
        for (0..self.max_attempts) |_| {
            var head = try ctx.readHead();
            defer head.deinit(self.alloc);
            var next = head.value;
            if (!std.mem.eql(u8, &next.gc_attempt, &id)) {
                if (next.root_lifetime_ms != null and !std.mem.allEqual(u8, &next.gc_attempt, 0)) return error.CollectionBusy;
                ctx.setEpoch(head.value.write_epoch);
                var uploads = tree.Forest{ .alloc = self.alloc, .underlying = ctx.store() };
                defer uploads.deinit();
                var cache = tree.Cache{ .alloc = self.alloc, .underlying = uploads.store() };
                defer cache.deinit();
                next = try self.materialize(cache.store(), next);
                try ctx.finishForest(&uploads, &next);
                next.write_epoch = std.math.add(u64, next.write_epoch, 1) catch return error.WalLsnExhausted;
                next.gc_attempt = id;
                next.gc_records = next.records;
                next.gc_operations = next.operations;
                next.gc_documents = if (next.document_index) |index| index.root else null;
                next.gc_retired_before = next.write_epoch;
                ctx.writeHead(next, head.revision) catch |err| switch (err) {
                    error.PreconditionFailed => continue,
                    else => return err,
                };
            }
            return .{ .records = next.gc_records, .operations = next.gc_operations, .documents = next.gc_documents, .retired_before = next.gc_retired_before, .domain = ctx.domain };
        }
        return error.WalCommitContended;
    }

    pub fn tracePage(self: *@This(), alloc: A, namespace: []const u8, ref: tree.Ref) !tree.NavigationPage {
        if (self.managed_reads) return error.CollectionProofRequired;
        var ctx = try Context.init(self, namespace, null);
        defer ctx.deinit();
        return tree.readNavigationPage(alloc, ctx.store(), ref);
    }
    pub fn traceCollectionPage(self: *@This(), alloc: A, namespace: []const u8, id: [16]u8, retired_before: u64, ref: tree.Ref, cancellation: ?objectstore.CancellationToken) !tree.NavigationPage {
        if (std.mem.allEqual(u8, &id, 0)) return error.InvalidCollectionId;
        var ctx = try Context.init(self, namespace, cancellation);
        defer ctx.deinit();
        var head = try ctx.readHead();
        defer head.deinit(self.alloc);
        if (head.value.root_lifetime_ms == null) return error.ManagedCollectionRequired;
        if (!std.mem.eql(u8, &head.value.gc_attempt, &id) or head.value.gc_retired_before != retired_before) return error.CollectionSuperseded;
        return tree.readNavigationPage(alloc, ctx.store(), ref);
    }
    pub const WriteRead = struct { key: []const u8, max_response_bytes: u32 };
    /// Independent immutable roots only. The eventual mutation still decodes
    /// and authenticates each page and the final commit validates dependencies.
    pub fn writeReadAhead(self: *@This(), alloc: A, namespace: []const u8) ![]const WriteRead {
        var ctx = try Context.init(self, namespace, null);
        defer ctx.deinit();
        var head = try ctx.readHead();
        defer head.deinit(self.alloc);
        var result = std.ArrayList(WriteRead).empty;
        errdefer {
            for (result.items) |item| alloc.free(item.key);
            result.deinit(alloc);
        }
        for ([_]?tree.Ref{ head.value.records, head.value.operations, if (head.value.document_index) |index| index.root else null }) |optional| {
            const ref = optional orelse continue;
            if (ref.pack != null or ref.bytes > 16384) continue;
            const key = try ctx.pageKey(alloc, ref);
            var duplicate = false;
            for (result.items) |item| if (std.mem.eql(u8, item.key, key)) {
                duplicate = true;
                break;
            };
            if (duplicate) {
                alloc.free(key);
                continue;
            }
            errdefer alloc.free(key);
            try result.append(alloc, .{ .key = key, .max_response_bytes = ref.bytes });
        }
        return result.toOwnedSlice(alloc);
    }

    pub fn pageKeyAlloc(self: *@This(), alloc: A, namespace: []const u8, ref: tree.Ref) ![]u8 {
        var ctx = try Context.init(self, namespace, null);
        defer ctx.deinit();
        return ctx.pageKey(alloc, ref);
    }

    const Snapshot = struct {
        value: Head = .{},
        revision: ?objectstore.ObjectRevision = null,
        fn deinit(self: *@This(), alloc: A) void {
            if (self.revision) |value| {
                var owned = value;
                owned.deinit(alloc);
            }
        }
    };

    const Context = struct {
        owner: *IndexedObjectStore,
        root: []u8,
        domain: [32]u8,
        cancellation: ?objectstore.CancellationToken,
        opened_ns: u64,
        bounded_roots: bool,
        attempt: [16]u8 = @splat(0),
        pack_enabled: bool = false,
        packed_cache: ?struct { allocator: A, digest: [32]u8, attempt: [16]u8, bytes: []u8 } = null,

        fn init(owner: *IndexedObjectStore, namespace: []const u8, cancellation: ?objectstore.CancellationToken) !@This() {
            // Hash the namespace so untrusted names cannot escape the prefix.
            var digest: [32]u8 = undefined;
            Sha256.hash(namespace, &digest, .{});
            const root = try std.fmt.allocPrint(owner.alloc, "{s}/wal-v1/{s}", .{ owner.prefix, std.fmt.bytesToHex(digest, .lower) });
            var domain: [32]u8 = undefined;
            Sha256.hash(root, &domain, .{});
            return .{ .owner = owner, .root = root, .domain = domain, .cancellation = cancellation orelse owner.cancellation, .opened_ns = owner.read_clock.read(), .bounded_roots = owner.managed_reads, .pack_enabled = owner.packed_pages_enabled };
        }
        fn deinit(self: *@This()) void {
            if (self.packed_cache) |cache| cache.allocator.free(cache.bytes);
            self.owner.alloc.free(self.root);
        }
        fn setEpoch(self: *@This(), epoch: u64) void {
            std.mem.writeInt(u64, self.attempt[0..8], epoch, .big);
        }
        fn store(self: *@This()) tree.Store {
            return .{ .ptr = self, .domain = self.domain, .get = getPage, .read_many = if (self.owner.client.vtable.get_objects != null) .{ .ptr = self, .read = readPages } else null, .put = putPage, .put_many = putPages, .pack_many = if (self.pack_enabled) packPages else null, .check = check, .prefix_keys = true, .attempt = self.attempt };
        }
        fn check(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.cancellation) |token| try token.check();
            if (self.rootExpired()) return error.WalSnapshotExpired;
        }
        fn rootExpired(self: *const @This()) bool {
            if (!self.bounded_roots) return false;
            const now = self.owner.read_clock.read();
            return self.opened_ns == 0 or self.opened_ns == std.math.maxInt(u64) or now == 0 or now == std.math.maxInt(u64) or now < self.opened_ns or now - self.opened_ns >= @as(u64, root_lifetime_ms) * std.time.ns_per_ms;
        }
        fn transportCancelled(raw: *const anyopaque) bool {
            const self: *const @This() = @ptrCast(@alignCast(raw));
            return (if (self.cancellation) |token| token.isCancelled() else false) or self.rootExpired();
        }
        fn transportToken(self: *@This()) objectstore.CancellationToken {
            return .{ .ptr = self, .is_cancelled_fn = transportCancelled };
        }
        fn readHead(self: *@This()) !Snapshot {
            try check(self);
            const a = self.owner.alloc;
            const key = try std.fmt.allocPrint(a, "{s}/HEAD", .{self.root});
            defer a.free(key);
            var result = self.owner.client.getObject(self.owner.bucket, key, .{ .skip_metadata_probe = true, .max_response_bytes = 4096, .cancellation = self.transportToken() }) catch |err| switch (err) {
                error.FileNotFound => {
                    try check(self);
                    return .{ .value = .{ .root_lifetime_ms = if (self.owner.managed_reads) root_lifetime_ms else null } };
                },
                else => {
                    if (err == error.Canceled) try check(self);
                    return err;
                },
            };
            defer result.deinit(a);
            const parsed = try std.json.parseFromSlice(Head, a, result.body, .{});
            defer parsed.deinit();
            const head = parsed.value;
            if (head.format < 2 or head.format > 8 or head.latest_lsn == std.math.maxInt(u64)) return error.InvalidWal;
            if (head.native_owner) |owner| if (std.mem.allEqual(u8, &owner, 0)) return error.InvalidWal;
            if (head.retention_pins) |pins| for (pins) |entry| {
                if (entry) |pin| {
                    if (pin.through > head.latest_lsn or pin.expires_ms == 0 or std.mem.allEqual(u8, &pin.owner, 0)) return error.InvalidWal;
                }
            };
            if ((head.packed_pages orelse false) != (head.format == 5) and head.format != 6 and head.format != 7 and head.format != 8) return error.InvalidWal;
            if ((head.format != 7 and head.format != 8 and (head.deferred_indexes == true) != (head.format == 6)) or (head.deferred_tail != null and head.deferred_indexes != true)) return error.InvalidWal;
            if (head.deferred_tail) |*tail| try tail.validate(head.latest_lsn);
            const base_latest = head.latest_lsn - if (head.deferred_tail) |*tail| tail.count() else @as(usize, 0);
            self.pack_enabled = self.owner.packed_pages_enabled or (head.packed_pages orelse false);
            if (head.root_lifetime_ms) |limit| {
                if (limit != root_lifetime_ms) return error.InvalidWal;
                self.bounded_roots = true;
            } else if (self.owner.managed_reads) return error.WalReaderContractMissing;
            try check(self);
            if (head.write_epoch == 0 or head.physical_first_lsn == 0 or head.physical_first_lsn > head.first_lsn or head.physical_first_lsn > base_latest + 1 or head.first_lsn == 0 or
                head.first_lsn > head.latest_lsn + 1 or (base_latest >= head.physical_first_lsn and head.records == null)) return error.InvalidWal;
            if (head.format != 8 and (head.external_payloads == true) != (head.format == 7)) return error.InvalidWal;
            if (head.format < 4 and (head.document_index != null or head.read_parent != null or head.gc_documents != null)) return error.InvalidWal;
            if (head.format < 4 and (head.format == 3) != (head.inline_tail != null)) return error.InvalidWal;
            if (head.document_index) |index| {
                if (index.first_lsn == 0 or index.first_lsn > head.latest_lsn + 1) return error.InvalidWal;
                if (base_latest >= @max(index.first_lsn, head.physical_first_lsn) and index.root == null and !head.catalog_fenced) return error.InvalidWal;
                if (index.root) |ref| {
                    try ref.validate();
                    if (ref.records > head.latest_lsn) return error.InvalidWal;
                }
            }
            if (head.read_parent) |parent_| {
                if (parent_.latest_lsn >= head.latest_lsn or parent_.write_epoch == 0 or parent_.physical_first_lsn == 0 or parent_.physical_first_lsn > parent_.latest_lsn + 1) return error.InvalidWal;
                if ((parent_.latest_lsn >= parent_.physical_first_lsn) != (parent_.records != null)) return error.InvalidWal;
                if (parent_.records) |ref| {
                    try ref.validate();
                    if (ref.records != parent_.latest_lsn + 1 - parent_.physical_first_lsn) return error.InvalidWal;
                }
            }
            for ([_]?tree.Ref{ head.gc_records, head.gc_operations, head.gc_documents }) |ref| if (ref) |value| try value.validate();
            if (head.root_lifetime_ms != null) {
                if (std.mem.allEqual(u8, &head.gc_attempt, 0)) {
                    if (head.gc_records != null or head.gc_operations != null or head.gc_documents != null or head.gc_retired_before != 0) return error.InvalidWal;
                } else if (head.gc_retired_before < 2 or head.gc_retired_before > head.write_epoch) return error.InvalidWal;
            }
            if ((head.format == 8) != head.catalog_fenced) return error.InvalidWal;
            if (head.catalog_fenced and !self.owner.catalog_fences_enabled) return error.CatalogWalActivationRequired;
            if (head.catalog_pending_lsn) |lsn| if (!head.catalog_fenced or lsn < head.first_lsn or lsn > head.latest_lsn) return error.InvalidWal;
            if (head.inline_tail) |tail| {
                const record = codec.parseRecord(tail.bytes[0..tail.len], 0) catch return error.InvalidWal;
                if (record.lsn != head.latest_lsn or record.next_cursor != tail.len or head.first_lsn > head.latest_lsn) return error.InvalidWal;
            }
            if (head.records) |ref| {
                try ref.validate();
                if (ref.records != base_latest + 1 - head.physical_first_lsn) return error.InvalidWal;
            }
            if (head.operations) |ref| {
                try ref.validate();
                if (ref.records > head.latest_lsn) return error.InvalidWal;
            }
            const revision = result.metadata.writeRevision() orelse return error.MissingObjectRevision;
            return .{ .value = head, .revision = try revision.clone(a) };
        }
        fn writeHead(self: *@This(), head: Head, revision: ?objectstore.ObjectRevision) !void {
            try check(self);
            if (head.catalog_pending_lsn) |lsn| if (head.first_lsn > lsn) return error.CatalogUpdateInProgress;
            try self.owner.requireOwner(head);
            const a = self.owner.alloc;
            const key = try std.fmt.allocPrint(a, "{s}/HEAD", .{self.root});
            defer a.free(key);
            var upgraded = head;
            upgraded.packed_pages = if (self.pack_enabled or (head.packed_pages orelse false)) true else null;
            if (upgraded.first_lsn > upgraded.latest_lsn) upgraded.inline_tail = null;
            upgraded.format = if (upgraded.catalog_fenced) 8 else if (upgraded.external_payloads == true) 7 else if (upgraded.deferred_indexes == true) 6 else if (upgraded.packed_pages == true) 5 else if (upgraded.document_index != null or upgraded.read_parent != null or upgraded.gc_documents != null) 4 else if (upgraded.inline_tail != null) 3 else 2;
            var bytes = try std.json.Stringify.valueAlloc(a, upgraded, .{ .emit_null_optional_fields = false });
            if (bytes.len > 4096 and upgraded.inline_tail != null) {
                a.free(bytes);
                upgraded.inline_tail = null;
                upgraded.format = if (upgraded.catalog_fenced) 8 else if (upgraded.external_payloads == true) 7 else if (upgraded.deferred_indexes == true) 6 else if (upgraded.packed_pages == true) 5 else if (upgraded.document_index != null or upgraded.read_parent != null or upgraded.gc_documents != null) 4 else 2;
                bytes = try std.json.Stringify.valueAlloc(a, upgraded, .{ .emit_null_optional_fields = false });
            }
            defer a.free(bytes);
            if (bytes.len > 4096) return error.WalHeadTooLarge;
            var result = self.owner.client.compareAndPut(self.owner.bucket, key, bytes, revision, .{
                .content_type = "application/json",
                .cancellation = self.transportToken(),
            }) catch |err| {
                if (err == error.Canceled) try check(self);
                return err;
            };
            // A committed HEAD remains a successful acknowledgement even if
            // its response arrived after the root-use deadline.
            defer result.deinit(a);
        }
        fn pageKey(self: *@This(), a: A, ref: tree.Ref) ![]u8 {
            if (std.mem.allEqual(u8, &ref.attempt, 0)) return std.fmt.allocPrint(a, "{s}/pages/{s}", .{ self.root, std.fmt.bytesToHex(ref.artifactDigest(), .lower) });
            return std.fmt.allocPrint(a, "{s}/pages/{s}/{s}", .{ self.root, std.fmt.bytesToHex(ref.attempt, .lower), std.fmt.bytesToHex(ref.artifactDigest(), .lower) });
        }
        fn getPage(raw: *anyopaque, a: A, ref: tree.Ref) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try check(raw);
            try ref.validate();
            const headroom = @import("../build/lake_build_limits.zig").WorkingSetAllocator.cacheHeadroom(self.owner.alloc) orelse std.math.maxInt(usize);
            if (ref.pack) |location| if (location.bytes <= tree.Forest.max_bytes + tree.max_write_batch * 4096 and @as(usize, location.bytes) +| ref.bytes +| tree.readWorkspace(ref) <= headroom) {
                const hit = if (self.packed_cache) |cache| cache.bytes.len == location.bytes and std.mem.eql(u8, &cache.digest, &location.digest) and std.mem.eql(u8, &cache.attempt, &ref.attempt) else false;
                if (!hit) {
                    const key = try self.pageKey(a, ref);
                    defer a.free(key);
                    const cache_allocator = self.owner.alloc;
                    var client = self.owner.client;
                    client.allocator = cache_allocator;
                    var result = try client.getObject(self.owner.bucket, key, .{ .skip_metadata_probe = true, .max_response_bytes = location.bytes, .cancellation = self.transportToken() });
                    defer result.metadata.deinit(cache_allocator);
                    errdefer cache_allocator.free(result.body);
                    try check(raw);
                    var digest: [32]u8 = undefined;
                    Sha256.hash(result.body, &digest, .{});
                    if (result.body.len != location.bytes or !std.mem.eql(u8, &digest, &location.digest)) return error.ArtifactIntegrityMismatch;
                    if (self.packed_cache) |cache| cache.allocator.free(cache.bytes);
                    self.packed_cache = .{ .allocator = cache_allocator, .digest = digest, .attempt = ref.attempt, .bytes = result.body };
                }
                return a.dupe(u8, self.packed_cache.?.bytes[location.offset..][0..ref.bytes]);
            };
            const key = try self.pageKey(a, ref);
            defer a.free(key);
            var client = self.owner.client;
            client.allocator = a;
            var result = client.getObject(self.owner.bucket, key, .{ .skip_metadata_probe = true, .max_response_bytes = ref.bytes, .range = if (ref.pack != null) .{ .offset = ref.offset(), .length = ref.bytes } else null, .cancellation = self.transportToken() }) catch |err| {
                if (err == error.Canceled) try check(raw);
                return err;
            };
            defer result.metadata.deinit(a);
            errdefer a.free(result.body);
            try check(raw);
            return result.body;
        }
        fn readPages(raw: *anyopaque, a: A, refs: []const tree.Ref, output: []tree.NavigationPage) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (refs.len != output.len or refs.len > @import("objectstore").ordered_tree.max_read_batch) return error.InvalidGraphPage;
            var initialized: usize = 0;
            errdefer for (output[0..initialized]) |*page| page.deinit(a);
            var begin: usize = 0;
            while (begin < refs.len) {
                try check(raw);
                // A packed page may already share the request's physical block.
                if (refs[begin].pack != null or refs[begin].bytes > 256 * 1024) {
                    const encoded = try getPage(raw, a, refs[begin]);
                    output[begin] = try tree.decodeNavigationPage(a, self.domain, refs[begin], encoded);
                    initialized += 1;
                    begin += 1;
                    continue;
                }
                var requests: [4]objectstore.GetObjectRequest = undefined;
                var count: usize = 0;
                defer for (requests[0..count]) |request| a.free(request.key);
                var batch_bytes: usize = 0;
                while (begin + count < refs.len and count < requests.len and refs[begin + count].pack == null) : (count += 1) {
                    const ref = refs[begin + count];
                    try ref.validate();
                    if (ref.bytes > 256 * 1024 - batch_bytes) break;
                    batch_bytes += ref.bytes;
                    requests[count] = .{ .key = try self.pageKey(a, ref), .options = .{ .skip_metadata_probe = true, .max_response_bytes = ref.bytes, .cancellation = self.transportToken() } };
                }
                var client = self.owner.client;
                client.allocator = a;
                const results = try client.getObjects(self.owner.bucket, requests[0..count]);
                defer {
                    for (results) |*result| if (result.*) |*value| value.deinit(a);
                    a.free(results);
                }
                try check(raw);
                for (results, 0..) |*result, i| {
                    const body = (result.* orelse return error.FileNotFound).body;
                    result.*.?.body = &.{};
                    output[begin + i] = try tree.decodeNavigationPage(a, self.domain, refs[begin + i], body);
                    initialized += 1;
                }
                begin += count;
            }
        }
        fn finishForest(_: *@This(), forest: *tree.Forest, head: *Head) !void {
            var roots = [_]?tree.Ref{ head.records, head.operations, if (head.document_index) |index| index.root else null };
            try forest.finish(&roots);
            head.records = roots[0];
            head.operations = roots[1];
            if (head.document_index) |*index| index.root = roots[2];
        }
        fn packPages(raw: *anyopaque, writes: []tree.Write) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try check(raw);
            if (writes.len == 0 or writes.len > tree.max_write_batch) return error.InvalidObjectBatch;
            var total: usize = 0;
            for (writes) |write| {
                try write.ref.validate();
                if (write.ref.pack != null or write.ref.bytes != write.bytes.len or !std.mem.eql(u8, &write.ref.attempt, &self.attempt)) return error.InvalidGraphPage;
                total = try std.math.add(usize, total, write.bytes.len);
            }
            // External WAL payload pages can exceed the forest batching target.
            if (total > tree.max_pack_bytes) return error.InvalidObjectBatch;
            const a = self.owner.alloc;
            const bytes = try a.alloc(u8, total);
            defer a.free(bytes);
            var offset: usize = 0;
            for (writes) |write| {
                @memcpy(bytes[offset..][0..write.bytes.len], write.bytes);
                offset += write.bytes.len;
            }
            var digest: [32]u8 = undefined;
            Sha256.hash(bytes, &digest, .{});
            const key = try self.pageKey(a, .{ .digest = digest, .attempt = self.attempt, .bytes = @intCast(total), .height = 0, .records = 1 });
            defer a.free(key);
            var result: ?objectstore.types.PutResult = self.owner.client.putObject(self.owner.bucket, key, bytes, .{ .if_none_match = true, .cancellation = self.transportToken() }) catch |err| switch (err) {
                error.PreconditionFailed => blk: {
                    var existing = try self.owner.client.getObject(self.owner.bucket, key, .{ .skip_metadata_probe = true, .max_response_bytes = total, .cancellation = self.transportToken() });
                    defer existing.deinit(a);
                    if (!std.mem.eql(u8, bytes, existing.body)) return error.ArtifactIntegrityMismatch;
                    break :blk null;
                },
                else => return err,
            };
            defer if (result) |*value| value.deinit(a);
            try check(raw);
            offset = 0;
            for (writes) |*write| {
                write.ref.pack = .{ .digest = digest, .bytes = @intCast(total), .offset = @intCast(offset) };
                offset += write.bytes.len;
            }
        }
        fn putPages(raw: *anyopaque, writes: []const tree.Write) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (writes.len == 0 or writes.len > tree.max_write_batch) return error.InvalidObjectBatch;
            const a = self.owner.alloc;
            var requests: [tree.max_write_batch]objectstore.types.PutObjectRequest = undefined;
            var initialized: usize = 0;
            defer for (requests[0..initialized]) |item| a.free(item.key);
            for (writes, requests[0..writes.len]) |write, *request| {
                try check(raw);
                request.* = .{ .key = try self.pageKey(a, write.ref), .body = write.bytes, .options = .{ .if_none_match = true, .cancellation = self.transportToken() } };
                initialized += 1;
            }
            const results = self.owner.client.putObjects(self.owner.bucket, requests[0..writes.len]) catch |err| switch (err) {
                error.PreconditionFailed => {
                    for (writes) |write| try putPage(raw, write.ref, write.bytes);
                    return;
                },
                else => {
                    if (err == error.Canceled) try check(raw);
                    return err;
                },
            };
            defer {
                for (results) |*result| result.deinit(a);
                a.free(results);
            }
            try check(raw);
        }
        fn putPage(raw: *anyopaque, ref: tree.Ref, bytes: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try check(raw);
            const a = self.owner.alloc;
            const key = try self.pageKey(a, ref);
            defer a.free(key);
            var result = self.owner.client.putObject(self.owner.bucket, key, bytes, .{ .if_none_match = true, .cancellation = self.transportToken() }) catch |err| switch (err) {
                error.PreconditionFailed => {
                    // Existing content-addressed bytes are still authenticated
                    // before accepting a successful immutable upload.
                    const existing = try getPage(raw, a, ref);
                    defer a.free(existing);
                    if (!std.mem.eql(u8, existing, bytes)) return error.ArtifactIntegrityMismatch;
                    return;
                },
                else => {
                    if (err == error.Canceled) try check(raw);
                    return err;
                },
            };
            defer result.deinit(a);
            try check(raw);
        }
    };

    const vtable: WalStore.VTable = .{
        .deinit = erasedDeinit,
        .append = erasedAppend,
        .append_idempotent = erasedIdempotent,
        .append_batch = erasedUnkeyedBatch,
        .append_batch_idempotent = erasedBatch,
        .append_batch_idempotent_if_latest = erasedConditionalBatch,
        .append_idempotent_if_latest = erasedConditional,
        .read_snapshot = erasedSnapshot,
        .read_point_alloc = erasedPoint,
        .latest_lsn = erasedLatest,
        .read_from_alloc = erasedRead,
        .read_range_alloc = erasedRange,
        .truncate_prefix = erasedTruncate,
        .materialize_pending = erasedMaterialize,
    };
    fn erasedDeinit(_: A, raw: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.deinit();
    }
    fn erasedAppend(raw: *anyopaque, ns: []const u8, t: u64, p: []const u8) !u64 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        return self.append(ns, t, p);
    }
    fn erasedIdempotent(raw: *anyopaque, ns: []const u8, t: u64, p: []const u8, id: []const u8) !u64 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        return self.appendIdempotent(ns, t, p, id);
    }
    fn erasedConditional(raw: *anyopaque, ns: []const u8, t: u64, p: []const u8, id: []const u8, latest: u64) !?u64 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        return self.appendIdempotentIfLatest(ns, t, p, id, latest);
    }
    fn erasedUnkeyedBatch(raw: *anyopaque, ns: []const u8, timestamp: u64, payloads: []const []const u8) !BatchResult {
        const self: *@This() = @ptrCast(@alignCast(raw));
        return self.appendBatch(ns, timestamp, payloads);
    }
    const catalog_vtable: WalStore.VTable = blk: {
        var value = vtable;
        value.catalog_fence = erasedCatalogFence;
        value.begin_catalog_update = erasedBeginCatalog;
        value.complete_catalog_update = erasedCompleteCatalog;
        value.append_prepared = erasedPrepared;
        break :blk value;
    };

    fn erasedCatalogFence(ptr: *anyopaque, a: A, ns: []const u8) !types.CatalogTransition {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return self.catalogFence(a, ns);
    }
    fn erasedBeginCatalog(ptr: *anyopaque, ns: []const u8, payload: []const u8, epoch: u64) !u64 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return self.beginCatalogUpdate(ns, payload, epoch);
    }
    fn erasedCompleteCatalog(ptr: *anyopaque, ns: []const u8, epoch: u64) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return self.completeCatalogUpdate(ns, epoch);
    }
    fn erasedPrepared(ptr: *anyopaque, ns: []const u8, timestamp: u64, payloads: []const []const u8, id: []const u8, fence: types.CatalogFence, documents: []const []const u8) !BatchResult {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return self.appendPreparedWithReadSet(ns, timestamp, payloads, id, fence, documents);
    }
    fn erasedConditionalBatch(ptr: *anyopaque, ns: []const u8, timestamp: u64, payloads: []const []const u8, id: []const u8, expected: u64) !BatchResult {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return self.appendBatchIdempotentIfLatest(ns, timestamp, payloads, id, expected);
    }
    fn erasedBatch(raw: *anyopaque, ns: []const u8, t: u64, payloads: []const []const u8, id: []const u8) !BatchResult {
        const self: *@This() = @ptrCast(@alignCast(raw));
        return self.appendBatchIdempotent(ns, t, payloads, id);
    }
    fn erasedLatest(raw: *anyopaque, ns: []const u8) !u64 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        return self.latestLsn(ns);
    }
    fn erasedMaterialize(raw: *anyopaque, ns: []const u8, cancellation: ?objectstore.CancellationToken) !bool {
        const self: *@This() = @ptrCast(@alignCast(raw));
        return self.materializePendingWithCancellation(ns, cancellation);
    }
    fn erasedTruncate(raw: *anyopaque, ns: []const u8, keep: u64) !u64 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        return self.truncatePrefix(ns, keep);
    }
    fn erasedSnapshot(raw: *anyopaque, ns: []const u8) !types.ReadSnapshot {
        const self: *@This() = @ptrCast(@alignCast(raw));
        return self.readSnapshot(ns);
    }
    fn erasedPoint(raw: *anyopaque, a: A, ns: []const u8, id: []const u8, range: types.ReadRange) !types.PointRead {
        const self: *@This() = @ptrCast(@alignCast(raw));
        return self.readPointAlloc(a, ns, id, range);
    }
    fn erasedRange(raw: *anyopaque, a: A, ns: []const u8, range: types.ReadRange) ![]types.Record {
        const self: *@This() = @ptrCast(@alignCast(raw));
        return self.readRangeAlloc(a, ns, range);
    }
    fn erasedRead(raw: *anyopaque, a: A, ns: []const u8, start: u64) ![]types.Record {
        const self: *@This() = @ptrCast(@alignCast(raw));
        const latest = try self.latestLsn(ns);
        return self.readRangeAlloc(a, ns, .{ .start_lsn = start, .end_lsn = latest, .max_records = std.math.maxInt(usize), .max_bytes = std.math.maxInt(usize) });
    }
};

const ManagedReadFixture = struct {
    memory: objectstore.MemoryClient,
    faults: objectstore.ScriptedFaultClient,
    wal: IndexedObjectStore,
    now_ns: u64 = std.time.ns_per_s,

    fn init(self: *@This(), a: A) !void {
        self.memory = objectstore.MemoryClient.init(a);
        errdefer self.memory.deinit();
        self.now_ns = std.time.ns_per_s;
        var client = self.memory.client();
        try client.makeBucket("db");
        self.faults = objectstore.ScriptedFaultClient.init(a, client);
        errdefer self.faults.deinit();
        self.wal = try IndexedObjectStore.init(a, self.faults.client(), "db", "managed");
        self.wal.managed_reads = true;
        self.wal.read_clock = .{ .ptr = self, .now_fn = clock };
    }
    fn deinit(self: *@This()) void {
        self.wal.deinit();
        self.faults.deinit();
        self.memory.deinit();
    }
    fn clock(raw: ?*const anyopaque) u64 {
        const self: *const @This() = @ptrCast(@alignCast(raw.?));
        return self.now_ns;
    }
    fn expire(raw: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.now_ns += 31 * std.time.ns_per_s;
    }
    fn rewind(raw: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.now_ns = 1;
    }
    fn headPut(_: *anyopaque, _: []const u8, key: []const u8, _: []const u8) bool {
        return std.mem.endsWith(u8, key, "/HEAD");
    }
    fn pageGet(_: *anyopaque, _: []const u8, key: []const u8) bool {
        return std.mem.indexOf(u8, key, "/pages/") != null;
    }
};

test "serverless multiprovider managed WAL rejects late HEADs and rollback without fetching expired pages" {
    const a = std.testing.allocator;
    var fixture: ManagedReadFixture = undefined;
    try fixture.init(a);
    defer fixture.deinit();
    _ = try fixture.wal.appendIdempotent("docs", 1, "alpha", "op");
    // A new raw reader learns the persisted policy only after its HEAD GET.
    // Its deadline must still start before that potentially stalled response.
    fixture.wal.managed_reads = false;
    fixture.memory.resetOperationCount();
    fixture.faults.next_get = .{ .complete_then_callback = .{ .ptr = &fixture, .run = ManagedReadFixture.expire } };
    try std.testing.expectError(error.WalSnapshotExpired, fixture.wal.readRangeAlloc(a, "docs", .{ .start_lsn = 1, .end_lsn = 1 }));
    try std.testing.expectEqual(@as(u64, 1), fixture.memory.operationCount());
    fixture.memory.resetOperationCount();
    fixture.faults.next_get = .{ .complete_then_callback = .{ .ptr = &fixture, .run = ManagedReadFixture.rewind } };
    try std.testing.expectError(error.WalSnapshotExpired, fixture.wal.readRangeAlloc(a, "docs", .{ .start_lsn = 1, .end_lsn = 1 }));
    try std.testing.expectEqual(@as(u64, 1), fixture.memory.operationCount());
}

test "serverless multiprovider managed WAL discards a late physical page response before another fetch" {
    const a = std.testing.allocator;
    var fixture: ManagedReadFixture = undefined;
    try fixture.init(a);
    defer fixture.deinit();
    const body: [2048]u8 = @splat('x');
    const payloads: [32][]const u8 = @splat(&body);
    _ = try fixture.wal.appendBatch("docs", 1, &payloads);
    fixture.memory.resetOperationCount();
    fixture.faults.get_filter = .{ .ptr = &fixture, .matches = ManagedReadFixture.pageGet };
    fixture.faults.next_get = .{ .complete_then_callback = .{ .ptr = &fixture, .run = ManagedReadFixture.expire } };
    try std.testing.expectError(error.WalSnapshotExpired, fixture.wal.readRangeAlloc(a, "docs", .{ .start_lsn = 1, .end_lsn = 32 }));
    try std.testing.expectEqual(@as(u64, 2), fixture.memory.operationCount());
}

test "serverless multiprovider managed WAL prevents expired uploads from publishing but retains a successful HEAD acknowledgement" {
    const a = std.testing.allocator;
    var fixture: ManagedReadFixture = undefined;
    try fixture.init(a);
    defer fixture.deinit();
    fixture.faults.next_put = .{ .commit_then_callback = .{ .ptr = &fixture, .run = ManagedReadFixture.expire } };
    try std.testing.expectError(error.WalSnapshotExpired, fixture.wal.appendIdempotent("docs", 1, "alpha", "op"));
    try std.testing.expectEqual(@as(u64, 0), try fixture.wal.latestLsn("docs"));
    fixture.faults.put_filter = .{ .ptr = &fixture, .matches = ManagedReadFixture.headPut };
    fixture.faults.next_put = .{ .commit_then_callback = .{ .ptr = &fixture, .run = ManagedReadFixture.expire } };
    try std.testing.expectEqual(@as(u64, 1), try fixture.wal.appendIdempotent("docs", 1, "alpha", "op"));
    try std.testing.expectEqual(@as(u64, 1), try fixture.wal.appendIdempotent("docs", 1, "alpha", "op"));
}

test "serverless multiprovider managed collection resumes one HEAD job and cannot finish or resurrect a different job" {
    const a = std.testing.allocator;
    var fixture: ManagedReadFixture = undefined;
    try fixture.init(a);
    defer fixture.deinit();
    _ = try fixture.wal.appendIdempotent("docs", 1, "alpha", "op");
    fixture.faults.put_filter = .{ .ptr = &fixture, .matches = ManagedReadFixture.headPut };
    fixture.faults.commitNextPutThenFail(error.InjectedCollectionAckLoss);
    try std.testing.expectError(error.InjectedCollectionAckLoss, fixture.wal.beginCollection("docs", @splat(1)));
    const active = (try fixture.wal.collectionStatus("docs", null)).?;
    try std.testing.expectEqual(@as(u64, 2), active.roots.retired_before);
    const same = try fixture.wal.beginCollection("docs", @splat(1));
    try std.testing.expect(tree.Ref.eql(same.records.?, active.roots.records.?));
    try std.testing.expectError(error.CollectionBusy, fixture.wal.beginCollection("docs", @splat(2)));
    try std.testing.expect(!try fixture.wal.finishCollection("docs", @splat(2), active.roots.retired_before, null));
    fixture.faults.put_filter = .{ .ptr = &fixture, .matches = ManagedReadFixture.headPut };
    fixture.faults.commitNextPutThenFail(error.InjectedCollectionAckLoss);
    try std.testing.expectError(error.InjectedCollectionAckLoss, fixture.wal.finishCollection("docs", @splat(1), active.roots.retired_before, null));
    try std.testing.expect(try fixture.wal.collectionStatus("docs", null) == null);
    try std.testing.expect(!try fixture.wal.finishCollection("docs", @splat(1), active.roots.retired_before, null));
    const second = try fixture.wal.beginCollection("docs", @splat(2));
    try std.testing.expectError(error.CollectionBusy, fixture.wal.beginCollection("docs", @splat(1)));
    try std.testing.expectError(error.CollectionSuperseded, fixture.wal.traceCollectionPage(a, "docs", @splat(1), same.retired_before, same.records.?, null));
    try std.testing.expect(try fixture.wal.finishCollection("docs", @splat(2), second.retired_before, null));
    const reused = try fixture.wal.beginCollection("docs", @splat(1));
    try std.testing.expect(reused.retired_before > same.retired_before);
    try std.testing.expect(!try fixture.wal.finishCollection("docs", @splat(1), same.retired_before, null));
    try std.testing.expectError(error.CollectionSuperseded, fixture.wal.traceCollectionPage(a, "docs", @splat(1), same.retired_before, same.records.?, null));
    try std.testing.expectEqual(@as(u64, 1), try fixture.wal.appendIdempotent("docs", 1, "alpha", "op"));
}

test "serverless indexed WAL serves a validated bounded last record without page reads" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("db");
    var wal = try IndexedObjectStore.init(a, client, "db", "tail");
    defer wal.deinit();
    wal.inline_tail_enabled = true;
    _ = try wal.appendIdempotent("docs", 10, "first", "op-1");
    _ = try wal.appendIdempotent("docs", 20, "second", "op-2");
    memory.resetOperationCount();
    const records = try wal.readRangeAlloc(a, "docs", .{ .start_lsn = 2, .end_lsn = 2 });
    defer types.freeRecords(a, records);
    try std.testing.expectEqual(@as(u64, 1), memory.operationCount());
    try std.testing.expectEqualStrings("second", records[0].payload);
    try std.testing.expectEqualStrings("op-2", records[0].operation_id.?);
    try std.testing.expectEqual(@as(u64, 20), records[0].timestamp_ns);
    try std.testing.expectError(error.WalReadBudgetExceeded, wal.readRangeAlloc(a, "docs", .{ .start_lsn = 2, .end_lsn = 2, .max_bytes = 1 }));
    try std.testing.expectError(error.WalReadBudgetExceeded, wal.readRangeAlloc(a, "docs", .{ .start_lsn = 2, .end_lsn = 2, .max_records = 0 }));
    const large: [2048]u8 = @splat('x');
    _ = try wal.append("docs", 30, &large);
    memory.resetOperationCount();
    const fallback = try wal.readRangeAlloc(a, "docs", .{ .start_lsn = 3, .end_lsn = 3 });
    defer types.freeRecords(a, fallback);
    try std.testing.expect(memory.operationCount() > 1);
    try std.testing.expectEqualStrings(&large, fallback[0].payload);
    _ = try wal.append("docs", 40, "small again");
    var ctx = try IndexedObjectStore.Context.init(&wal, "docs", null);
    defer ctx.deinit();
    var snapshot = try ctx.readHead();
    defer snapshot.deinit(a);
    try std.testing.expectEqual(@as(u32, 3), snapshot.value.format);
    snapshot.value.inline_tail.?.bytes[0] ^= 1;
    const bytes = try std.json.Stringify.valueAlloc(a, snapshot.value, .{ .emit_null_optional_fields = false });
    defer a.free(bytes);
    try std.testing.expect(bytes.len <= 4096);
    const key = try std.fmt.allocPrint(a, "{s}/HEAD", .{ctx.root});
    defer a.free(key);
    var receipt = try client.putObject("db", key, bytes, .{});
    defer receipt.deinit(a);
    try std.testing.expectError(error.InvalidWal, wal.latestLsn("docs"));
}

test "serverless indexed WAL inline tail read allocation failures release ownership" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("db");
    var wal = try IndexedObjectStore.init(a, client, "db", "tail-allocation");
    defer wal.deinit();
    wal.inline_tail_enabled = true;
    _ = try wal.appendIdempotent("docs", 1, "body", "op");
    const Check = struct {
        fn run(alloc: A, storage: objectstore.Client) !void {
            var reader = try IndexedObjectStore.init(alloc, storage, "db", "tail-allocation");
            defer reader.deinit();
            const result = try reader.readRangeAlloc(alloc, "docs", .{ .start_lsn = 1, .end_lsn = 1 });
            defer types.freeRecords(alloc, result);
            try std.testing.expectEqualStrings("body", result[0].payload);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Check.run, .{client});
}

test "serverless indexed WAL survives reopen, retains idempotency and never resets LSN on truncation" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("test");
    var first = try IndexedObjectStore.init(a, client, "test", "scope");
    defer first.deinit();
    try std.testing.expectEqual(@as(u64, 1), try first.appendIdempotent("docs", 10, "hello", "op-1"));
    try std.testing.expectEqual(@as(u64, 2), try first.append("docs", 20, "world"));
    var second = try IndexedObjectStore.init(a, client, "test", "scope");
    defer second.deinit();
    try std.testing.expectEqual(@as(u64, 2), try second.latestLsn("docs"));
    try std.testing.expectEqual(@as(u64, 1), try second.appendIdempotent("docs", 10, "hello", "op-1"));
    try std.testing.expectError(error.WalIdempotencyConflict, second.appendIdempotent("docs", 10, "other", "op-1"));
    try std.testing.expectEqual(@as(?u64, null), try second.appendIdempotentIfLatest("docs", 30, "later", "op-3", 1));
    const records = try second.readRangeAlloc(a, "docs", .{ .start_lsn = 2, .end_lsn = 2 });
    defer types.freeRecords(a, records);
    try std.testing.expectEqualStrings("world", records[0].payload);
    try std.testing.expectError(error.WalReadBudgetExceeded, second.readRangeAlloc(a, "docs", .{ .start_lsn = 1, .end_lsn = 2, .max_records = 1 }));
    try std.testing.expectError(error.WalReadBudgetExceeded, second.readRangeAlloc(a, "docs", .{ .start_lsn = 1, .end_lsn = 2, .max_bytes = 1 }));
    try std.testing.expectError(error.WalVisibilityUnavailable, second.readRangeAlloc(a, "docs", .{ .start_lsn = 1, .end_lsn = 3 }));
    try std.testing.expectEqual(@as(u64, 2), try second.truncatePrefix("docs", 100));
    try std.testing.expectEqual(@as(u64, 2), try second.latestLsn("docs"));
    try std.testing.expectError(error.WalSnapshotExpired, second.readRangeAlloc(a, "docs", .{ .start_lsn = 1, .end_lsn = 2 }));
    try std.testing.expectEqual(@as(u64, 1), try second.appendIdempotent("docs", 10, "hello", "op-1"));
    try std.testing.expectEqual(@as(u64, 3), try second.append("docs", 30, "later"));
    try std.testing.expectEqual(@as(u64, 0), try second.latestLsn("other-table"));
}

test "serverless indexed WAL replays large packed payloads after reopen" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("test");
    var writer = try IndexedObjectStore.init(a, client, "test", "packed-payload");
    defer writer.deinit();
    writer.packed_pages_enabled = true;
    const payload = try a.alloc(u8, 512 * 1024 + 1);
    defer a.free(payload);
    for (payload, 0..) |*byte, index| byte.* = @intCast(index % 251);
    try std.testing.expectEqual(@as(u64, 1), try writer.appendIdempotent("docs", 10, payload, "large"));

    var reader = try IndexedObjectStore.init(a, client, "test", "packed-payload");
    defer reader.deinit();
    const records = try reader.readRangeAlloc(a, "docs", .{ .start_lsn = 1, .end_lsn = 1 });
    defer types.freeRecords(a, records);
    try std.testing.expectEqual(@as(usize, 1), records.len);
    try std.testing.expectEqualSlices(u8, payload, records[0].payload);
    try std.testing.expectEqual(@as(u64, 1), try reader.appendIdempotent("docs", 10, payload, "large"));
}

test "serverless indexed WAL compaction preserves receipts and collection barriers are retryable" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("db");
    var wal = try IndexedObjectStore.init(a, client, "db", "prefix");
    defer wal.deinit();
    for (0..10) |i| {
        var id: [20]u8 = undefined;
        _ = try wal.appendIdempotent("table", 0, "body", try std.fmt.bufPrint(&id, "op-{d}", .{i}));
    }
    _ = try wal.truncatePrefix("table", 9);
    try std.testing.expect(try wal.compactPrefixStep("table", 3));
    try std.testing.expect(try wal.compactPrefixStep("table", 3));
    try std.testing.expect(!try wal.compactPrefixStep("table", 3));
    const snapshot = try wal.beginCollection("table", @splat(1));
    try std.testing.expectEqual(@as(u64, 2), snapshot.records.?.records);
    try std.testing.expectEqual(@as(u64, 10), snapshot.operations.?.records);
    const same = try wal.beginCollection("table", @splat(1));
    try std.testing.expectEqual(snapshot.retired_before, same.retired_before);
    try std.testing.expectEqual(@as(u64, 1), try wal.appendIdempotent("table", 0, "body", "op-0"));
    try std.testing.expectEqual(@as(u64, 11), try wal.append("table", 0, "next"));
    const next = try wal.beginCollection("table", @splat(2));
    try std.testing.expect(next.retired_before > same.retired_before);
    var page = try wal.tracePage(a, "table", next.records.?);
    defer page.deinit(a);
    _ = try wal.truncatePrefix("table", 100);
    try std.testing.expect(!try wal.compactPrefixStep("table", 256));
    try std.testing.expectEqual(@as(u64, 12), try wal.append("table", 0, "after-empty"));
}

test "serverless grouped WAL preserves independent receipts and rejects an entire conflicting group" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("test");
    var wal = try IndexedObjectStore.init(a, client, "test", "scope");
    defer wal.deinit();
    const groups = [_]IndexedObjectStore.Group{
        .{ .id = "z", .timestamp = 1, .payloads = &.{ "first", "second" } },
        .{ .id = "b", .timestamp = 2, .payloads = &.{"third"} },
        .{ .id = "z", .timestamp = 1, .payloads = &.{ "first", "second" } },
    };
    const results = try wal.appendGroupsIdempotent("docs", &groups);
    defer a.free(results);
    try std.testing.expectEqual(@as(u64, 2), results[0].end_lsn);
    try std.testing.expectEqual(@as(u64, 3), results[1].end_lsn);
    try std.testing.expectEqual(results[0], results[2]);
    wal.max_new_lsn = 0;
    const replay = try wal.appendGroupsIdempotent("docs", &groups);
    defer a.free(replay);
    try std.testing.expectEqualSlices(IndexedObjectStore.BatchResult, results, replay);
    wal.max_new_lsn = null;
    try std.testing.expectError(error.WalIdempotencyConflict, wal.appendGroupsIdempotent("docs", &.{
        .{ .id = "new", .timestamp = 3, .payloads = &.{"invisible"} },
        .{ .id = "b", .timestamp = 2, .payloads = &.{"conflict"} },
    }));
    try std.testing.expectEqual(@as(u64, 3), try wal.latestLsn("docs"));
    const next = try wal.appendBatchIdempotent("docs", 3, &.{"invisible"}, "new");
    try std.testing.expectEqual(@as(u64, 4), next.end_lsn);
}

test "serverless indexed WAL document projection is atomic bounded and pruned with record retention" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("db");
    var wal = try IndexedObjectStore.init(a, client, "db", "point");
    defer wal.deinit();
    const mutation_codec = @import("../api/codec.zig");
    const first = try mutation_codec.encodeMutationAlloc(a, .{ .kind = .upsert, .doc_id = "one", .body = "first" });
    defer a.free(first);
    _ = try wal.append("docs", 0, first);
    wal.document_index_enabled = true;
    wal.read_state_enabled = true;
    const payload = try mutation_codec.encodeMutationAlloc(a, .{ .kind = .upsert, .doc_id = "one", .body = "latest" });
    defer a.free(payload);
    const batch: [256][]const u8 = @splat(payload);
    _ = try wal.appendBatchIdempotent("docs", 0, &batch, "batch");
    var legacy = try wal.readPointAlloc(a, "docs", "one", .{ .start_lsn = 1, .end_lsn = 257 });
    try std.testing.expect(!legacy.indexed);
    memory.resetOperationCount();
    const point = try wal.readPointAlloc(a, "docs", "one", .{ .start_lsn = 2, .end_lsn = 257, .max_records = 1 });
    defer {
        a.free(point.record.?.payload);
        if (point.record.?.operation_id) |id| a.free(id);
    }
    try std.testing.expect(point.indexed);
    try std.testing.expectEqual(@as(u64, 257), point.record.?.lsn);
    try std.testing.expectEqual(@as(u64, 2), memory.operationCount());
    try std.testing.expectEqualStrings(payload, point.record.?.payload);
    const missing = try wal.readPointAlloc(a, "docs", "absent", .{ .start_lsn = 2, .end_lsn = 257 });
    try std.testing.expect(missing.indexed);
    try std.testing.expectEqual(null, missing.record);
    legacy = try wal.readPointAlloc(a, "docs", "one", .{ .start_lsn = 2, .end_lsn = 256 });
    try std.testing.expect(!legacy.indexed);
    const previous = try wal.readSnapshot("docs");
    const deleted = try mutation_codec.encodeMutationAlloc(a, .{ .kind = .delete, .doc_id = "one" });
    defer a.free(deleted);
    _ = try wal.append("docs", 1, deleted);
    const current = try wal.readSnapshot("docs");
    try std.testing.expectEqual(previous.identity, current.parent_identity.?);
    try std.testing.expectEqual(previous.latest_lsn, current.parent_lsn);
    const tombstone = try wal.readPointAlloc(a, "docs", "one", .{ .start_lsn = 2, .end_lsn = 258 });
    defer a.free(tombstone.record.?.payload);
    try std.testing.expectEqualStrings(deleted, tombstone.record.?.payload);
    _ = try wal.truncatePrefix("docs", 259);
    while (try wal.compactPrefixStep("docs", 64)) {}
    const collected = try wal.beginCollection("docs", @splat(1));
    try std.testing.expectEqual(null, collected.documents);
    try std.testing.expectError(error.WalSnapshotExpired, wal.readPointAlloc(a, "docs", "one", .{ .start_lsn = 2, .end_lsn = 258 }));
    // Idempotency receipts survive projection pruning.
    try std.testing.expectEqual(@as(u64, 257), (try wal.appendBatchIdempotent("docs", 0, &batch, "batch")).end_lsn);
}

test "serverless indexed WAL document projection keeps large records indirect and byte bounds pruning" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("db");
    var wal = try IndexedObjectStore.init(a, client, "db", "point-large");
    defer wal.deinit();
    wal.document_index_enabled = true;
    const body = try a.alloc(u8, 256 * 1024);
    defer a.free(body);
    @memset(body, 'x');
    const payload = try @import("../api/codec.zig").encodeMutationAlloc(a, .{ .kind = .upsert, .doc_id = "one", .body = body });
    defer a.free(payload);
    const batch: [12][]const u8 = @splat(payload);
    _ = try wal.appendBatchIdempotent("docs", 0, &batch, "large-batch");
    memory.resetOperationCount();
    const point = try wal.readPointAlloc(a, "docs", "one", .{ .start_lsn = 1, .end_lsn = 12 });
    defer a.free(point.record.?.payload);
    try std.testing.expectEqualStrings(payload, point.record.?.payload);
    try std.testing.expect(memory.operationCount() > 2 and memory.operationCount() < 7);
    const before = try wal.beginCollection("docs", @splat(1));
    try std.testing.expect(before.documents != null and before.operations != null and before.records != null);
    _ = try wal.truncatePrefix("docs", 13);
    try std.testing.expect(try wal.compactPrefixStep("docs", 256));
    try std.testing.expect(!try wal.compactPrefixStep("docs", 256));
    const after = try wal.beginCollection("docs", @splat(2));
    try std.testing.expectEqual(null, after.documents);
    try std.testing.expectEqual(@as(u64, 12), (try wal.appendBatchIdempotent("docs", 0, &batch, "large-batch")).end_lsn);
}

test "serverless indexed WAL document projection rejects an authenticated row for a different identity" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("db");
    var wal = try IndexedObjectStore.init(a, client, "db", "point-forged");
    defer wal.deinit();
    wal.document_index_enabled = true;
    const payload = try @import("../api/codec.zig").encodeMutationAlloc(a, .{ .kind = .upsert, .doc_id = "other", .body = "foreign" });
    defer a.free(payload);
    _ = try wal.append("docs", 0, payload);
    var ctx = try IndexedObjectStore.Context.init(&wal, "docs", null);
    defer ctx.deinit();
    var head = try ctx.readHead();
    defer head.deinit(a);
    ctx.setEpoch(head.value.write_epoch);
    const encoded = try codec.encodeRecordAlloc(a, 1, 0, payload);
    defer a.free(encoded);
    const value = try a.alloc(u8, 8 + encoded.len);
    defer a.free(value);
    std.mem.writeInt(u64, value[0..8], 1, .big);
    @memcpy(value[8..], encoded);
    var changed = head.value;
    changed.document_index.?.root = try tree.apply(a, ctx.store(), changed.document_index.?.root, &.{ .{ .key = "one", .value = value }, .{ .key = "other", .value = null } });
    try ctx.writeHead(changed, head.revision);
    try std.testing.expectError(error.InvalidWal, wal.readPointAlloc(a, "docs", "one", .{ .start_lsn = 1, .end_lsn = 1 }));
    var current = try ctx.readHead();
    defer current.deinit(a);
    var absent = current.value;
    absent.document_index.?.root = null;
    try ctx.writeHead(absent, current.revision);
    try std.testing.expectError(error.InvalidWal, wal.readPointAlloc(a, "docs", "missing", .{ .start_lsn = 1, .end_lsn = 1 }));
}

test "serverless multiprovider unkeyed WAL batching shares publication without fabricating receipts" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("db");
    var scalar = try IndexedObjectStore.init(a, client, "db", "scalar");
    defer scalar.deinit();
    var batched = try IndexedObjectStore.init(a, client, "db", "batched");
    defer batched.deinit();
    const payloads: [32][]const u8 = @splat("body");
    memory.resetOperationCount();
    for (payloads) |payload| _ = try scalar.append("docs", 1, payload);
    const scalar_operations = memory.operationCount();
    memory.resetOperationCount();
    var wal = batched.walStore();
    const result = try wal.appendBatch("docs", 1, &payloads);
    const batch_operations = memory.operationCount();
    try std.testing.expectEqual(@as(u64, 1), result.start_lsn);
    try std.testing.expectEqual(@as(u64, 32), result.end_lsn);
    try std.testing.expect(batch_operations * 4 < scalar_operations);
    var context = try IndexedObjectStore.Context.init(&batched, "docs", null);
    defer context.deinit();
    var head = try context.readHead();
    defer head.deinit(a);
    try std.testing.expect(head.value.operations == null);
    const records = try wal.readRangeAlloc("docs", .{ .start_lsn = 1, .end_lsn = 32 });
    defer types.freeRecords(a, records);
    try std.testing.expectEqual(@as(usize, 32), records.len);
    for (records, 1..) |record, lsn| {
        try std.testing.expectEqual(@as(u64, @intCast(lsn)), record.lsn);
        try std.testing.expectEqualStrings("body", record.payload);
    }
    std.debug.print("unkeyed WAL batching: records=32 scalar_operations={d} batch_operations={d}\n", .{ scalar_operations, batch_operations });
}

test "serverless multiprovider unkeyed WAL batch preserves the committed outcome after a lost acknowledgement" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var backing = memory.client();
    try backing.makeBucket("db");
    var faults = objectstore.ScriptedFaultClient.init(a, backing);
    defer faults.deinit();
    var store = try IndexedObjectStore.init(a, faults.client(), "db", "lost");
    defer store.deinit();
    var marker: u8 = 0;
    faults.put_filter = .{ .ptr = &marker, .matches = struct {
        fn matches(_: *anyopaque, _: []const u8, key: []const u8, _: []const u8) bool {
            return std.mem.endsWith(u8, key, "/HEAD");
        }
    }.matches };
    faults.commitNextPutThenFail(error.InjectedAckLoss);
    try std.testing.expectError(error.InjectedAckLoss, store.appendBatch("docs", 1, &.{ "one", "two" }));
    var reopened = try IndexedObjectStore.init(a, backing, "db", "lost");
    defer reopened.deinit();
    try std.testing.expectEqual(@as(u64, 2), try reopened.latestLsn("docs"));
    const rows = try reopened.readRangeAlloc(a, "docs", .{ .start_lsn = 1, .end_lsn = 2 });
    defer types.freeRecords(a, rows);
    try std.testing.expectEqualStrings("one", rows[0].payload);
    try std.testing.expectEqualStrings("two", rows[1].payload);
    const another = try reopened.appendBatch("docs", 1, &.{ "one", "two" });
    try std.testing.expectEqual(@as(u64, 3), another.start_lsn);
    try std.testing.expectEqual(@as(u64, 4), another.end_lsn);
}

test "serverless indexed WAL packed forest allocation failures preserve request allocator lifetimes" {
    const Probe = struct {
        fn run(a: A) !void {
            var memory = objectstore.MemoryClient.init(std.testing.allocator);
            defer memory.deinit();
            var seed = try IndexedObjectStore.init(std.testing.allocator, memory.client(), "db", "allocation");
            defer seed.deinit();
            seed.packed_pages_enabled = true;
            _ = try seed.appendIdempotent("docs", 1, "before", "first");
            var reopened = try IndexedObjectStore.init(a, memory.client(), "db", "allocation");
            defer reopened.deinit();
            const result = try reopened.appendBatchIdempotent("docs", 2, &.{ "one", "two", "three" }, "batch");
            try std.testing.expectEqual(@as(u64, 2), result.start_lsn);
            try std.testing.expectEqual(@as(u64, 4), result.end_lsn);
            const rows = try reopened.readRangeAlloc(a, "docs", .{ .start_lsn = 1, .end_lsn = 4 });
            defer types.freeRecords(a, rows);
            try std.testing.expectEqualStrings("before", rows[0].payload);
            try std.testing.expectEqualStrings("three", rows[3].payload);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Probe.run, .{});
}

test "serverless indexed WAL packed scans preserve native batched page reads" {
    const Batch = struct {
        fn getMany(raw: *anyopaque, a: A, bucket: []const u8, items: []const objectstore.GetObjectRequest) ![]?objectstore.types.GetResult {
            const memory: *objectstore.MemoryClient = @ptrCast(@alignCast(raw));
            var client = memory.client();
            client.allocator = a;
            return client.getObjects(bucket, items);
        }
    };
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    var table = client.vtable.*;
    table.get_objects = Batch.getMany;
    client.vtable = &table;
    var wal = try IndexedObjectStore.init(a, client, "db", "batched");
    defer wal.deinit();
    wal.packed_pages_enabled = true;
    const body: [1152]u8 = @splat('a');
    const payloads: [64][]const u8 = @splat(&body);
    _ = try wal.appendBatchIdempotent("docs", 1, &payloads, "batch");
    const rows = try wal.readRangeAlloc(a, "docs", .{ .start_lsn = 1, .end_lsn = 64 });
    defer types.freeRecords(a, rows);
    try std.testing.expectEqual(@as(usize, 64), rows.len);
    for (rows) |row| try std.testing.expectEqualSlices(u8, &body, row.payload);
}

test "serverless indexed WAL deferred tail commits one HEAD and folds bounded records with receipts" {
    const a = std.testing.allocator;
    var fixture: ManagedReadFixture = undefined;
    try fixture.init(a);
    defer fixture.deinit();
    const wal = &fixture.wal;
    wal.deferred_indexes_enabled = true;
    wal.packed_pages_enabled = true;
    fixture.memory.resetOperationCount();
    try std.testing.expectEqual(@as(u64, 1), try wal.appendIdempotent("docs", 10, "one", "op-1"));
    // One authority GET and one CAS; there are no private page uploads yet.
    try std.testing.expectEqual(@as(u64, 2), fixture.memory.operationCount());
    var ctx = try IndexedObjectStore.Context.init(wal, "docs", null);
    defer ctx.deinit();
    {
        var head = try ctx.readHead();
        defer head.deinit(a);
        try std.testing.expectEqual(@as(u32, 6), head.value.format);
        try std.testing.expectEqual(@as(usize, 1), head.value.deferred_tail.?.count());
        try std.testing.expect(head.value.records == null);
        try std.testing.expect(head.value.operations == null);
    }
    // Persisted mode survives disable/reopen and duplicate receipts avoid I/O.
    wal.deferred_indexes_enabled = false;
    try std.testing.expectEqual(@as(u64, 1), try wal.appendIdempotent("docs", 10, "one", "op-1"));
    try std.testing.expectError(error.WalIdempotencyConflict, wal.appendIdempotent("docs", 10, "other", "op-1"));
    try std.testing.expectEqual(@as(?u64, null), try wal.appendIdempotentIfLatest("docs", 10, "other", "op-2", 0));
    _ = try wal.appendBatchIdempotent("docs", 20, &.{ "two", "three" }, "batch");
    const pending = try wal.readRangeAlloc(a, "docs", .{ .start_lsn = 2, .end_lsn = 3 });
    defer types.freeRecords(a, pending);
    try std.testing.expectEqualStrings("two", pending[0].payload);
    try std.testing.expectEqualStrings("three", pending[1].payload);
    try std.testing.expectError(error.WalReadBudgetExceeded, wal.readRangeAlloc(a, "docs", .{ .start_lsn = 1, .end_lsn = 3, .max_bytes = 1 }));
    try std.testing.expect(try wal.materializePending("docs"));
    try std.testing.expect(!try wal.materializePending("docs"));
    for (0..10) |i| _ = try wal.append("docs", i, "next");
    const all = try wal.readRangeAlloc(a, "docs", .{ .start_lsn = 1, .end_lsn = 13 });
    defer types.freeRecords(a, all);
    try std.testing.expectEqual(@as(usize, 13), all.len);
    try std.testing.expectEqual(@as(u64, 1), try wal.appendIdempotent("docs", 10, "one", "op-1"));
    // The collection barrier folds in the old epoch before capturing roots.
    const id: [16]u8 = @splat(42);
    const roots = try wal.beginCollection("docs", id);
    try std.testing.expect(roots.records != null and roots.operations != null);
    _ = try wal.truncatePrefix("docs", 14);
    while (try wal.compactPrefixStep("docs", 256)) {}
    try std.testing.expectEqual(@as(u64, 3), (try wal.appendBatchIdempotent("docs", 20, &.{ "two", "three" }, "batch")).end_lsn);
    try std.testing.expectEqual(@as(u64, 14), try wal.append("docs", 0, "after"));
}

test "serverless indexed WAL deferred point projection overlays updates deletes and captured ranges" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("db");
    var wal = try IndexedObjectStore.init(a, client, "db", "deferred-point");
    defer wal.deinit();
    wal.document_index_enabled = true;
    wal.deferred_indexes_enabled = true;
    const api = @import("../api/codec.zig");
    const first = try api.encodeMutationAlloc(a, .{ .kind = .upsert, .doc_id = "a", .body = "old" });
    defer a.free(first);
    _ = try wal.append("docs", 1, first);
    _ = try wal.materializePending("docs");
    const deleted = try api.encodeMutationAlloc(a, .{ .kind = .delete, .doc_id = "a", .body = null });
    defer a.free(deleted);
    _ = try wal.append("docs", 2, deleted);
    const point = try wal.readPointAlloc(a, "docs", "a", .{ .start_lsn = 1, .end_lsn = 2 });
    defer if (point.record) |record| {
        a.free(record.payload);
        if (record.operation_id) |id| a.free(id);
    };
    try std.testing.expect(point.indexed);
    try std.testing.expectEqualStrings(deleted, point.record.?.payload);
    const older = try wal.readRangeAlloc(a, "docs", .{ .start_lsn = 1, .end_lsn = 1 });
    defer types.freeRecords(a, older);
    try std.testing.expectEqualStrings(first, older[0].payload);
    try std.testing.expect(!(try wal.readPointAlloc(a, "docs", "a", .{ .start_lsn = 1, .end_lsn = 1 })).indexed);
}

test "serverless indexed WAL deferred ambiguous HEAD ack preserves grouped receipt and cancellation" {
    const a = std.testing.allocator;
    var fixture: ManagedReadFixture = undefined;
    try fixture.init(a);
    defer fixture.deinit();
    fixture.wal.deferred_indexes_enabled = true;
    fixture.faults.commitNextPutThenFail(error.InjectedAckLoss);
    try std.testing.expectError(error.InjectedAckLoss, fixture.wal.appendBatchIdempotent("docs", 1, &.{ "one", "two" }, "batch"));
    const replay = try fixture.wal.appendBatchIdempotent("docs", 1, &.{ "one", "two" }, "batch");
    try std.testing.expectEqual(@as(u64, 1), replay.start_lsn);
    try std.testing.expectEqual(@as(u64, 2), replay.end_lsn);
    var cancelled = true;
    const token = objectstore.CancellationToken{ .ptr = &cancelled, .is_cancelled_fn = struct {
        fn isCancelled(raw: *const anyopaque) bool {
            return @as(*const bool, @ptrCast(@alignCast(raw))).*;
        }
    }.isCancelled };
    try std.testing.expectError(error.Canceled, fixture.wal.materializePendingWithCancellation("docs", token));
    cancelled = false;
    try std.testing.expect(try fixture.wal.materializePendingWithCancellation("docs", token));
    try std.testing.expectEqual(replay, try fixture.wal.appendBatchIdempotent("docs", 1, &.{ "one", "two" }, "batch"));
}

test "serverless indexed WAL deferred allocation failures preserve append fold and owned reads" {
    const Probe = struct {
        fn run(a: A) !void {
            var memory = objectstore.MemoryClient.init(std.testing.allocator);
            defer memory.deinit();
            var seed = try IndexedObjectStore.init(std.testing.allocator, memory.client(), "db", "deferred-allocation");
            defer seed.deinit();
            seed.deferred_indexes_enabled = true;
            seed.packed_pages_enabled = true;
            _ = try seed.appendIdempotent("docs", 1, "before", "first");
            var reopened = try IndexedObjectStore.init(a, memory.client(), "db", "deferred-allocation");
            defer reopened.deinit();
            _ = try reopened.appendBatchIdempotent("docs", 2, &.{ "one", "two", "three" }, "batch");
            const rows = try reopened.readRangeAlloc(a, "docs", .{ .start_lsn = 1, .end_lsn = 4 });
            defer types.freeRecords(a, rows);
            try std.testing.expectEqualStrings("before", rows[0].payload);
            try std.testing.expectEqualStrings("three", rows[3].payload);
            _ = try reopened.materializePending("docs");
            try std.testing.expectEqual(@as(u64, 1), try reopened.appendIdempotent("docs", 1, "before", "first"));
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Probe.run, .{});
}

test "serverless indexed WAL deferred fold retries CAS and preserves pending receipts after failed upload" {
    const a = std.testing.allocator;
    var fixture: ManagedReadFixture = undefined;
    try fixture.init(a);
    defer fixture.deinit();
    fixture.wal.deferred_indexes_enabled = true;
    fixture.wal.packed_pages_enabled = true;
    _ = try fixture.wal.appendIdempotent("docs", 1, "one", "first");
    fixture.faults.failNextPutBefore(error.InjectedUploadFailure);
    try std.testing.expectError(error.InjectedUploadFailure, fixture.wal.materializePending("docs"));
    try std.testing.expectEqual(@as(u64, 1), try fixture.wal.appendIdempotent("docs", 1, "one", "first"));
    fixture.faults.put_filter = .{ .ptr = &fixture, .matches = ManagedReadFixture.headPut };
    fixture.faults.failNextPutBefore(error.PreconditionFailed);
    try std.testing.expect(try fixture.wal.materializePending("docs"));
    try std.testing.expectEqual(@as(u64, 1), try fixture.wal.appendIdempotent("docs", 1, "one", "first"));
    _ = try fixture.wal.appendIdempotent("docs", 2, "two", "second");
    fixture.faults.put_filter = .{ .ptr = &fixture, .matches = ManagedReadFixture.headPut };
    fixture.faults.commitNextPutThenFail(error.InjectedAckLoss);
    try std.testing.expectError(error.InjectedAckLoss, fixture.wal.materializePending("docs"));
    try std.testing.expect(!try fixture.wal.materializePending("docs"));
    try std.testing.expectEqual(@as(u64, 2), try fixture.wal.appendIdempotent("docs", 2, "two", "second"));
}

test "serverless indexed WAL reopens format 2 and rejects format 1" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var wal = try IndexedObjectStore.init(a, memory.client(), "db", "formats");
    defer wal.deinit();
    var ctx = try IndexedObjectStore.Context.init(&wal, "docs", null);
    defer ctx.deinit();
    const key = try std.fmt.allocPrint(a, "{s}/HEAD", .{ctx.root});
    defer a.free(key);
    var client = memory.client();
    var written = try client.putObject("db", key, "{\"format\":2}", .{});
    written.deinit(a);
    try std.testing.expectEqual(@as(u64, 0), try wal.latestLsn("docs"));
    written = try client.putObject("db", key, "{\"format\":1}", .{});
    written.deinit(a);
    try std.testing.expectError(error.InvalidWal, wal.latestLsn("docs"));
    written = try client.putObject("db", key, "{\"format\":2,\"latest_lsn\":18446744073709551615}", .{});
    written.deinit(a);
    try std.testing.expectError(error.InvalidWal, wal.latestLsn("docs"));
}

test "serverless indexed WAL deferred HEAD rejects invalid delta bounds and mismatched record intervals" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var wal = try IndexedObjectStore.init(a, memory.client(), "db", "invalid-deferred");
    defer wal.deinit();
    wal.deferred_indexes_enabled = true;
    _ = try wal.append("docs", 1, "one");
    var ctx = try IndexedObjectStore.Context.init(&wal, "docs", null);
    defer ctx.deinit();
    var head = try ctx.readHead();
    defer head.deinit(a);
    const original = head.value;
    const key = try std.fmt.allocPrint(a, "{s}/HEAD", .{ctx.root});
    defer a.free(key);
    for (0..5) |case| {
        var invalid = original;
        switch (case) {
            0 => invalid.deferred_tail.?.bytes[0] = 9,
            1 => invalid.latest_lsn = 2,
            2 => invalid.deferred_tail.?.len = 2,
            3 => invalid.deferred_indexes = null,
            4 => invalid.physical_first_lsn = 3,
            else => unreachable,
        }
        const bytes = try std.json.Stringify.valueAlloc(a, invalid, .{ .emit_null_optional_fields = false });
        defer a.free(bytes);
        var result = try wal.client.putObject("db", key, bytes, .{});
        defer result.deinit(a);
        if (wal.latestLsn("docs")) |_| return error.ExpectedInvalidWal else |_| {}
    }
}

test "serverless indexed WAL deferred projection validates before acceptance and activates after an opaque tail" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var wal = try IndexedObjectStore.init(a, memory.client(), "db", "deferred-projection-activation");
    defer wal.deinit();
    wal.deferred_indexes_enabled = true;
    wal.document_index_enabled = true;
    try std.testing.expectError(error.InvalidMutationPayload, wal.append("docs", 1, "opaque"));
    try std.testing.expectEqual(@as(u64, 0), try wal.latestLsn("docs"));
    wal.document_index_enabled = false;
    _ = try wal.append("docs", 1, "opaque");
    wal.document_index_enabled = true;
    const encoded = try @import("../api/codec.zig").encodeMutationAlloc(a, .{ .kind = .upsert, .doc_id = "a", .body = "new" });
    defer a.free(encoded);
    _ = try wal.append("docs", 2, encoded);
    try std.testing.expect(try wal.materializePending("docs"));
    const point = try wal.readPointAlloc(a, "docs", "a", .{ .start_lsn = 2, .end_lsn = 2 });
    defer if (point.record) |record| {
        a.free(record.payload);
        if (record.operation_id) |id| a.free(id);
    };
    try std.testing.expect(point.indexed);
    try std.testing.expectEqualStrings(encoded, point.record.?.payload);
    const rows = try wal.readRangeAlloc(a, "docs", .{ .start_lsn = 1, .end_lsn = 2 });
    defer types.freeRecords(a, rows);
    try std.testing.expectEqualStrings("opaque", rows[0].payload);
    wal.document_index_enabled = false;
    _ = try wal.append("background", 1, "opaque");
    wal.document_index_enabled = true;
    try std.testing.expect(try wal.materializePending("background"));
    _ = try wal.append("background", 2, encoded);
    try std.testing.expect(try wal.materializePending("background"));
    const background = try wal.readRangeAlloc(a, "background", .{ .start_lsn = 1, .end_lsn = 2 });
    defer types.freeRecords(a, background);
    try std.testing.expectEqualStrings("opaque", background[0].payload);
    try std.testing.expectEqualStrings(encoded, background[1].payload);
}

test "serverless indexed unified WAL large transactions retain receipts and immutable captured reads" {
    const a = std.testing.allocator;
    var fixture: ManagedReadFixture = undefined;
    try fixture.init(a);
    defer fixture.deinit();
    fixture.wal.read_state_enabled = true;
    const body = try a.alloc(u8, 2 * 1024 * 1024 + 127);
    defer a.free(body);
    for (body, 0..) |*byte, i| byte.* = @intCast(i % 251);
    try std.testing.expectEqual(@as(u64, 1), try fixture.wal.appendIdempotent("transactions", 0, body, "one"));
    const captured = try fixture.wal.captureRead("transactions");
    try std.testing.expectEqual(@as(u32, 7), captured.head.format);
    _ = try fixture.wal.appendIdempotent("transactions", 0, "later", "two");
    const range: types.ReadRange = .{ .start_lsn = 1, .end_lsn = 1, .max_bytes = body.len + 4096 };
    try std.testing.expectError(error.WalReadBudgetExceeded, fixture.wal.readCapturedRangeAlloc(a, "transactions", captured, .{ .start_lsn = 1, .end_lsn = 1, .max_bytes = 1024 }));
    try std.testing.expectError(error.WalSnapshotScopeMismatch, fixture.wal.readCapturedRangeAlloc(a, "another", captured, range));
    _ = try fixture.wal.truncatePrefix("transactions", 3);
    while (try fixture.wal.compactPrefixStep("transactions", 1)) {}
    const rows = try fixture.wal.readCapturedRangeAlloc(a, "transactions", captured, range);
    defer types.freeRecords(a, rows);
    try std.testing.expectEqual(@as(usize, 1), rows.len);
    try std.testing.expectEqualSlices(u8, body, rows[0].payload);
    var reader = try fixture.wal.capturedReader(a, "transactions", captured, .{ .start_lsn = 1, .end_lsn = 1, .max_record_bytes = body.len + 4096 });
    defer reader.deinit();
    const hydrated = (try reader.next(a)).?;
    defer a.free(hydrated.payload);
    defer a.free(hydrated.operation_id.?);
    try std.testing.expectEqualSlices(u8, body, hydrated.payload);
    try std.testing.expect(try reader.next(a) == null);
    try std.testing.expectEqual(@as(?u64, 1), try fixture.wal.findIdempotent("transactions", 0, body, "one"));
    try std.testing.expectError(error.WalIdempotencyConflict, fixture.wal.findIdempotent("transactions", 0, "different", "one"));
    try std.testing.expectEqual(@as(u64, 1), try fixture.wal.appendIdempotent("transactions", 0, body, "one"));
    fixture.now_ns += 31 * std.time.ns_per_s;
    try std.testing.expectError(error.WalSnapshotExpired, fixture.wal.readCapturedRangeAlloc(a, "transactions", captured, range));
}

test "serverless indexed unified WAL bounds external point reads and compaction by hydrated bytes" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("db");
    var wal = try IndexedObjectStore.init(a, client, "db", "point-external");
    defer wal.deinit();
    wal.document_index_enabled = true;
    const body = try a.alloc(u8, 2 * 1024 * 1024 + 1);
    defer a.free(body);
    @memset(body, 'x');
    const payload = try @import("../api/codec.zig").encodeMutationAlloc(a, .{ .kind = .upsert, .doc_id = "one", .body = body });
    defer a.free(payload);
    _ = try wal.appendIdempotent("docs", 0, payload, "first");
    _ = try wal.appendIdempotent("docs", 0, payload, "second");
    try std.testing.expectError(error.WalReadBudgetExceeded, wal.readPointAlloc(a, "docs", "one", .{ .start_lsn = 1, .end_lsn = 2, .max_bytes = 1024 }));
    const point = try wal.readPointAlloc(a, "docs", "one", .{ .start_lsn = 1, .end_lsn = 2, .max_bytes = payload.len + 4096 });
    defer a.free(point.record.?.payload);
    defer a.free(point.record.?.operation_id.?);
    try std.testing.expectEqualStrings(payload, point.record.?.payload);
    try std.testing.expectEqual(@as(u64, 2), point.record.?.lsn);
    _ = try wal.truncatePrefix("docs", 3);
    try std.testing.expect(try wal.compactPrefixStep("docs", 256));
    var ctx = try IndexedObjectStore.Context.init(&wal, "docs", null);
    defer ctx.deinit();
    var first = try ctx.readHead();
    defer first.deinit(a);
    // One oversized transaction may make progress, but its descriptor cannot
    // make another oversized transaction look free in the same bounded step.
    try std.testing.expectEqual(@as(u64, 2), first.value.physical_first_lsn);
    try std.testing.expect(!try wal.compactPrefixStep("docs", 256));
    try std.testing.expectEqual(@as(?u64, 1), try wal.findIdempotent("docs", 0, payload, "first"));
}

test "serverless multiprovider admission cannot renew an expired managed HEAD" {
    var fixture: ManagedReadFixture = undefined;
    try fixture.init(std.testing.allocator);
    defer fixture.deinit();
    _ = try fixture.wal.appendIdempotent("docs", 0, "first", "one");
    var admission = try fixture.wal.beginAdmission("docs", 0, "second", "two");
    defer admission.deinit();
    fixture.now_ns += 31 * std.time.ns_per_s;
    try std.testing.expectError(error.WalSnapshotExpired, admission.append());
    try std.testing.expectError(error.WalAdmissionConsumed, admission.append());
    try std.testing.expectEqual(@as(u64, 1), try fixture.wal.latestLsn("docs"));
}

test "serverless indexed WAL captured reader preserves cuts budgets cancellation and root expiry" {
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |pack_enabled| {
        for ([_]bool{ false, true }) |deferred| {
            var fixture: ManagedReadFixture = undefined;
            try fixture.init(a);
            defer fixture.deinit();
            fixture.wal.packed_pages_enabled = pack_enabled;
            fixture.wal.deferred_indexes_enabled = deferred;
            fixture.wal.inline_tail_enabled = true;
            for (0..4) |i| {
                const id = try std.fmt.allocPrint(a, "request-{d}", .{i});
                defer a.free(id);
                _ = try fixture.wal.appendIdempotent("reader", 0, id, id);
            }
            _ = try fixture.wal.materializePending("reader");
            for (4..7) |i| {
                const id = try std.fmt.allocPrint(a, "request-{d}", .{i});
                defer a.free(id);
                _ = try fixture.wal.appendIdempotent("reader", 0, id, id);
            }
            const captured = try fixture.wal.captureRead("reader");
            _ = try fixture.wal.appendIdempotent("reader", 0, "later", "later");
            const expected = try fixture.wal.readCapturedRangeAlloc(a, "reader", captured, .{ .start_lsn = 1, .end_lsn = 7 });
            defer types.freeRecords(a, expected);
            var canceled: std.atomic.Value(bool) = .init(false);
            var reader = try fixture.wal.capturedReader(a, "reader", captured, .{ .start_lsn = 1, .end_lsn = 7, .max_record_bytes = 1024, .cancellation = objectstore.CancellationToken.fromAtomic(&canceled) });
            defer reader.deinit();
            canceled.store(true, .release);
            try std.testing.expectError(error.Canceled, reader.next(a));
            canceled.store(false, .release);
            for (expected) |row| {
                const actual = (try reader.next(a)).?;
                defer a.free(actual.payload);
                defer if (actual.operation_id) |id| a.free(id);
                try std.testing.expectEqual(row.lsn, actual.lsn);
                try std.testing.expectEqualStrings(row.payload, actual.payload);
                try std.testing.expectEqualStrings(row.operation_id.?, actual.operation_id.?);
            }
            try std.testing.expect(try reader.next(a) == null);
            var limited = try fixture.wal.capturedReader(a, "reader", captured, .{ .start_lsn = 1, .end_lsn = 7, .max_record_bytes = 1 });
            defer limited.deinit();
            try std.testing.expectError(error.WalReadBudgetExceeded, limited.next(a));
            try std.testing.expectError(error.WalSnapshotScopeMismatch, fixture.wal.capturedReader(a, "other", captured, .{ .start_lsn = 1, .end_lsn = 7, .max_record_bytes = 1024 }));
            var expiring = try fixture.wal.capturedReader(a, "reader", captured, .{ .start_lsn = 1, .end_lsn = 7, .max_record_bytes = 1024 });
            defer expiring.deinit();
            const first = (try expiring.next(a)).?;
            defer a.free(first.payload);
            defer a.free(first.operation_id.?);
            fixture.now_ns += 31 * std.time.ns_per_s;
            try std.testing.expectError(error.WalSnapshotExpired, expiring.next(a));
        }
    }
}

test "commit requirements conditional WAL batch has no stale prefix and replays its receipt" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("db");
    var wal = try IndexedObjectStore.init(a, client, "db", "gated");
    defer wal.deinit();
    var erased = wal.walStore();
    try std.testing.expect(erased.supportsConditionalBatchAppend());
    _ = try wal.append("docs", 1, "concurrent source");
    try std.testing.expectError(error.VersionConflict, erased.appendBatchIdempotentIfLatest("docs", 2, &.{ "first", "second" }, "gate", 0));
    try std.testing.expectEqual(@as(u64, 1), try wal.latestLsn("docs"));
    const accepted = try erased.appendBatchIdempotentIfLatest("docs", 2, &.{ "first", "second" }, "gate", 1);
    try std.testing.expectEqual(@as(u64, 2), accepted.start_lsn);
    try std.testing.expectEqual(@as(u64, 3), accepted.end_lsn);
    // The durable receipt wins over a now-stale read fence.
    try std.testing.expectEqual(accepted, try erased.appendBatchIdempotentIfLatest("docs", 2, &.{ "first", "second" }, "gate", 1));
    try std.testing.expectError(error.WalIdempotencyConflict, erased.appendBatchIdempotentIfLatest("docs", 2, &.{ "changed", "second" }, "gate", 1));
    try std.testing.expectEqual(@as(u64, 3), try wal.latestLsn("docs"));
}

test "commit requirements catalog epoch fences source admission and survives WAL intent recovery" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("db");
    var wal = try IndexedObjectStore.init(a, client, "db", "catalog-admission");
    defer wal.deinit();
    wal.catalog_fences_enabled = true;
    const source = try @import("../api/codec.zig").encodeMutationAlloc(a, .{ .kind = .upsert, .doc_id = "doc", .body = "{}" });
    defer a.free(source);
    const intent = try @import("../api/codec.zig").encodeMutationAlloc(a, .{ .kind = .catalog, .doc_id = "", .body = "{\"policy\":{}}" });
    defer a.free(intent);
    var before = try wal.catalogFence(a, "docs");
    defer before.deinit(a);
    const epoch = try wal.beginCatalogUpdate("docs", intent, before.fence.epoch);
    var pending = try wal.catalogFence(a, "docs");
    defer pending.deinit(a);
    try std.testing.expectEqualStrings(intent, pending.payload.?);
    try std.testing.expectError(error.VersionConflict, wal.appendPrepared("docs", 2, &.{source}, "stale", before.fence));
    try std.testing.expectError(error.VersionConflict, wal.appendPrepared("docs", 2, &.{source}, "pending", pending.fence));
    try std.testing.expectError(error.CatalogUpdateInProgress, wal.truncatePrefix("docs", pending.fence.latest_lsn + 1));
    try wal.completeCatalogUpdate("docs", epoch);
    var admitted = try wal.catalogFence(a, "docs");
    defer admitted.deinit(a);
    _ = try wal.appendPrepared("docs", 3, &.{source}, "fresh", admitted.fence);
    // Durable receipt replay wins even after the catalog epoch advances again.
    _ = try wal.beginCatalogUpdate("docs", intent, admitted.fence.epoch);
    _ = try wal.appendPrepared("docs", 3, &.{source}, "fresh", admitted.fence);
}

test "commit requirements catalog recovery hydrates the maximum admitted intent" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("db");
    var wal = try IndexedObjectStore.init(a, client, "db", "maximum-catalog");
    defer wal.deinit();
    try std.testing.expect(!wal.walStore().supportsCatalogFences());
    wal.catalog_fences_enabled = true;
    const payload = try a.alloc(u8, IndexedObjectStore.max_batch_payload_bytes - 32);
    defer a.free(payload);
    @memset(payload, 'x');
    // A catalog-capable WAL maintains a document index for source read fences.
    // Use a real mutation envelope, preserving the maximum admitted byte size.
    payload[0] = @backingInt(@import("../api/types.zig").MutationKind.catalog);
    std.mem.writeInt(u32, payload[1..5], 0, .little);
    std.mem.writeInt(u32, payload[5..9], @intCast(payload.len - 9), .little);
    _ = try wal.beginCatalogUpdate("docs", payload, 0);
    var pending = try wal.catalogFence(a, "docs");
    defer pending.deinit(a);
    try std.testing.expectEqualSlices(u8, payload, pending.payload.?);
    try wal.completeCatalogUpdate("docs", pending.fence.epoch);
    var complete = try wal.catalogFence(a, "docs");
    defer complete.deinit(a);
    try std.testing.expect(complete.payload == null);
}

test "commit requirements document read fences ignore unrelated writes and reject source ABA" {
    const a = std.testing.allocator;
    const mutations = @import("../api/codec.zig");
    for ([_]bool{ false, true }) |deferred| {
        var memory = objectstore.MemoryClient.init(a);
        defer memory.deinit();
        var client = memory.client();
        try client.makeBucket("db");
        var wal = try IndexedObjectStore.init(a, client, "db", "document-fences");
        defer wal.deinit();
        wal.catalog_fences_enabled = true;
        wal.deferred_indexes_enabled = deferred;
        const source = try mutations.encodeMutationAlloc(a, .{ .kind = .upsert, .doc_id = "source", .body = "A" });
        defer a.free(source);
        const unrelated = try mutations.encodeMutationAlloc(a, .{ .kind = .enriched, .doc_id = "unrelated", .body = "background output" });
        defer a.free(unrelated);
        const output = try mutations.encodeMutationAlloc(a, .{ .kind = .prepared, .doc_id = "result", .body = "prepared" });
        defer a.free(output);
        const deleted = try mutations.encodeMutationAlloc(a, .{ .kind = .delete, .doc_id = "source" });
        defer a.free(deleted);
        _ = try wal.append("docs", 1, source);
        var cut = try wal.catalogFence(a, "docs");
        defer cut.deinit(a);
        _ = try wal.append("docs", 2, unrelated);
        var erased = wal.walStore();
        // Duplicate dependencies are coalesced; no point-body reads or log scan.
        const accepted = try erased.appendPreparedWithReadSet("docs", 3, &.{output}, "reads", cut.fence, &.{ "source", "source" });
        try std.testing.expectEqual(@as(u64, 3), accepted.start_lsn);
        // Blind writes prepared at the same cut need no source fence.
        _ = try erased.appendPrepared("docs", 4, &.{output}, "blind", cut.fence);
        _ = try wal.append("docs", 5, deleted);
        _ = try wal.append("docs", 6, source);
        const before = try wal.latestLsn("docs");
        try std.testing.expectError(error.VersionConflict, erased.appendPreparedWithReadSet("docs", 7, &.{output}, "aba", cut.fence, &.{"source"}));
        try std.testing.expectEqual(before, try wal.latestLsn("docs"));
        // An already committed operation keeps its original outcome even when
        // the source later changes, and a collision never receives that receipt.
        try std.testing.expectEqual(accepted, try erased.appendPreparedWithReadSet("docs", 3, &.{output}, "reads", cut.fence, &.{"source"}));
        try std.testing.expectError(error.WalIdempotencyConflict, erased.appendPreparedWithReadSet("docs", 3, &.{source}, "reads", cut.fence, &.{"source"}));
        // Absence is a read too. Insert/delete cannot erase its dependency.
        var absent_cut = try wal.catalogFence(a, "absent");
        defer absent_cut.deinit(a);
        _ = try wal.append("absent", 1, source);
        _ = try wal.append("absent", 2, deleted);
        try std.testing.expectError(error.VersionConflict, erased.appendPreparedWithReadSet("absent", 3, &.{output}, "absent-aba", absent_cut.fence, &.{"source"}));
        // Recheck again once deferred records have been folded into the index.
        _ = try wal.materializePending("absent");
        try std.testing.expectError(error.VersionConflict, erased.appendPreparedWithReadSet("absent", 3, &.{output}, "absent-folded", absent_cut.fence, &.{"source"}));
    }
}

test "commit requirements document read fences reject collected history" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("db");
    var wal = try IndexedObjectStore.init(a, client, "db", "collected-fences");
    defer wal.deinit();
    wal.catalog_fences_enabled = true;
    const payload = try @import("../api/codec.zig").encodeMutationAlloc(a, .{ .kind = .delete, .doc_id = "read" });
    defer a.free(payload);
    var cut = try wal.catalogFence(a, "docs");
    defer cut.deinit(a);
    _ = try wal.append("docs", 1, payload);
    _ = try wal.truncatePrefix("docs", 2);
    _ = try wal.compactPrefixStep("docs", 256);
    try std.testing.expectError(error.VersionConflict, wal.appendPreparedWithReadSet("docs", 2, &.{payload}, "stale", cut.fence, &.{"read"}));
    // Collection of history does not block a blind replacement.
    _ = try wal.appendPrepared("docs", 2, &.{payload}, "blind", cut.fence);
}

test "commit requirements prepared CAS retries reuse outputs and recheck document dependencies" {
    const Probe = struct {
        peer: *IndexedObjectStore,
        payload: []const u8,
        calls: usize = 0,
        failure: ?anyerror = null,
        fn intercept(ptr: *anyopaque, _: []const u8, key: []const u8, _: []const u8) bool {
            if (!std.mem.endsWith(u8, key, "/HEAD")) return false;
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            _ = self.peer.append("docs", 2, self.payload) catch |err| {
                self.failure = err;
                return true;
            };
            return true;
        }
    };
    const a = std.testing.allocator;
    const mutations = @import("../api/codec.zig");
    for ([_]bool{ false, true }) |changes_source| {
        var memory = objectstore.MemoryClient.init(a);
        defer memory.deinit();
        var client = memory.client();
        try client.makeBucket("db");
        var faults = objectstore.ScriptedFaultClient.init(a, client);
        defer faults.deinit();
        var wal = try IndexedObjectStore.init(a, faults.client(), "db", "cas-read-fences");
        defer wal.deinit();
        wal.catalog_fences_enabled = true;
        var peer = try IndexedObjectStore.init(a, client, "db", "cas-read-fences");
        defer peer.deinit();
        peer.catalog_fences_enabled = true;
        const source = try mutations.encodeMutationAlloc(a, .{ .kind = .upsert, .doc_id = "read", .body = "source" });
        defer a.free(source);
        const concurrent = try mutations.encodeMutationAlloc(a, .{ .kind = .upsert, .doc_id = if (changes_source) "read" else "other", .body = "concurrent" });
        defer a.free(concurrent);
        const prepared = try mutations.encodeMutationAlloc(a, .{ .kind = .prepared, .doc_id = "result", .body = "already computed output" });
        defer a.free(prepared);
        _ = try wal.append("docs", 1, source);
        var cut = try wal.catalogFence(a, "docs");
        defer cut.deinit(a);
        var probe = Probe{ .peer = &peer, .payload = concurrent };
        faults.put_filter = .{ .ptr = &probe, .matches = Probe.intercept };
        // The peer commits between our source checks and our HEAD CAS.
        const result = wal.appendPreparedWithReadSet("docs", 3, &.{prepared}, "prepared", cut.fence, &.{"read"});
        if (changes_source) {
            try std.testing.expectError(error.VersionConflict, result);
            try std.testing.expectEqual(@as(u64, 2), try wal.latestLsn("docs"));
        } else {
            const accepted = try result;
            try std.testing.expectEqual(@as(u64, 3), accepted.start_lsn);
            try std.testing.expectEqual(@as(u64, 3), try wal.latestLsn("docs"));
        }
        try std.testing.expectEqual(@as(usize, 1), probe.calls);
        if (probe.failure) |err| return err;
    }
}

test "commit requirements read sets span lookup windows and reclaim traversal memory" {
    const a = std.testing.allocator;
    var memory: tree.testing.MemoryStore = .{ .alloc = a };
    defer memory.deinit();
    var builder: tree.SortedBuilder = .{ .alloc = a, .store = memory.store(), .target_bytes = 256 };
    defer builder.deinit();
    var names: [1024][32]u8 = undefined;
    var keys: [1024][]const u8 = undefined;
    var version: [8]u8 = undefined;
    std.mem.writeInt(u64, &version, 1, .big);
    for (&keys, 0..) |*key, i| {
        key.* = try std.fmt.bufPrint(&names[i], "document-{d:0>6}", .{i});
        try builder.add(key.*, &version);
    }
    const root = try builder.finish();
    const head: IndexedObjectStore.Head = .{ .latest_lsn = 2, .document_index = .{ .first_lsn = 1, .root = root } };
    for ([_]usize{ 512, 513, 1024 }) |count| {
        var quota = @import("antfly_platform").allocator.reclamation.Quota.init(a, 128 * 1024);
        defer quota.deinit();
        try IndexedObjectStore.validatePreparedReadSet(quota.allocator(), memory.store(), head, .{ .after_lsn = 1, .documents = keys[0..count] });
        try std.testing.expectEqual(@as(usize, 0), quota.live_bytes);
        try std.testing.expect(!quota.limit_exceeded);
    }
    // Change the final key, beyond the first lookup window.
    var changed_builder: tree.SortedBuilder = .{ .alloc = a, .store = memory.store(), .target_bytes = 256 };
    defer changed_builder.deinit();
    for (keys, 0..) |key, i| {
        std.mem.writeInt(u64, &version, if (i == keys.len - 1) 2 else 1, .big);
        try changed_builder.add(key, &version);
    }
    var changed = head;
    changed.document_index.?.root = try changed_builder.finish();
    try std.testing.expectError(error.VersionConflict, IndexedObjectStore.validatePreparedReadSet(a, memory.store(), changed, .{ .after_lsn = 1, .documents = &keys }));
    // Duplicate keys do not consume additional lookup slots.
    var duplicates: [1024][]const u8 = @splat(keys[0]);
    try IndexedObjectStore.validatePreparedReadSet(a, memory.store(), head, .{ .after_lsn = 1, .documents = &duplicates });
}

test "commit requirements read validation maps quota exhaustion and releases allocations" {
    const a = std.testing.allocator;
    const Probe = struct {
        fn get(_: *anyopaque, alloc: A, _: tree.Ref) ![]u8 {
            const quota = @import("antfly_platform").allocator.reclamation.Quota.owner(alloc) orelse return error.MissingQuota;
            try std.testing.expectEqual(@as(usize, 64 * 1024 * 1024), quota.max_live_bytes);
            return alloc.alloc(u8, quota.max_live_bytes + 1);
        }
        fn put(_: *anyopaque, _: tree.Ref, _: []const u8) !void {
            return error.UnexpectedWrite;
        }
        fn check(_: *anyopaque) !void {}
    };
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var wal = try IndexedObjectStore.init(a, memory.client(), "db", "quota");
    defer wal.deinit();
    const pages: tree.Store = .{ .ptr = &memory, .get = Probe.get, .put = Probe.put, .check = Probe.check };
    const head: IndexedObjectStore.Head = .{ .latest_lsn = 2, .document_index = .{ .first_lsn = 1, .root = .{ .digest = @splat(1), .bytes = 128, .height = 0, .records = 1 } } };
    try std.testing.expectError(error.CommitRequirementTooLarge, wal.requirePreparedReadSet(pages, head, .{ .after_lsn = 1, .documents = &.{"source"} }));
}

test "commit requirements maximum read set admits unrelated writes and rejects final dependency" {
    const a = std.testing.allocator;
    const mutations = @import("../api/codec.zig");
    var names: [1024][32]u8 = undefined;
    var keys: [1024][]const u8 = undefined;
    for (&keys, 0..) |*key, i| key.* = try std.fmt.bufPrint(&names[i], "document-{d:0>6}", .{i});
    for ([_]bool{ false, true }) |deferred| {
        var memory = objectstore.MemoryClient.init(a);
        defer memory.deinit();
        var client = memory.client();
        try client.makeBucket("db");
        var wal = try IndexedObjectStore.init(a, client, "db", "maximum-reads");
        defer wal.deinit();
        wal.catalog_fences_enabled = true;
        wal.deferred_indexes_enabled = deferred;
        const unrelated = try mutations.encodeMutationAlloc(a, .{ .kind = .upsert, .doc_id = "unrelated", .body = "A" });
        defer a.free(unrelated);
        const output = try mutations.encodeMutationAlloc(a, .{ .kind = .prepared, .doc_id = "result", .body = "prepared" });
        defer a.free(output);
        var cut = try wal.catalogFence(a, "docs");
        defer cut.deinit(a);
        _ = try wal.append("docs", 1, unrelated);
        for ([_]usize{ 512, 513, 1024 }) |count| {
            var id_buf: [32]u8 = undefined;
            const id = try std.fmt.bufPrint(&id_buf, "reads-{d}", .{count});
            _ = try wal.appendPreparedWithReadSet("docs", 2, &.{output}, id, cut.fence, keys[0..count]);
        }
        const changed = try mutations.encodeMutationAlloc(a, .{ .kind = .upsert, .doc_id = keys[1023], .body = "changed" });
        defer a.free(changed);
        _ = try wal.append("docs", 3, changed);
        const before = try wal.latestLsn("docs");
        try std.testing.expectError(error.VersionConflict, wal.appendPreparedWithReadSet("docs", 4, &.{output}, "conflict", cut.fence, &keys));
        try std.testing.expectEqual(before, try wal.latestLsn("docs"));
        _ = try wal.materializePending("docs");
        try std.testing.expectError(error.VersionConflict, wal.appendPreparedWithReadSet("docs", 4, &.{output}, "conflict-folded", cut.fence, &keys));
    }
}

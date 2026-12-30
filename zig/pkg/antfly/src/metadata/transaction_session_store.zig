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

//! Session storage adapter for immutable reads and atomic metadata CAS writes.
const std = @import("std");
const local = @import("antfly_local_sources");
const erased = local.storage_backend_erased;
const types = local.storage_backend_types;
const record = @import("transaction_session_record.zig");
const wire = @import("transaction_session_wire.zig");
const A = std.mem.Allocator;
const RoutingContext = local.api_operation.RequestContext;
const WorkToken = local.api_operation.GroupWorkToken;
/// The Raft journal admits a comparison against a pinned session read and
/// verifies the exact result at the observed proposal. Ordinary commands are
/// dispatched by the catalog service before reaching this protocol hook.
pub fn raftProtocolCommand(svc: *@import("service.zig").MetadataHttpService, a: A, request: RoutingContext, call: @import("../system_catalog/server_call.zig").Call) ![]u8 {
    if (call.policy().protocol != .replicated_session_journal) return error.UnsupportedOperation;
    if (!request.setting_admin or request.metadata_work != null) return error.Forbidden;
    const catalog = try svc.catalogIdentity();
    const identity: wire.Identity = .{ .group = catalog.metadata_group_id, .incarnation = catalog.metadata_incarnation };
    switch (call) {
        .transaction_session_read => |query| {
            if (query.cut == null) try svc.ensureSessionLinearizableRead(request);
            try request.ensureActive();
            const projected = svc.projectedStore() orelse return error.MissingMetadataStore;
            var txn = try projected.openSessionRead(a, identity.group);
            defer txn.abort();
            return wire.read(a, &txn, identity, query);
        },
        .transaction_session_compare => |compare| {
            if (!std.meta.eql(compare.identity, identity)) return error.CatalogGenerationChanged;
            const frame = try wire.decodeBytes(a, compare.frame, wire.max_compare_bytes);
            defer a.free(frame);
            const changes = try record.decode(a, frame);
            defer a.free(changes.changes);
            try svc.ensureSessionLinearizableRead(request);
            {
                const projected = svc.projectedStore() orelse return error.MissingMetadataStore;
                var txn = try projected.openSessionRead(a, identity.group);
                defer txn.abort();
                if (!try record.matches(&txn, a, identity.group, changes)) return a.dupe(u8, "false");
            }
            const command: @import("storage/mod.zig").TransitionCommand = .{ .apply_transaction_sessions = frame };
            const version = try @import("service.zig").transitionRequiredCoordinatedDecoderVersion(a, command);
            _ = try svc.ensureTableTopologyProtocolReadyWithContext(request, version);
            const term = (try svc.localSessionLeadershipTerm(request)) orelse return error.NotLeader;
            const accepted = try a.dupe(u8, "true");
            errdefer a.free(accepted);
            const rejected = try a.dupe(u8, "false");
            errdefer a.free(rejected);
            var submitted = false;
            // The read and decoder enrollment above cannot mutate the session.
            // Preserve the Raft admission evidence even if result lookup fails.
            defer if (submitted) request.markSQLSubmission();
            const applied = svc.proposeSessionCommandObserved(frame, term, &submitted, request) catch |err|
                return if (submitted) error.MetadataMutationOutcomeUnknown else err;
            a.free(if (applied) rejected else accepted);
            return if (applied) accepted else rejected;
        },
        else => unreachable,
    }
}

pub const Host = struct {
    ptr: *anyopaque,
    read: ?*const fn (*anyopaque, A) anyerror!erased.ReadTxn = null,
    controlled_read: ?*const fn (*anyopaque, A, RoutingContext) anyerror!erased.ReadTxn = null,
    term: ?*const fn (*anyopaque, RoutingContext) anyerror!?u64 = null,
    propose: ?*const fn (*anyopaque, []const u8, u64, *bool, RoutingContext) anyerror!bool = null,
    owned: ?Owned = null,
    remote: ?Remote = null,

    /// An owner-aware snapshot carries the authority established by the
    /// consistent read. Compare must validate that assignment at the exact
    /// admission cut. A read-only transaction has no proposal to check it.
    pub const Owned = struct {
        open: *const fn (*anyopaque, A, RoutingContext) anyerror!OwnedSnapshot,
        current: *const fn (*anyopaque, WorkToken, RoutingContext) anyerror!bool,
        compare: *const fn (*anyopaque, []const u8, WorkToken, *bool, RoutingContext) anyerror!bool,
    };
    pub const OwnedSnapshot = struct { txn: erased.ReadTxn, owner: WorkToken };

    pub const Remote = struct {
        open: *const fn (*anyopaque, A, RoutingContext, []const []const u8) anyerror!Snapshot,
        contains: ?*const fn (*anyopaque, []const u8) anyerror!bool = null,
        compare: *const fn (*anyopaque, []const u8, wire.Identity, *bool, RoutingContext) anyerror!bool,
    };

    pub const Snapshot = struct { txn: erased.ReadTxn, cut: wire.Cut };
};
pub const Store = struct {
    host: Host,
    group: u64 = 0,
    max_compare_bytes: usize = record.max_bytes,
    gate: std.atomic.Mutex = .unlocked,
    pub fn runtime(self: *Store, a: A) erased.Store {
        return .{ .allocator = a, .ptr = self, .write_gate = &self.gate, .vtable = &.{ .deinit = deinit, .capabilities = capabilities, .begin_read = beginRead, .begin_probe = beginProbe, .begin_write = beginWrite, .begin_batch = beginBatch } };
    }
    fn cast(ptr: *anyopaque) *Store {
        return @ptrCast(@alignCast(ptr));
    }
    fn deinit(_: A, _: *anyopaque) void {}
    fn capabilities(ptr: *anyopaque) types.Capabilities {
        return .{ .reverse_ranges = true, .max_atomic_compare_write_bytes = cast(ptr).max_compare_bytes };
    }
    fn beginRead(a: A, ptr: *anyopaque) !erased.ReadTxn {
        return readControlled(ptr, a, .{}, &.{});
    }
    pub fn readControlled(ptr: *anyopaque, a: A, context: RoutingContext, keys: []const []const u8) !erased.ReadTxn {
        const read = try Read.createControlled(a, cast(ptr), context, keys);
        return .{ .allocator = a, .ptr = read, .vtable = &.{ .abort = Read.abort, .get = Read.get, .open_cursor = Read.cursor, .open_read_scope = Read.scope, .count_prefix = Read.countPrefix, .read_prefix_page = Read.prefixPage } };
    }
    fn beginProbe(a: A, ptr: *anyopaque) !erased.ProbeTxn {
        const read = try Read.create(a, cast(ptr));
        return .{ .allocator = a, .ptr = read, .vtable = &.{ .abort = Read.abort, .get = Read.get, .contains = Read.contains } };
    }

    fn beginWrite(a: A, ptr: *anyopaque) !erased.WriteTxn {
        return beginWriteControlled(a, cast(ptr), .{}, &.{});
    }

    pub fn writeControlled(ptr: *anyopaque, a: A, context: RoutingContext, keys: []const []const u8) !erased.WriteTxn {
        const self = cast(ptr);
        return self.writeThrough(self, a, context, keys);
    }

    /// A hosted issuer and its maintenance tasks share one namespace.
    /// Routing a fresh compare to a different journal must not change the
    /// serialization gate advertised by the issuer's erased Store.
    pub fn writeThrough(self: *Store, journal: *Store, a: A, context: RoutingContext, keys: []const []const u8) !erased.WriteTxn {
        while (!self.gate.tryLock()) {
            try context.ensureActive();
            @import("antfly_platform").time.yieldBriefly();
        }
        errdefer self.gate.unlock();
        var txn = try beginWriteControlled(a, journal, context, keys);
        txn.write_gate = &self.gate;
        return txn;
    }

    fn beginWriteControlled(a: A, self: *Store, context: RoutingContext, keys: []const []const u8) !erased.WriteTxn {
        try context.ensureActive();
        const term: ?u64 = if (self.host.term) |get| (try get(self.host.ptr, context)) orelse return error.NotLeader else null;
        // Ownership may have moved after the caller validated the full
        // assignment. Never attach its edit to a later local generation.
        if (self.host.owned == null) if (context.metadata_work) |owner| {
            if (owner.group != self.group or owner.generation != term) return error.NotLeader;
        };
        const write = try a.create(Write);
        errdefer a.destroy(write);
        const read = try Read.createControlled(a, self, context, keys);
        errdefer read.destroy(a);
        if (self.host.term) |get| if ((try get(self.host.ptr, context)) != term) return error.NotLeader;
        const epoch = if (read.cut) |cut| cut.epoch else try record.readEpoch(&read.physical, read.arena.allocator(), read.group);
        write.* = .{ .read = read, .term = term, .epoch = epoch, .context = context, .owned_limit = self.max_compare_bytes };
        return .{ .allocator = a, .ptr = write, .vtable = &.{ .abort = Write.abort, .commit = Write.commit, .get = Write.get, .put = Write.put, .delete = Write.delete, .open_cursor = Write.cursor, .count_prefix = Write.countPrefix } };
    }
    fn beginBatch(a: A, ptr: *anyopaque) !erased.Batch {
        const write = try beginWrite(a, ptr);
        return .{ .allocator = a, .ptr = write.ptr, .vtable = &.{ .abort = Write.abort, .commit = Write.commit, .get = Write.get, .put = Write.put, .delete = Write.delete, .open_cursor = Write.cursor } };
    }
};
const Read = struct {
    store: *Store,
    physical: erased.ReadTxn,
    arena: std.heap.ArenaAllocator,
    prefix: []const u8,
    group: u64,
    cut: ?wire.Cut,
    owner: ?WorkToken = null,
    refs: std.atomic.Value(usize) = .init(1),
    fn cast(ptr: *anyopaque) *Read {
        return @ptrCast(@alignCast(ptr));
    }
    fn create(a: A, store: *Store) !*Read {
        return createControlled(a, store, .{}, &.{});
    }
    fn createControlled(a: A, store: *Store, context: RoutingContext, keys: []const []const u8) !*Read {
        try context.ensureActive();
        const self = try a.create(Read);
        errdefer a.destroy(self);
        var arena = std.heap.ArenaAllocator.init(a);
        errdefer arena.deinit();
        var buf: [96]u8 = undefined;
        var cut: ?wire.Cut = null;
        var owner: ?WorkToken = null;
        var physical = if (store.host.remote) |source| blk: {
            const view = try source.open(store.host.ptr, a, context, keys);
            cut = view.cut;
            break :blk view.txn;
        } else if (store.host.owned) |source| blk: {
            const view = try source.open(store.host.ptr, a, context);
            owner = view.owner;
            break :blk view.txn;
        } else if (store.host.controlled_read) |controlled|
            try controlled(store.host.ptr, a, context)
        else
            try store.host.read.?(store.host.ptr, a);
        errdefer physical.abort();
        if (owner) |actual| {
            if (actual.group != store.group or actual.generation == 0) return error.NotLeader;
            if (context.metadata_work) |expected| {
                if (!std.meta.eql(expected, actual)) return error.NotLeader;
            }
        }
        const group = if (cut) |view| view.identity.group else store.group;
        const prefix = try arena.allocator().dupe(u8, try record.prefixForGroup(&buf, group));
        self.* = .{
            .store = store,
            .physical = physical,
            .arena = arena,
            .prefix = prefix,
            .group = group,
            .cut = cut,
            .owner = owner,
        };
        return self;
    }
    fn destroy(self: *Read, _: A) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        const a = self.arena.child_allocator;
        self.physical.abort();
        self.arena.deinit();
        a.destroy(self);
    }
    fn abort(a: A, ptr: *anyopaque) void {
        cast(ptr).destroy(a);
    }
    fn get(ptr: *anyopaque, key: []const u8) ![]const u8 {
        const self = cast(ptr);
        if (record.internalKey(key)) return error.NotFound;
        return self.physical.get(try record.keyAlloc(self.arena.allocator(), self.group, key));
    }
    fn contains(ptr: *anyopaque, key: []const u8) !bool {
        if (record.internalKey(key)) return false;
        const self = cast(ptr);
        if (self.store.host.remote) |remote| {
            if (remote.contains) |check| return check(self.physical.ptr, key);
        }
        const a = self.arena.child_allocator;
        const physical = try record.keyAlloc(a, self.group, key);
        defer a.free(physical);
        var probe = try self.physical.openCursor();
        defer probe.close();
        probe.setKeysOnly();
        const entry = (try probe.seekAtOrAfter(physical)) orelse return false;
        return std.mem.eql(u8, entry.key, physical);
    }

    fn scope(a: A, ptr: *anyopaque) !erased.ReadScope {
        const self = cast(ptr);
        var physical = try self.physical.openReadScope(a);
        errdefer physical.close();
        return erased.readScopeFrom(a, Scope{ .alloc = a, .group = self.group, .physical = physical });
    }
    const Scope = struct {
        alloc: A,
        group: u64,
        physical: erased.ReadScope,
        fn physicalKey(self: *@This(), key: []const u8) ![]const u8 {
            if (record.internalKey(key)) return error.NotFound;
            return record.keyAlloc(self.alloc, self.group, key);
        }
        pub fn get(self: *@This(), key: []const u8) ![]const u8 {
            const physical = try self.physicalKey(key);
            defer self.alloc.free(physical);
            return self.physical.get(physical);
        }
        pub fn getRange(self: *@This(), key: []const u8, offset: u64, length: usize) ![]const u8 {
            const physical = try self.physicalKey(key);
            defer self.alloc.free(physical);
            return self.physical.getRange(physical, offset, length) catch |err| switch (err) {
                error.Unsupported => (try record.cachedRange(&self.physical, self.alloc, self.group, key, offset, length)) orelse error.Unsupported,
                else => err,
            };
        }
        pub fn probePrefix(self: *@This(), key: []const u8, length: usize) ![]const u8 {
            const physical = try self.physicalKey(key);
            defer self.alloc.free(physical);
            return self.physical.probePrefix(physical, length) catch |err| switch (err) {
                error.Unsupported => (try record.cachedRange(&self.physical, self.alloc, self.group, key, 0, length)) orelse error.Unsupported,
                else => err,
            };
        }
        pub fn close(self: *@This()) void {
            self.physical.close();
        }
    };
    fn prefixPage(ptr: *anyopaque, alloc: A, prefix: []const u8, after: ?[]const u8, length: usize) ![]erased.Entry {
        const self = cast(ptr);
        if (!std.mem.startsWith(u8, prefix, record.session_prefix)) return error.Unsupported;
        const physical_prefix = try record.keyAlloc(alloc, self.group, prefix);
        defer alloc.free(physical_prefix);
        const physical_after = if (after) |key| try record.keyAlloc(alloc, self.group, key) else null;
        defer if (physical_after) |key| alloc.free(key);
        const rows = try self.physical.readPrefixPage(alloc, physical_prefix, physical_after, length);
        for (rows) |*row| {
            if (!std.mem.startsWith(u8, row.key, physical_prefix)) return error.InvalidTransactionSessionRecord;
            row.key = row.key[self.prefix.len..];
        }
        return rows;
    }

    fn countPrefix(ptr: *anyopaque, prefix: []const u8) !u64 {
        const self = cast(ptr);
        const a = self.arena.child_allocator;
        if (!std.mem.startsWith(u8, prefix, record.session_prefix)) {
            var logical = try cursor(a, ptr);
            defer logical.close();
            return logical.countPrefix(prefix);
        }
        // A session-record prefix cannot include any hidden metadata indexes.
        const physical = try record.keyAlloc(a, self.group, prefix);
        defer a.free(physical);
        return self.physical.countPrefix(physical);
    }
    fn cursor(a: A, ptr: *anyopaque) !erased.Cursor {
        return Cursor.create(a, cast(ptr), null);
    }
};
const Write = struct {
    read: *Read,
    term: ?u64,
    epoch: u64,
    context: RoutingContext,
    refs: std.atomic.Value(usize) = .init(1),
    scanned: bool = false,
    owned_bytes: usize = 0,
    owned_limit: usize = record.max_bytes,
    changes: std.ArrayList(record.Change) = .empty,
    // Keep small transactions allocation-free for lookup. Large roster
    // writes revisit every key at least twice. Store positions so growing
    // the ordered change list never invalidates the index.
    positions: std.StringHashMapUnmanaged(usize) = .empty,
    fn cast(ptr: *anyopaque) *Write {
        return @ptrCast(@alignCast(ptr));
    }
    fn abort(a: A, ptr: *anyopaque) void {
        const self = cast(ptr);
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        self.read.destroy(a);
        a.destroy(self);
    }
    fn find(self: *Write, key: []const u8) ?*record.Change {
        if (self.positions.count() != 0) {
            const i = self.positions.get(key) orelse return null;
            return &self.changes.items[i];
        }
        for (self.changes.items) |*change| if (std.mem.eql(u8, change.key, key)) return change;
        return null;
    }
    fn observe(self: *Write, key: []const u8) !*record.Change {
        if (self.find(key)) |change| return change;
        if (self.changes.items.len >= record.max_operations) return error.TransactionTooLarge;
        if (key.len == 0 or key.len > 512 or record.internalKey(key)) return error.InvalidTransactionSessionRecord;
        const a = self.read.arena.allocator();
        const actual = Read.get(self.read, key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        // The physical read owns observed values until the write closes.
        const expected = actual;
        var value = expected;
        if (std.mem.eql(u8, key, record.count_key)) {
            // A legacy writer can change membership without touching the
            // counter. Fence the epoch and rebuild a stale count in this cut.
            self.scanned = true;
            if (expected != null and !try record.countIsCurrent(&self.read.physical, a, self.read.group, self.epoch)) value = null;
        }
        const i = self.changes.items.len;
        if (i >= record.linear_lookup_limit) {
            try self.positions.ensureTotalCapacity(a, @intCast(i + 1));
            if (self.positions.count() == 0) {
                for (self.changes.items, 0..) |change, j| self.positions.putAssumeCapacity(change.key, j);
            }
        }
        const owned_key = try self.own(key);
        try self.changes.append(a, .{ .key = owned_key, .expected = expected, .value = value, .observation_only = true });
        if (i >= record.linear_lookup_limit) self.positions.putAssumeCapacity(owned_key, i);
        return &self.changes.items[i];
    }
    fn own(self: *Write, bytes: []const u8) ![]const u8 {
        if (bytes.len > self.owned_limit -| self.owned_bytes) return error.TransactionTooLarge;
        const copy = try self.read.arena.allocator().dupe(u8, bytes);
        self.owned_bytes += bytes.len;
        return copy;
    }
    fn get(ptr: *anyopaque, key: []const u8) ![]const u8 {
        return (try cast(ptr).observe(key)).value orelse error.NotFound;
    }
    fn put(ptr: *anyopaque, key: []const u8, value: []const u8) !void {
        const self = cast(ptr);
        const change = try self.observe(key);
        if (std.mem.startsWith(u8, key, record.session_prefix) and change.expected != null and
            value.len <= record.max_bytes + record.max_receipt_growth and value.len <= change.expected.?.len +| record.max_receipt_growth and
            value.len > record.max_bytes -| self.owned_bytes)
        {
            self.owned_limit = record.max_bytes + record.max_receipt_growth;
        }
        change.value = try self.own(value);
        change.observation_only = false;
    }
    fn delete(ptr: *anyopaque, key: []const u8) !void {
        const change = try cast(ptr).observe(key);
        change.value = null;
        change.observation_only = false;
    }
    fn countPrefix(ptr: *anyopaque, prefix: []const u8) !u64 {
        const self = cast(ptr);
        self.scanned = true;
        // The session namespace cannot overlap the hidden physical indexes.
        if (!std.mem.startsWith(u8, prefix, record.session_prefix)) {
            var merged = try cursor(self.read.arena.child_allocator, ptr);
            defer merged.close();
            return merged.countPrefix(prefix);
        }
        var total = try Read.countPrefix(self.read, prefix);
        for (self.changes.items) |change| {
            if (!std.mem.startsWith(u8, change.key, prefix)) continue;
            if (change.expected == null and change.value != null) total += 1;
            if (change.expected != null and change.value == null) total -= 1;
        }
        return total;
    }
    fn cursor(a: A, ptr: *anyopaque) !erased.Cursor {
        const self = cast(ptr);
        self.scanned = true;
        return Cursor.create(a, self.read, self);
    }
    fn encodeChanges(self: *Write) ![]const u8 {
        const a = self.read.arena.allocator();
        const epoch = if (self.scanned) self.epoch else null;
        const changes = if (self.scanned) filtered: {
            var writes: std.ArrayList(record.Change) = .empty;
            for (self.changes.items) |change| {
                if (!change.observation_only) try writes.append(a, change);
            }
            break :filtered writes.items;
        } else self.changes.items;
        return record.encode(a, .{ .changes = changes, .scan_epoch = epoch }) catch |err| {
            if (err != error.TransactionTooLarge) return err;
            const compact = try a.dupe(record.Change, changes);
            const Digest = std.crypto.hash.Blake3;
            for (compact) |*change| {
                const previous = change.expected orelse continue;
                if (!std.mem.startsWith(u8, change.key, record.session_prefix) or previous.len <= Digest.digest_length) continue;
                const digest = try a.alloc(u8, Digest.digest_length);
                Digest.hash(previous, digest[0..Digest.digest_length], .{});
                change.expected = digest;
                change.expected_is_digest = true;
            }
            return record.encode(a, .{ .changes = compact, .scan_epoch = epoch }) catch |compact_err| {
                if (compact_err != error.TransactionTooLarge) return compact_err;
                for (compact, changes) |*change, original| {
                    if (!change.expected_is_digest) continue;
                    const replacement = original.value orelse continue;
                    if (try record.receiptSplice(a, original.expected.?, replacement)) |patch| {
                        change.value = patch;
                        change.value_is_splice = true;
                    }
                }
                return record.encode(a, .{ .changes = compact, .scan_epoch = epoch });
            };
        };
    }

    fn stillCurrent(self: *Write) !bool {
        const host = self.read.store.host;
        if (self.read.owner) |owner| {
            // Every nonempty transaction goes through the conditional compare
            // below, including a compare with only observation keys.
            if (self.changes.items.len != 0) return true;
            return host.owned.?.current(host.ptr, owner, self.context);
        }
        if (host.term) |read_term| return try read_term(host.ptr, self.context) == self.term;
        return true;
    }

    fn commit(a: A, ptr: *anyopaque) !void {
        const self = cast(ptr);
        if (self.refs.load(.acquire) != 1) return error.TransactionCursorActive;
        const store = self.read.store;
        // No session change has been submitted while validating this fence.
        const current = self.stillCurrent() catch |err| switch (err) {
            error.NotLeader => return error.SessionWriteNotLeaderBeforeProposal,
            error.OutOfMemory => return error.SessionWriteOutOfMemoryBeforeProposal,
            else => return if (@import("authority.zig").isRetryableError(err)) error.SessionWriteUnavailableBeforeProposal else err,
        };
        if (!current) return error.SessionWriteNotLeaderBeforeProposal;
        if (self.changes.items.len != 0) {
            const bytes = self.encodeChanges() catch |err| return switch (err) {
                error.OutOfMemory => error.SessionWriteOutOfMemoryBeforeProposal,
                else => err,
            };
            if (bytes.len > store.max_compare_bytes) return error.TransactionTooLarge;
            try self.context.ensureActive();
            var submitted = false;
            const proposed = if (store.host.remote) |remote|
                remote.compare(store.host.ptr, bytes, self.read.cut.?.identity, &submitted, self.context)
            else if (store.host.owned) |owned|
                owned.compare(store.host.ptr, bytes, self.read.owner.?, &submitted, self.context)
            else
                store.host.propose.?(store.host.ptr, bytes, self.term.?, &submitted, self.context);
            const applied = proposed catch |err| {
                if (submitted) {
                    std.log.warn("transaction session proposal outcome unavailable err={s}", .{@errorName(err)});
                    return error.SessionWriteOutcomeUnknown;
                }
                return switch (err) {
                    error.NotLeader => error.SessionWriteNotLeaderBeforeProposal,
                    error.OutOfMemory => error.SessionWriteOutOfMemoryBeforeProposal,
                    error.TransactionTooLarge, error.DeadlineExceeded, error.Canceled => err,
                    else => error.SessionWriteUnavailableBeforeProposal,
                };
            };
            if (!applied) return error.SessionLeaseLost;
        }
        abort(a, ptr);
    }
};
const Cursor = struct {
    a: A,
    read: *Read,
    write: ?*Write,
    physical: erased.Cursor,
    key: std.ArrayList(u8) = .empty,
    seek: std.ArrayList(u8) = .empty,
    at_row: bool = false,
    fn cast(ptr: *anyopaque) *Cursor {
        return @ptrCast(@alignCast(ptr));
    }
    fn create(a: A, read: *Read, write: ?*Write) !erased.Cursor {
        const self = try a.create(Cursor);
        errdefer a.destroy(self);
        self.* = .{ .a = a, .read = read, .write = write, .physical = try read.physical.openCursor() };
        if (write) |w| {
            _ = w.refs.fetchAdd(1, .monotonic);
        } else {
            _ = read.refs.fetchAdd(1, .monotonic);
        }
        return .{ .allocator = a, .ptr = self, .vtable = &.{ .close = close, .first = first, .last = last, .next = next, .prev = prev, .seek_at_or_after = after, .seek_at_or_before = before, .set_keys_only = setKeysOnly } };
    }
    fn setKeysOnly(ptr: *anyopaque) void {
        cast(ptr).physical.setKeysOnly();
    }
    fn close(a: A, ptr: *anyopaque) void {
        const self = cast(ptr);
        self.physical.close();
        if (self.write) |w| Write.abort(self.read.arena.child_allocator, w) else self.read.destroy(a);
        self.key.deinit(a);
        self.seek.deinit(a);
        a.destroy(self);
    }
    fn eligible(key: []const u8, bound: ?[]const u8, forward: bool, inclusive: bool) bool {
        const requested = bound orelse return true;
        const order = std.mem.order(u8, key, requested);
        return (inclusive and order == .eq) or order == @as(std.math.Order, if (forward) .gt else .lt);
    }
    fn position(self: *Cursor, bound: ?[]const u8, forward: bool, inclusive: bool) !?erased.Entry {
        self.seek.clearRetainingCapacity();
        try self.seek.appendSlice(self.a, self.read.prefix);
        if (bound) |key| try self.seek.appendSlice(self.a, key) else if (!forward) self.seek.items[self.seek.items.len - 1] += 1;
        const base = if (forward) try self.physical.seekAtOrAfter(self.seek.items) else try self.physical.seekAtOrBefore(self.seek.items);
        return self.project(base, bound, forward, inclusive);
    }

    fn project(self: *Cursor, initial: ?erased.Entry, bound: ?[]const u8, forward: bool, inclusive: bool) !?erased.Entry {
        var base = initial;
        while (base) |entry| {
            if (!std.mem.startsWith(u8, entry.key, self.read.prefix)) {
                // An inclusive reverse seek may initially land on the first
                // key after this namespace. Step back into its own range.
                if (!forward and std.mem.order(u8, entry.key, self.read.prefix) == .gt) {
                    base = try self.physical.prev();
                    continue;
                }
                base = null;
                break;
            }
            const key = entry.key[self.read.prefix.len..];
            if (std.mem.startsWith(u8, key, record.cache_namespace)) {
                self.seek.clearRetainingCapacity();
                try self.seek.appendSlice(self.a, self.read.prefix);
                try self.seek.appendSlice(self.a, record.cache_namespace);
                // The reserved prefix ends in '/'. Its predecessor/successor
                // bound skips all derived entries in a single seek.
                if (forward) self.seek.items[self.seek.items.len - 1] += 1;
                base = if (forward) try self.physical.seekAtOrAfter(self.seek.items) else try self.physical.seekAtOrBefore(self.seek.items);
                if (!forward and base != null and std.mem.eql(u8, base.?.key, self.seek.items)) base = try self.physical.prev();
                continue;
            }
            if (!record.internalKey(key) and eligible(key, bound, forward, inclusive) and (self.write == null or self.write.?.find(key) == null)) break;
            base = if (forward) try self.physical.next() else try self.physical.prev();
        }
        var selected: ?erased.Entry = if (base) |entry| .{ .key = entry.key[self.read.prefix.len..], .value = entry.value } else null;
        if (self.write) |write| for (write.changes.items) |change| {
            const value = change.value orelse continue;
            if (!eligible(change.key, bound, forward, inclusive)) continue;
            if (selected == null or std.mem.order(u8, change.key, selected.?.key) == @as(std.math.Order, if (forward) .lt else .gt)) selected = .{ .key = change.key, .value = value };
        };
        self.at_row = selected != null;
        const entry = selected orelse return null;
        self.key.clearRetainingCapacity();
        try self.key.appendSlice(self.a, entry.key);
        return .{ .key = self.key.items, .value = entry.value };
    }
    fn first(ptr: *anyopaque) !?erased.Entry {
        return cast(ptr).position(null, true, true);
    }
    fn last(ptr: *anyopaque) !?erased.Entry {
        return cast(ptr).position(null, false, true);
    }
    fn next(ptr: *anyopaque) !?erased.Entry {
        const self = cast(ptr);
        if (self.write == null and self.at_row) return self.project(try self.physical.next(), null, true, true);
        return self.position(self.key.items, true, false);
    }
    fn prev(ptr: *anyopaque) !?erased.Entry {
        const self = cast(ptr);
        if (self.write == null and self.at_row) return self.project(try self.physical.prev(), null, false, true);
        return self.position(self.key.items, false, false);
    }
    fn after(ptr: *anyopaque, key: []const u8) !?erased.Entry {
        return cast(ptr).position(key, true, true);
    }
    fn before(ptr: *anyopaque, key: []const u8) !?erased.Entry {
        return cast(ptr).position(key, false, true);
    }
};
test "replicated session adapter retains cuts with one ownership read and a fenced compare" {
    const Fixture = struct {
        physical: *erased.Store,
        token: WorkToken = .{ .group = 7, .node = 2, .generation = 5, .incarnation = @splat(8), .engine = .quepaxa },
        opens: usize = 0,
        checks: usize = 0,
        compares: usize = 0,
        submissions: usize = 0,
        lose_ack: bool = false,

        fn open(ptr: *anyopaque, _: A, _: RoutingContext) !Host.OwnedSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.opens += 1;
            return .{ .txn = try self.physical.beginRead(), .owner = self.token };
        }

        fn current(ptr: *anyopaque, expected: WorkToken, _: RoutingContext) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.checks += 1;
            return std.meta.eql(self.token, expected);
        }

        fn compare(ptr: *anyopaque, bytes: []const u8, expected: WorkToken, submitted: *bool, _: RoutingContext) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.compares += 1;
            if (!std.meta.eql(self.token, expected)) return error.NotLeader;
            submitted.* = true;
            self.submissions += 1;
            var txn = try self.physical.beginWrite();
            const applied = apply: {
                errdefer txn.abort();
                const matched = try record.apply(&txn, std.testing.allocator, expected.group, bytes);
                try txn.commit();
                break :apply matched;
            };
            if (self.lose_ack) return error.MetadataSnapshotUnavailable;
            return applied;
        }
    };
    const a = std.testing.allocator;
    var backend = local.storage_mem_backend.Backend.init(a, .{});
    defer backend.close();
    var physical = try backend.runtimeStore(a, .{ .name = "metadata" });
    defer physical.deinit();
    var fixture: Fixture = .{ .physical = &physical };
    var store: Store = .{ .host = .{
        .ptr = &fixture,
        .owned = .{ .open = Fixture.open, .current = Fixture.current, .compare = Fixture.compare },
    }, .group = 7 };
    var logical = store.runtime(a);
    defer logical.deinit();
    {
        var txn = try logical.beginWrite();
        errdefer txn.abort();
        try txn.put("receipt", "accepted");
        try txn.commit();
    }
    try std.testing.expectEqual(@as(usize, 1), fixture.opens);
    try std.testing.expectEqual(@as(usize, 1), fixture.compares);
    try std.testing.expectEqual(@as(usize, 0), fixture.checks);
    {
        var txn = try logical.beginWrite();
        defer txn.abort();
        try txn.put("receipt", "stale");
        // Another node acquired ownership, then this node acquired it again.
        fixture.token.generation += 2;
        try std.testing.expectError(error.SessionWriteNotLeaderBeforeProposal, txn.commit());
        try std.testing.expectEqual(@as(usize, 1), fixture.submissions);
    }
    {
        const before_restore = fixture.token;
        var txn = try logical.beginWrite();
        fixture.token.incarnation[0] += 1;
        try std.testing.expectError(error.SessionWriteNotLeaderBeforeProposal, txn.commit());
        try std.testing.expectEqual(@as(usize, 1), fixture.checks);
        txn.abort();
        try std.testing.expectError(error.NotLeader, Store.writeControlled(&store, a, .{ .metadata_work = before_restore }, &.{}));
    }
    {
        var txn = try logical.beginWrite();
        defer txn.abort();
        try std.testing.expectEqualStrings("accepted", try txn.get("receipt"));
        try txn.put("receipt", "lost reply");
        fixture.lose_ack = true;
        try std.testing.expectError(error.SessionWriteOutcomeUnknown, txn.commit());
        try std.testing.expectEqual(@as(usize, 2), fixture.submissions);
        try std.testing.expectEqual(@as(usize, 3), fixture.compares);
    }
    var read = try logical.beginRead();
    defer read.abort();
    try std.testing.expectEqualStrings("lost reply", try read.get("receipt"));
}

test "replicated session adapter retains cuts, merges cursors, fences terms and handles lost acknowledgements" {
    const Fixture = struct {
        physical: *erased.Store,
        current_term: u64 = 1,
        term_error: ?anyerror = null,
        submissions: usize = 0,
        reject_before_proposal: ?anyerror = null,
        lose_ack: ?anyerror = null,
        last_frame: u8 = 0,
        fn cast(ptr: *anyopaque) *@This() {
            return @ptrCast(@alignCast(ptr));
        }
        fn read(ptr: *anyopaque, _: A) !erased.ReadTxn {
            return cast(ptr).physical.beginRead();
        }
        fn term(ptr: *anyopaque, _: RoutingContext) !?u64 {
            if (cast(ptr).term_error) |err| return err;
            return cast(ptr).current_term;
        }
        fn propose(ptr: *anyopaque, bytes: []const u8, expected: u64, submitted: *bool, _: RoutingContext) !bool {
            const self = cast(ptr);
            if (self.current_term != expected) return error.NotLeader;
            if (self.reject_before_proposal) |err| return err;
            self.last_frame = bytes[0];
            submitted.* = true;
            self.submissions += 1;
            var txn = try self.physical.beginWrite();
            var active = true;
            defer if (active) txn.abort();
            const applied = try record.apply(&txn, std.testing.allocator, 7, bytes);
            try txn.commit();
            active = false;
            if (self.lose_ack) |err| return err;
            return applied;
        }
    };
    const a = std.testing.allocator;
    var backend = local.storage_mem_backend.Backend.init(a, .{});
    defer backend.close();
    var physical = try backend.runtimeStore(a, .{ .name = "metadata" });
    defer physical.deinit();
    var fixture: Fixture = .{ .physical = &physical };
    var owner: Store = .{ .host = .{ .ptr = &fixture, .read = Fixture.read, .term = Fixture.term, .propose = Fixture.propose }, .group = 7 };
    var logical = owner.runtime(a);
    defer logical.deinit();
    {
        var txn = try logical.beginWrite();
        errdefer txn.abort();
        try txn.put("receipt", "pending");
        try txn.put("lease", "owner:1");
        try txn.commit();
    }
    var retained = try logical.beginRead();
    defer retained.abort();
    {
        var txn = try logical.beginWrite();
        errdefer txn.abort();
        try txn.delete("lease");
        try txn.put("receipt", "committed");
        try txn.put("z", "last");
        var cursor = try txn.openCursor();
        {
            defer cursor.close();
            try std.testing.expectEqualStrings("receipt", (try cursor.first()).?.key);
            try std.testing.expectEqualStrings("committed", (try cursor.seekAtOrAfter("receipt")).?.value);
            try std.testing.expectEqualStrings("z", (try cursor.next()).?.key);
            try std.testing.expect((try cursor.next()) == null);
            try std.testing.expectEqualStrings("z", (try cursor.last()).?.key);
            try std.testing.expectEqualStrings("receipt", (try cursor.prev()).?.key);
            try std.testing.expect((try cursor.prev()) == null);
        }
        try txn.commit();
    }
    try std.testing.expectEqualStrings("pending", try retained.get("receipt"));
    {
        var txn = try logical.beginWrite();
        try txn.put("receipt", "must not commit");
        fixture.current_term = 2;
        try std.testing.expectError(error.SessionWriteNotLeaderBeforeProposal, txn.commit());
        txn.abort();
    }
    for ([_]anyerror{ error.MetadataSnapshotUnavailable, error.MetadataSnapshotHeadMismatch, error.MetadataLinearizableReadTimeout }) |err| {
        var txn = try logical.beginWrite();
        defer txn.abort();
        try txn.put("receipt", "must not commit");
        fixture.term_error = err;
        defer fixture.term_error = null;
        const before = fixture.submissions;
        try std.testing.expectError(error.SessionWriteUnavailableBeforeProposal, txn.commit());
        try std.testing.expectEqual(before, fixture.submissions);
    }
    {
        var txn = try logical.beginWrite();
        defer txn.abort();
        try txn.put("receipt", "must not commit");
        fixture.reject_before_proposal = error.TransactionTooLarge;
        defer fixture.reject_before_proposal = null;
        try std.testing.expectError(error.TransactionTooLarge, txn.commit());
    }
    for ([_]anyerror{ error.DeadlineExceeded, error.ReadSlotUnavailable, error.MetadataSnapshotUnavailable }, [_][]const u8{ "deadline", "quorum repair", "acknowledgement lost" }) |err, value| {
        var txn = try logical.beginWrite();
        try txn.put("receipt", value);
        fixture.lose_ack = err;
        const before = fixture.submissions;
        try std.testing.expectError(error.SessionWriteOutcomeUnknown, txn.commit());
        try std.testing.expectEqual(before + 1, fixture.submissions);
        txn.abort();
        fixture.lose_ack = null;
    }
    {
        var read = try logical.beginRead();
        var cursor = read.openCursor() catch |err| {
            read.abort();
            return err;
        };
        read.abort();
        defer cursor.close();
        try std.testing.expectEqualStrings("acknowledgement lost", (try cursor.seekAtOrAfter("receipt")).?.value);
    }
    {
        var txn = try logical.beginWrite();
        var cursor = txn.openCursor() catch |err| {
            txn.abort();
            return err;
        };
        defer cursor.close();
        try std.testing.expectError(error.TransactionCursorActive, txn.commit());
        txn.abort();
        try std.testing.expectEqualStrings("receipt", (try cursor.first()).?.key);
    }
    {
        const one = std.mem.toBytes(std.mem.nativeToLittle(u64, 1));
        var seed = try logical.beginWrite();
        errdefer seed.abort();
        try seed.put(record.count_key, &one);
        try seed.commit();
    }
    {
        var legacy = try logical.beginWrite();
        errdefer legacy.abort();
        try legacy.put(record.session_prefix ++ "legacy", "session");
        try std.testing.expectEqual(@as(u64, 1), try legacy.countPrefix(record.session_prefix));
        try legacy.commit();
    }
    {
        var read = try logical.beginRead();
        defer read.abort();
        try std.testing.expectEqual(@as(u64, 1), try read.countPrefix(record.session_prefix));
        try std.testing.expectEqual(@as(u64, 0), try retained.countPrefix(record.session_prefix));
        var overlay = try logical.beginWrite();
        defer overlay.abort();
        try overlay.put(record.session_prefix ++ "legacy", "updated");
        try std.testing.expectEqual(@as(u64, 1), try overlay.countPrefix(record.session_prefix));
        try overlay.delete(record.session_prefix ++ "legacy");
        try std.testing.expectEqual(@as(u64, 0), try overlay.countPrefix(record.session_prefix));
        try overlay.put(record.session_prefix ++ "new", "created");
        try std.testing.expectEqual(@as(u64, 1), try overlay.countPrefix(record.session_prefix));
    }
    {
        var repair = try logical.beginWrite();
        errdefer repair.abort();
        try std.testing.expectError(error.NotFound, repair.get(record.count_key));
        const two = std.mem.toBytes(std.mem.nativeToLittle(u64, 2));
        try repair.put(record.count_key, &two);
        try repair.commit();
    }
    {
        var txn = try logical.beginWrite();
        defer txn.abort();
        _ = try txn.countPrefix("receipt");
        // The desired value already matches, but the epoch no longer does.
        try txn.put("receipt", "acknowledgement lost");
        var remote = try physical.beginWrite();
        var remote_open = true;
        defer if (remote_open) remote.abort();
        const epoch_key = try record.keyAlloc(a, 7, record.epoch_key);
        defer a.free(epoch_key);
        const epoch = std.mem.readInt(u64, (try remote.get(epoch_key))[0..8], .little);
        var next_epoch: [8]u8 = undefined;
        std.mem.writeInt(u64, &next_epoch, epoch + 1, .little);
        try remote.put(epoch_key, &next_epoch);
        try remote.commit();
        remote_open = false;
        try std.testing.expectError(error.SessionLeaseLost, txn.commit());
    }
    var current = try logical.beginRead();
    defer current.abort();
    try std.testing.expectEqualStrings("acknowledgement lost", try current.get("receipt"));
    try std.testing.expectEqualStrings("pending", try retained.get("receipt"));
    {
        var txn = try logical.beginWrite();
        try txn.put("receipt", "stale owner");
        var remote = try physical.beginWrite();
        const key = try record.keyAlloc(a, 7, "receipt");
        defer a.free(key);
        try remote.put(key, "new owner");
        try remote.commit();
        try std.testing.expectError(error.SessionLeaseLost, txn.commit());
        txn.abort();
    }
    {
        const key = record.session_prefix ++ "legacy-large";
        const payload = try a.alloc(u8, record.max_bytes / 2 + 1);
        defer a.free(payload);
        @memset(payload, 'x');
        {
            var txn = try logical.beginWrite();
            errdefer txn.abort();
            try txn.put(key, payload);
            try txn.commit();
            try std.testing.expectEqual(@as(u8, 1), fixture.last_frame);
        }
        {
            var probe = try logical.beginProbe();
            defer probe.abort();
            try std.testing.expect(try probe.contains(key));
            try std.testing.expect(!try probe.contains(key ++ "-absent"));
        }
        {
            var txn = try logical.beginWrite();
            errdefer txn.abort();
            try std.testing.expectEqual(payload.len, (try txn.get(key)).len);
            _ = try txn.countPrefix("recovery-marker");
            try txn.put("recovery-marker", &.{});
            try txn.commit();
            // Epoch-fenced reads do not carry receipt bytes in the frame.
            try std.testing.expectEqual(@as(u8, 1), fixture.last_frame);
        }
        {
            var txn = try logical.beginWrite();
            errdefer txn.abort();
            payload[payload.len - 1] = 'y';
            try txn.put(key, payload);
            try txn.commit();
            try std.testing.expectEqual(@as(u8, 3), fixture.last_frame);
        }
    }
    {
        const key = record.session_prefix ++ "legacy-near-limit";
        const prefix = "{\"id\":1,\"execution_plan\":\"";
        const end = "\"}";
        const payload = try a.alloc(u8, record.max_bytes - 512);
        defer a.free(payload);
        @memset(payload, 'x');
        @memcpy(payload[0..prefix.len], prefix);
        @memcpy(payload[payload.len - end.len ..], end);
        {
            var txn = try logical.beginWrite();
            errdefer txn.abort();
            try txn.put(key, payload);
            try txn.commit();
        }
        const replacement = try a.alloc(u8, record.max_bytes + 1);
        defer a.free(replacement);
        @memcpy(replacement[0 .. payload.len - end.len], payload[0 .. payload.len - end.len]);
        @memset(replacement[payload.len - end.len ..], 'y');
        @memcpy(replacement[replacement.len - end.len ..], end);
        {
            var txn = try logical.beginWrite();
            errdefer txn.abort();
            try txn.put(key, replacement);
            try txn.put("lease-update", "owner:2");
            try txn.commit();
            try std.testing.expectEqual(@as(u8, 4), fixture.last_frame);
        }
        var read = try logical.beginRead();
        defer read.abort();
        try std.testing.expectEqualSlices(u8, replacement, try read.get(key));
    }
    {
        // Cross the linear lookup limit and grow the change array several
        // times. Repeated writes must reuse the original observation.
        var txn = try logical.beginWrite();
        errdefer txn.abort();
        var buf: [32]u8 = undefined;
        for (0..256) |i| try txn.put(try std.fmt.bufPrint(&buf, "bulk/{d}", .{i}), "first");
        for (0..256) |i| {
            const key = try std.fmt.bufPrint(&buf, "bulk/{d}", .{255 - i});
            try std.testing.expectEqualStrings("first", try txn.get(key));
            try txn.put(key, "last");
        }
        try txn.commit();
        var read = try logical.beginRead();
        defer read.abort();
        try std.testing.expectEqualStrings("last", try read.get("bulk/0"));
        try std.testing.expectEqualStrings("last", try read.get("bulk/255"));
    }
}

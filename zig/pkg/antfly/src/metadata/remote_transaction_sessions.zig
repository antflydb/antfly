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

//! Data API transaction sessions stored in the replicated metadata catalog.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const erased = local.storage_backend_erased;
const Context = local.api_operation.RequestContext;
const sessions = @import("../api/transactions.zig");
const catalog = @import("../system_catalog/server_call.zig");
const record = @import("transaction_session_record.zig");
const adapter = @import("transaction_session_store.zig");
const wire = @import("transaction_session_wire.zig");
const A = std.mem.Allocator;

pub const Runtime = struct {
    pub const max_compare_bytes = wire.max_compare_bytes;
    source: Source,
    adapter_store: adapter.Store,
    store: erased.Store,
    durable: sessions.DurableSessionStore,

    pub const Source = struct {
        ptr: *anyopaque,
        call: *const fn (*anyopaque, A, Context, catalog.Call) anyerror![]u8,
    };

    pub fn init(self: *Runtime, a: A, source: Source) void {
        self.source = source;
        self.adapter_store = .{
            .host = .{ .ptr = self, .remote = .{ .open = open, .compare = compare, .contains = Read.contains } },
            .max_compare_bytes = max_compare_bytes,
        };
        self.store = self.adapter_store.runtime(a);
        self.durable = sessions.DurableSessionStore.initRuntime(a, &self.store);
        self.durable.routing_access = .{
            .ptr = &self.adapter_store,
            .vtable = &.{ .read = adapter.Store.readControlled, .write = adapter.Store.writeControlled, .get_owned = getOwned },
        };
    }

    pub fn deinit(self: *Runtime) void {
        self.durable.deinitVolatilePayloads();
        self.store.deinit();
        self.* = undefined;
    }

    fn call(self: *Runtime, a: A, original: Context, input: catalog.Call) ![]u8 {
        var request = original;
        request.setting_admin = true;
        request.sql_command_fence = null;
        request.sql_completion = null;
        return self.source.call(self.source.ptr, a, request, input);
    }

    fn getOwned(ptr: *anyopaque, a: A, context: Context, key: []const u8) !?[]u8 {
        const store: *adapter.Store = @ptrCast(@alignCast(ptr));
        const self: *Runtime = @ptrCast(@alignCast(store.host.ptr));
        const encoded = try wire.encodeBytes(a, key);
        defer a.free(encoded);
        const response = try self.call(a, context, .{ .transaction_session_read = .{ .selection = .{ .get = encoded } } });
        defer a.free(response);
        const value = try record_reader.parseFromSlice(wire.ReadResult, a, response, .{});
        defer value.deinit();
        const identity = value.value.cut.identity;
        if (identity.group == 0 or std.mem.allEqual(u8, &identity.incarnation, 0))
            return error.InvalidTransactionSessionRecord;
        return Read.decodePoint(a, value.value, encoded);
    }

    fn open(ptr: *anyopaque, a: A, context: Context, keys: []const []const u8) !adapter.Host.Snapshot {
        const self: *Runtime = @ptrCast(@alignCast(ptr));
        if (keys.len > wire.max_open_keys) return error.InvalidTransactionSessionRecord;
        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        const encoded = try scratch.allocator().alloc([]const u8, keys.len);
        for (keys, encoded) |key, *dest| dest.* = try wire.encodeBytes(scratch.allocator(), key);
        const response = try self.call(a, context, .{ .transaction_session_read = .{
            .selection = if (keys.len == 0) .epoch else .{ .open_keys = encoded },
        } });
        defer a.free(response);
        const value = try record_reader.parseFromSlice(wire.ReadResult, a, response, .{});
        defer value.deinit();
        const cut = value.value.cut;
        if (cut.identity.group == 0 or std.mem.allEqual(u8, &cut.identity.incarnation, 0) or value.value.entry != null or value.value.count != null or value.value.page != null)
            return error.InvalidTransactionSessionRecord;
        const points = value.value.points orelse &.{};
        if (points.len != keys.len) return error.InvalidTransactionSessionRecord;
        const read = try a.create(Read);
        read.* = .{ .runtime = self, .context = context, .cut = cut, .arena = .init(a) };
        errdefer Read.abort(a, read);
        const owned = read.arena.allocator();
        const inputs = try owned.alloc(wire.ReadResult.Point, keys.len);
        var remaining: usize = record.max_bytes;
        for (points, encoded, keys, inputs) |point, expected, key, *input| {
            if (!std.mem.eql(u8, point.key, expected)) return error.InvalidTransactionSessionRecord;
            input.* = .{
                .key = try owned.dupe(u8, key),
                .value = if (point.value) |bytes| try wire.decodeBytes(owned, bytes, remaining) else null,
            };
            if (input.value) |bytes| remaining -= bytes.len;
        }
        read.inputs = inputs;
        return .{ .txn = .{ .allocator = a, .ptr = read, .vtable = &Read.vtable }, .cut = cut };
    }

    // The forwarding cap can expire while the parent SQL operation still
    // has time. Only a known refusal before submission allows the guarded
    // writer to reopen its view. Never renew a caller deadline here.
    fn compareFailure(caller: Context, limit: u64, submitted: bool, err: anyerror) anyerror {
        if (submitted or err != error.DeadlineExceeded or (caller.deadline_ns orelse 0) <= limit) return err;
        caller.ensureActive() catch |reason| return reason;
        return error.SessionWriteUnavailableBeforeProposal;
    }

    fn compare(ptr: *anyopaque, bytes: []const u8, identity: wire.Identity, submitted: *bool, context: Context) !bool {
        const self: *Runtime = @ptrCast(@alignCast(ptr));
        const a = self.store.allocator;
        const frame = try wire.encodeBytes(a, bytes);
        defer a.free(frame);
        // Keep the exact compare (including the original incarnation and
        // expected values) across one fresh discovery pass. Only an explicit
        // pre-proposal refusal permits replay. A lost reply is terminal.
        const caller = try context.platformDeadline();
        var request = caller;
        const budget_ns = @as(u64, @import("../api/raft_mutation_forwarding.zig").max_remaining_ms) * std.time.ns_per_ms;
        const limit = @import("antfly_platform").time.monotonicNs() +| budget_ns;
        request.deadline_ns = @min(request.deadline_ns orelse limit, limit);
        request.deadline_io = null;
        request.sql_completion_submission = submitted;
        const input: catalog.Call = .{ .transaction_session_compare = .{ .identity = identity, .frame = frame } };
        var retried = false;
        const response = while (true) {
            request.ensureActive() catch |err| return compareFailure(caller, limit, submitted.*, err);
            break self.call(a, request, input) catch |err| {
                if (err == error.MetadataMutationOutcomeUnknown) submitted.* = true;
                if (err != error.NotLeader or submitted.* or retried)
                    return compareFailure(caller, limit, submitted.*, err);
                retried = true;
                continue;
            };
        };
        defer a.free(response);
        if (std.mem.eql(u8, response, "true")) return true;
        if (std.mem.eql(u8, response, "false")) return false;
        submitted.* = true;
        return error.InvalidTransactionSessionRecord;
    }
};

const Read = struct {
    runtime: *Runtime,
    context: Context,
    cut: wire.Cut,
    inputs: []const wire.ReadResult.Point = &.{},
    arena: std.heap.ArenaAllocator,
    refs: std.atomic.Value(usize) = .init(1),

    const vtable: erased.ReadTxn.VTable = .{ .abort = abort, .get = get, .open_cursor = cursor, .open_read_scope = scope, .count_prefix = count, .read_prefix_page = prefixPage };

    fn cast(ptr: *anyopaque) *Read {
        return @ptrCast(@alignCast(ptr));
    }

    fn abort(a: A, ptr: *anyopaque) void {
        const self = cast(ptr);
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        self.arena.deinit();
        a.destroy(self);
    }

    fn query(self: *const Read, a: A, selection: @FieldType(wire.Read, "selection")) !std.json.Parsed(wire.ReadResult) {
        // Endpoint affinity can change between opening the quorum cut and
        // reading a key. A lagging projection cannot prove lease loss. Ask
        // for one quorum read, accepting only the original exact cut.
        const local_read = try self.fetch(a, .{ .cut = self.cut, .selection = selection });
        if (local_read.value.cut.epoch == self.cut.epoch) return local_read;
        defer local_read.deinit();
        if (local_read.value.cut.epoch > self.cut.epoch) {
            std.log.debug("transaction session read cut changed epoch={d} current={d} selection={s}", .{ self.cut.epoch, local_read.value.cut.epoch, @tagName(selection) });
            return error.SessionLeaseLost;
        }
        const quorum = try self.fetch(a, .{ .selection = selection });
        if (quorum.value.cut.epoch == self.cut.epoch) return quorum;
        defer quorum.deinit();
        if (quorum.value.cut.epoch < self.cut.epoch) return error.SessionLeaseLost;

        // The quorum read can catch up past our cut. Its newer bytes are
        // unusable, but a continuation can now prove an unchanged point
        // against the original cut. The server rejects wider scans.
        const proven = try self.fetch(a, .{ .cut = self.cut, .selection = selection });
        errdefer proven.deinit();
        if (proven.value.cut.epoch != self.cut.epoch) return error.SessionLeaseLost;
        return proven;
    }

    fn fetch(self: *const Read, a: A, input: wire.Read) !std.json.Parsed(wire.ReadResult) {
        const response = try self.runtime.call(a, self.context, .{ .transaction_session_read = input });
        defer a.free(response);
        const value = try record_reader.parseFromSlice(wire.ReadResult, a, response, .{ .allocate = .alloc_always });
        errdefer value.deinit();
        if (!std.meta.eql(value.value.cut.identity, self.cut.identity)) return error.CatalogGenerationChanged;
        if (value.value.points != null) return error.InvalidTransactionSessionRecord;
        if (value.value.page != null and (input.selection != .prefix_page or value.value.entry != null or value.value.count != null))
            return error.InvalidTransactionSessionRecord;
        return value;
    }

    fn logicalKey(self: *const Read, key: []const u8, buffer: []u8) ![]const u8 {
        const prefix = try record.prefixForGroup(buffer, self.cut.identity.group);
        if (!std.mem.startsWith(u8, key, prefix)) return error.InvalidTransactionSessionRecord;
        return key[prefix.len..];
    }

    fn get(ptr: *anyopaque, key: []const u8) ![]const u8 {
        const self = cast(ptr);
        if (self.inputs.len != 0) {
            var buffer: [96]u8 = undefined;
            const logical = try self.logicalKey(key, &buffer);
            for (self.inputs) |input| {
                if (std.mem.eql(u8, input.key, logical)) return input.value orelse error.NotFound;
            }
        }
        return self.point(self.arena.allocator(), key, null);
    }

    fn point(self: *Read, out: A, key: []const u8, prefix: ?u16) ![]const u8 {
        const a = self.arena.child_allocator;
        var group: [96]u8 = undefined;
        const encoded = try wire.encodeBytes(a, try self.logicalKey(key, &group));
        defer a.free(encoded);
        const value = try self.query(a, if (prefix) |length| .{ .prefix = .{ .key = encoded, .length = length } } else .{ .get = encoded });
        defer value.deinit();
        const bytes = (try decodePoint(out, value.value, encoded)) orelse return error.NotFound;
        if (prefix) |length| {
            if (bytes.len == 0) return error.EndOfStream;
            if (bytes.len != length) return error.InvalidTransactionSessionRecord;
        }
        return bytes;
    }

    // A prefix probe observes one key. A cursor seek would instead depend
    // on every mutation of the journal, including unrelated lease renewals.
    fn scope(a: A, ptr: *anyopaque) !erased.ReadScope {
        const self = cast(ptr);
        _ = self.refs.fetchAdd(1, .monotonic);
        errdefer abort(self.arena.child_allocator, self);
        return erased.readScopeFrom(a, Scope{ .read = self, .arena = .init(a) });
    }

    const Scope = struct {
        read: *Read,
        arena: std.heap.ArenaAllocator,

        pub fn get(self: *@This(), key: []const u8) ![]const u8 {
            return self.read.point(self.arena.allocator(), key, null);
        }
        pub fn getRange(self: *@This(), key: []const u8, offset: u64, length: usize) ![]const u8 {
            if (offset > record.cached_prefix_bytes or length > record.cached_prefix_bytes - offset or length == 0) return error.Unsupported;
            const bytes = try self.read.point(self.arena.allocator(), key, @intCast(offset + length));
            return bytes[@intCast(offset)..];
        }
        pub fn reset(self: *@This()) void {
            _ = self.arena.reset(.retain_capacity);
        }
        pub fn close(self: *@This()) void {
            self.arena.deinit();
            Read.abort(self.read.arena.child_allocator, self.read);
        }
    };

    fn decodePoint(a: A, result: wire.ReadResult, encoded: []const u8) !?[]u8 {
        if (result.count != null or result.points != null or result.page != null) return error.InvalidTransactionSessionRecord;
        const entry = result.entry orelse return null;
        if (!std.mem.eql(u8, entry.key, encoded)) return error.InvalidTransactionSessionRecord;
        return try wire.decodeBytes(a, entry.value, record.max_bytes + record.max_receipt_growth);
    }

    // Scan SQL session headers at a single journal epoch. A changed cut
    // invalidates the entire page, even if every returned key is unchanged.
    fn prefixPage(ptr: *anyopaque, alloc: A, prefix: []const u8, after: ?[]const u8, length: usize) ![]erased.Entry {
        if (length == 0 or length > record.cached_prefix_bytes) return error.Unsupported;
        const self = cast(ptr);
        const a = self.arena.child_allocator;
        var buffer: [96]u8 = undefined;
        const logical = try self.logicalKey(prefix, &buffer);
        if (!std.mem.startsWith(u8, logical, record.session_prefix)) return error.Unsupported;
        if (after) |key| if (!std.mem.startsWith(u8, key, prefix)) return error.InvalidTransactionSessionRecord;
        const start = try wire.encodeBytes(a, logical);
        defer a.free(start);
        const continuation = if (after) |key| try wire.encodeBytes(a, try self.logicalKey(key, &buffer)) else null;
        defer if (continuation) |encoded| a.free(encoded);
        const response = try self.query(a, .{ .prefix_page = .{ .prefix = start, .after = continuation, .length = @intCast(length) } });
        defer response.deinit();
        const page = response.value.page orelse return error.InvalidTransactionSessionRecord;
        if (page.len > record.PrefixPage.max_rows) return error.InvalidTransactionSessionRecord;
        const rows = try alloc.alloc(erased.Entry, page.len);
        errdefer alloc.free(rows);
        var initialized: usize = 0;
        errdefer for (rows[0..initialized]) |row| {
            alloc.free(row.key);
            alloc.free(row.value);
        };
        var previous = after;
        for (rows, page) |*row, item| {
            const suffix = try wire.decodeBytes(a, item.key, 512);
            defer a.free(suffix);
            if (!std.mem.startsWith(u8, suffix, logical)) return error.InvalidTransactionSessionRecord;
            const key = try record.keyAlloc(alloc, self.cut.identity.group, suffix);
            errdefer alloc.free(key);
            if (previous) |bound| if (std.mem.order(u8, key, bound) != .gt) return error.InvalidTransactionSessionRecord;
            const bytes = try wire.decodeBytes(alloc, item.value, length);
            errdefer alloc.free(bytes);
            if (bytes.len != 0 and bytes.len != length) return error.InvalidTransactionSessionRecord;
            row.* = .{ .key = key, .value = bytes };
            initialized += 1;
            previous = key;
        }
        return rows;
    }

    fn contains(ptr: *anyopaque, key: []const u8) !bool {
        const self = cast(ptr);
        const a = self.arena.child_allocator;
        if (key.len > 512) return error.InvalidTransactionSessionRecord;
        const start = try wire.encodeBytes(a, key);
        defer a.free(start);
        // [key, key ++ 0) is exactly one byte-string key. A maximal key
        // cannot carry the extra byte on the wire, so keep strict scan cuts.
        var buffer: [512]u8 = undefined;
        @memcpy(buffer[0..key.len], key);
        const upper = if (key.len < buffer.len) blk: {
            buffer[key.len] = 0;
            break :blk try wire.encodeBytes(a, buffer[0 .. key.len + 1]);
        } else null;
        defer if (upper) |bytes| a.free(bytes);
        const response = try self.query(a, .{ .scan = .{ .start = start, .upper = upper, .keys_only = true } });
        defer response.deinit();
        const entry = response.value.entry orelse return false;
        return std.mem.eql(u8, entry.key, start);
    }

    fn count(ptr: *anyopaque, prefix: []const u8) !u64 {
        const self = cast(ptr);
        const a = self.arena.child_allocator;
        var group: [96]u8 = undefined;
        const encoded = try wire.encodeBytes(a, try self.logicalKey(prefix, &group));
        defer a.free(encoded);
        const value = try self.query(a, .{ .count = encoded });
        defer value.deinit();
        return value.value.count orelse error.InvalidTransactionSessionRecord;
    }

    fn cursor(a: A, ptr: *anyopaque) !erased.Cursor {
        const result = try a.create(Cursor);
        result.* = .{ .read = cast(ptr), .arena = .init(a) };
        _ = result.read.refs.fetchAdd(1, .monotonic);
        return .{ .allocator = a, .ptr = result, .vtable = &Cursor.vtable };
    }
};

const Cursor = struct {
    read: *Read,
    arena: std.heap.ArenaAllocator,
    current: ?[]const u8 = null,
    keys_only: bool = false,

    const vtable: erased.Cursor.VTable = .{
        .close = close,
        .first = first,
        .last = last,
        .next = next,
        .prev = prev,
        .seek_at_or_after = after,
        .seek_at_or_before = before,
        .set_keys_only = setKeysOnly,
    };

    fn cast(ptr: *anyopaque) *Cursor {
        return @ptrCast(@alignCast(ptr));
    }

    fn close(a: A, ptr: *anyopaque) void {
        const self = cast(ptr);
        Read.abort(self.read.arena.child_allocator, self.read);
        self.arena.deinit();
        a.destroy(self);
    }

    fn seek(self: *Cursor, start: ?[]const u8, reverse: bool, exclusive: bool) !?erased.Entry {
        const a = self.arena.child_allocator;
        var group: [96]u8 = undefined;
        const prefix = try record.prefixForGroup(&group, self.read.cut.identity.group);
        const position = if (start) |key| position: {
            if (std.mem.startsWith(u8, key, prefix)) break :position try wire.encodeBytes(a, key[prefix.len..]);
            const before_group = std.mem.order(u8, key, prefix) == .lt;
            if (reverse == before_group) {
                self.current = null;
                return null;
            }
            break :position null;
        } else null;
        defer if (position) |value| a.free(value);
        const response = try self.read.query(a, .{ .scan = .{ .start = position, .reverse = reverse, .exclusive = exclusive, .keys_only = self.keys_only } });
        defer response.deinit();
        _ = self.arena.reset(.retain_capacity);
        self.current = null;
        const entry = response.value.entry orelse return null;
        const scratch = self.arena.allocator();
        const logical = try wire.decodeBytes(scratch, entry.key, 512);
        const key = try record.keyAlloc(scratch, self.read.cut.identity.group, logical);
        const value = try wire.decodeBytes(scratch, entry.value, record.max_bytes + record.max_receipt_growth);
        self.current = key;
        return .{ .key = key, .value = value };
    }

    fn first(ptr: *anyopaque) !?erased.Entry {
        return cast(ptr).seek(null, false, false);
    }
    fn last(ptr: *anyopaque) !?erased.Entry {
        return cast(ptr).seek(null, true, false);
    }
    fn next(ptr: *anyopaque) !?erased.Entry {
        const self = cast(ptr);
        return self.seek(self.current orelse return null, false, true);
    }
    fn prev(ptr: *anyopaque) !?erased.Entry {
        const self = cast(ptr);
        return self.seek(self.current orelse return null, true, true);
    }
    fn after(ptr: *anyopaque, key: []const u8) !?erased.Entry {
        return cast(ptr).seek(key, false, false);
    }
    fn before(ptr: *anyopaque, key: []const u8) !?erased.Entry {
        return cast(ptr).seek(key, true, false);
    }
    fn setKeysOnly(ptr: *anyopaque) void {
        cast(ptr).keys_only = true;
    }
};

test "remote transaction sessions share commits and reject stale read cuts" {
    const Fixture = struct {
        store: *erased.Store,
        competitor: ?*erased.Store = null,
        competing_writer: ?*erased.Store = null,
        proposals: usize = 0,
        lag_once: bool = false,
        interrupt_prefixes: usize = 0,
        scans: usize = 0,
        interrupt_gets: usize = 0,
        interrupt_opens: usize = 0,
        reject_compare_once: bool = false,
        unknown_without_apply_once: bool = false,
        replace_reader_once: ?[16]u8 = null,
        lose_compare_reply_once: bool = false,
        expected_deadline: ?u64 = null,
        malformed: ?wire.ReadResult = null,
        reads: usize = 0,
        quorum_gets: usize = 0,
        edit_opens: usize = 0,
        last_edit_open: ?usize = null,
        edit_continuations: usize = 0,
        rejected_edits: usize = 0,
        const identity: wire.Identity = .{ .group = 7, .incarnation = @splat('a') };

        fn raceLease(self: *@This(), a: A, key: []const u8) !void {
            const other = self.competitor orelse return;
            self.competitor = null;
            var edit = try other.beginWrite();
            errdefer edit.abort();
            // Change the canonical bytes but retain the same tenure, as a
            // renewal would. A stale edit must fail its compare.
            const updated = try std.mem.concat(a, u8, &.{ try edit.get(key), " " });
            defer a.free(updated);
            try edit.put(key, updated);
            try edit.commit();
        }

        fn call(ptr: *anyopaque, a: A, request: Context, input: catalog.Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expect(request.setting_admin);
            if (self.expected_deadline) |deadline| try std.testing.expectEqual(deadline, request.deadline_ns);
            switch (input) {
                .transaction_session_read => |query| {
                    self.reads += 1;
                    if (self.malformed) |result| return std.json.Stringify.valueAlloc(a, result, .{});
                    if (query.selection == .open_keys and self.interrupt_opens != 0) {
                        self.interrupt_opens -= 1;
                        return error.SessionLeaseLost;
                    }
                    if (query.selection == .scan) self.scans += 1;
                    if (query.selection == .prefix or query.selection == .scan) {
                        if (self.competing_writer) |other| {
                            var edit = try other.beginWrite();
                            errdefer edit.abort();
                            try edit.put("unrelated-heartbeat", std.mem.asBytes(&self.reads));
                            try edit.commit();
                        }
                    }
                    if (query.selection == .prefix and self.interrupt_prefixes != 0) {
                        self.interrupt_prefixes -= 1;
                        var advanced = query.cut.?;
                        advanced.epoch += 1;
                        return std.json.Stringify.valueAlloc(a, wire.ReadResult{ .cut = advanced }, .{});
                    }
                    if (query.selection == .get) {
                        if (query.cut != null and self.interrupt_gets != 0) {
                            self.interrupt_gets -= 1;
                            var advanced = query.cut.?;
                            advanced.epoch += 1;
                            return std.json.Stringify.valueAlloc(a, wire.ReadResult{ .cut = advanced }, .{});
                        }
                        if (query.cut == null) self.quorum_gets += 1;
                        if (self.lag_once) {
                            self.lag_once = false;
                            var lagging = query.cut.?;
                            lagging.epoch -= 1;
                            return std.json.Stringify.valueAlloc(a, wire.ReadResult{ .cut = lagging }, .{});
                        }
                    }
                    if (self.competitor != null and query.selection == .get) {
                        const key = try wire.decodeBytes(a, query.selection.get, 512);
                        defer a.free(key);
                        if (std.mem.startsWith(u8, key, "\x00\x00__api_txn_session_leases__:"))
                            try self.raceLease(a, key);
                    }
                    const response = read: {
                        var txn = try self.store.beginRead();
                        defer txn.abort();
                        break :read try wire.read(a, &txn, identity, query);
                    };
                    errdefer a.free(response);
                    if (query.selection == .open_keys) {
                        for (query.selection.open_keys) |encoded| {
                            const key = try wire.decodeBytes(a, encoded, 512);
                            defer a.free(key);
                            if (std.mem.startsWith(u8, key, "\x00\x00__api_txn_session_leases__:")) {
                                self.edit_opens += 1;
                                try self.raceLease(a, key);
                                // The second gateway uses this same fixture.
                                // Count continuations only once its nested
                                // compare has finished and this read returns.
                                self.last_edit_open = self.reads;
                                break;
                            }
                        }
                    }
                    return response;
                },
                .transaction_session_compare => |compare_value| {
                    const edit_open = self.last_edit_open;
                    if (edit_open) |start| self.edit_continuations += self.reads - start;
                    self.last_edit_open = null;
                    self.proposals += 1;
                    if (self.unknown_without_apply_once) {
                        self.unknown_without_apply_once = false;
                        return error.MetadataMutationOutcomeUnknown;
                    }
                    if (self.reject_compare_once) {
                        self.reject_compare_once = false;
                        return a.dupe(u8, "false");
                    }
                    try std.testing.expectEqualDeep(identity, compare_value.identity);
                    const bytes = try wire.decodeBytes(a, compare_value.frame, record.max_bytes);
                    defer a.free(bytes);
                    const matched = committed: {
                        var txn = try self.store.beginWrite();
                        errdefer txn.abort();
                        const applied = try record.apply(&txn, a, identity.group, bytes);
                        try txn.commit();
                        break :committed applied;
                    };
                    if (edit_open != null and !matched) self.rejected_edits += 1;
                    if (self.lose_compare_reply_once) {
                        self.lose_compare_reply_once = false;
                        if (self.replace_reader_once) |id| {
                            self.replace_reader_once = null;
                            // A new tenure may return to this node with identical
                            // session bytes. An old BEGIN cannot attach to it.
                            const key = try std.fmt.allocPrint(a, "\x00\x00__api_txn_reader_generation__:{s}", .{std.fmt.bytesToHex(id, .lower)});
                            defer a.free(key);
                            var replacement = try self.store.beginWrite();
                            errdefer replacement.abort();
                            const storage_key = try record.keyAlloc(a, identity.group, key);
                            defer a.free(storage_key);
                            const prior = try replacement.get(storage_key);
                            try std.testing.expectEqual(8, prior.len);
                            var next: [8]u8 = undefined;
                            std.mem.writeInt(u64, &next, std.mem.readInt(u64, prior[0..8], .little) + 1, .little);
                            const change = try record.encode(a, .{ .changes = &.{.{ .key = key, .expected = prior, .value = &next }} });
                            defer a.free(change);
                            try std.testing.expect(try record.apply(&replacement, a, identity.group, change));
                            try replacement.commit();
                        }
                        return error.MetadataMutationOutcomeUnknown;
                    }
                    return a.dupe(u8, if (matched) "true" else "false");
                },
                else => return error.TestUnexpectedResult,
            }
        }
    };
    const a = std.testing.allocator;
    var backend = local.storage_mem_backend.Backend.init(a, .{});
    defer backend.close();
    var physical = try backend.runtimeStore(a, .{ .name = "metadata" });
    defer physical.deinit();
    var fixture: Fixture = .{ .store = &physical };
    const source: Runtime.Source = .{ .ptr = &fixture, .call = Fixture.call };
    var first: Runtime = undefined;
    first.init(a, source);
    defer first.deinit();
    var second: Runtime = undefined;
    second.init(a, source);
    defer second.deinit();

    var old_read = try second.store.beginRead();
    defer old_read.abort();
    var write = try first.store.beginWrite();
    {
        errdefer write.abort();
        try write.put("receipt", "\x00\x80\xff");
        try write.commit();
    }
    const access = second.durable.routing_access.?;
    const before = fixture.reads;
    const bytes = (try access.getOwned(a, .{}, "receipt")).?;
    defer a.free(bytes);
    try std.testing.expectEqualStrings("\x00\x80\xff", bytes);
    try std.testing.expect((try access.getOwned(a, .{}, "absent")) == null);
    try std.testing.expectEqual(before + 2, fixture.reads);
    try std.testing.expectEqual(@as(usize, 2), fixture.quorum_gets);
    fixture.quorum_gets = 0;
    const cut: wire.Cut = .{ .identity = Fixture.identity, .epoch = 1 };
    for ([_]wire.ReadResult{
        .{ .cut = cut, .entry = .{ .key = "b3RoZXI", .value = "" } },
        .{ .cut = cut, .count = 0 },
        .{ .cut = .{ .identity = .{ .group = 7, .incarnation = @splat(0) }, .epoch = 1 } },
    }) |invalid| {
        fixture.malformed = invalid;
        try std.testing.expectError(error.InvalidTransactionSessionRecord, access.getOwned(a, .{}, "receipt"));
    }
    fixture.malformed = null;
    try std.testing.expectError(error.SessionLeaseLost, old_read.get("receipt"));
    var current = try second.store.beginRead();
    defer current.abort();
    fixture.lag_once = true;
    try std.testing.expectEqualStrings("\x00\x80\xff", try current.get("receipt"));
    try std.testing.expectEqual(@as(usize, 1), fixture.quorum_gets);
    var ordered = try current.openCursor();
    defer ordered.close();
    try std.testing.expectEqualStrings("receipt", (try ordered.last()).?.key);
    try std.testing.expect((try ordered.prev()) == null);

    // Point lookups and exact presence probes can consume the original
    // cut after unrelated writes. General scans and changed keys cannot.
    var presence = try second.store.beginProbe();
    defer presence.abort();
    {
        var edit = try first.store.beginWrite();
        errdefer edit.abort();
        try edit.put("another-session", "first");
        try edit.commit();
    }
    fixture.lag_once = true;
    try std.testing.expectEqualStrings("\x00\x80\xff", try current.get("receipt"));
    fixture.lag_once = true;
    try std.testing.expectError(error.SessionLeaseLost, current.get("another-session"));
    try std.testing.expectEqual(@as(usize, 3), fixture.quorum_gets);
    try std.testing.expectEqualStrings("\x00\x80\xff", try current.get("receipt"));
    try std.testing.expectError(error.NotFound, current.get("still-missing"));
    try std.testing.expectError(error.SessionLeaseLost, current.get("another-session"));
    try std.testing.expectError(error.SessionLeaseLost, ordered.first());
    {
        var scope = try current.openReadScope(a);
        defer scope.close();
        const prefix = try scope.probePrefix("receipt", 2);
        try std.testing.expectEqualStrings("\x80\xff", try scope.getRange("receipt", 1, 2));
        try std.testing.expectError(error.SessionLeaseLost, scope.probePrefix("another-session", 1));
        try std.testing.expectError(error.NotFound, scope.probePrefix("still-missing", 1));
        try std.testing.expectError(error.EndOfStream, scope.probePrefix("receipt", 4));
        try std.testing.expectEqualStrings("\x00\x80", prefix);
    }
    try std.testing.expect(try presence.contains("receipt"));
    try std.testing.expect(!try presence.contains("another"));
    try std.testing.expectError(error.SessionLeaseLost, presence.contains("another-session"));

    // A second gateway can touch the lease between observing a session and
    // publishing a change. Only the rebuilt edit may commit.
    var registry = sessions.SessionRegistry.initWithOptions(&first.durable, sessions.SessionLeaseStore.initFromDurable(&first.durable), 30 * std.time.ns_per_s, null, 8, null);
    defer registry.deinit(a);
    // An ambiguous BEGIN may attach only the original durable session.
    // Losing the request and losing the reply both submit at most once.
    const rotated = sessions.newSessionTxnId(7);
    const before_rotation = fixture.proposals;
    fixture.replace_reader_once = rotated;
    fixture.lose_compare_reply_once = true;
    try std.testing.expectError(error.SessionWriteOutcomeUnknown, registry.beginForPrincipalWithSettingsAndId(a, .{ .sql = .{ .database = "main", .namespace = "public", .isolation = .read_committed, .mode = .read_write } }, 7, "alice", &.{}, null, rotated));
    try std.testing.expect(fixture.replace_reader_once == null);
    try std.testing.expectEqual(before_rotation + 1, fixture.proposals);
    const before_ambiguous_begin = fixture.proposals;
    fixture.unknown_without_apply_once = true;
    try std.testing.expectError(error.SessionWriteOutcomeUnknown, registry.beginForPrincipalWithSettingsAndId(a, .{ .sql = .{ .database = "main", .namespace = "public", .isolation = .read_committed, .mode = .read_write } }, 7, "alice", &.{}, null, sessions.newSessionTxnId(7)));
    try std.testing.expectEqual(before_ambiguous_begin + 1, fixture.proposals);
    fixture.lose_compare_reply_once = true;
    const id = sessions.newSessionTxnId(7);
    const open_deadline = @import("antfly_platform").time.monotonicNs() +| 2 * std.time.ns_per_s;
    fixture.expected_deadline = open_deadline;
    _ = try registry.beginControlled(a, .{ .sql = .{ .database = "main", .namespace = "public", .isolation = .read_committed, .mode = .read_write } }, 7, "alice", &.{}, null, id, .{ .deadline_ns = open_deadline });
    fixture.expected_deadline = null;
    try std.testing.expectEqual(before_ambiguous_begin + 2, fixture.proposals);
    const after_begin_reads = fixture.reads;
    try std.testing.expectError(error.DeadlineExceeded, registry.beginControlled(a, .{}, 7, "alice", &.{}, null, sessions.newSessionTxnId(7), .{ .deadline_ns = 0 }));
    try std.testing.expectEqual(after_begin_reads, fixture.reads);
    try std.testing.expectEqual(before_ambiguous_begin + 2, fixture.proposals);
    const guard = try registry.mutation(a, id, 7);
    registry.durable_scope = .cluster_shared;
    const before_lookup = fixture.reads;
    const quorum_before_lookup = fixture.quorum_gets;
    const info = (try registry.readInfo(id)).?;
    try std.testing.expectEqual(@as(u64, 7), info.version.owner);
    try std.testing.expectEqual(before_lookup + 1, fixture.reads);
    try std.testing.expectEqual(quorum_before_lookup + 1, fixture.quorum_gets);
    try std.testing.expectError(error.DeadlineExceeded, access.getOwned(a, .{ .deadline_ns = 0 }, "receipt"));
    try std.testing.expectEqual(before_lookup + 1, fixture.reads);
    // A heartbeat between opening a cut and fetching a lease invalidates
    // that cut even when the owner is unchanged. An independent lease check
    // must use one quorum read, leaving the split-read fault unconsumed.
    const before_validation = fixture.reads;
    fixture.interrupt_gets = 1;
    try registry.validateSqlLease(a, id, 7);
    try std.testing.expectEqual(before_validation + 1, fixture.reads);
    try std.testing.expectEqual(@as(usize, 1), fixture.interrupt_gets);
    fixture.interrupt_gets = 0;
    try std.testing.expectError(error.SessionLeaseLost, registry.validateSqlLease(a, id, 8));
    try std.testing.expectError(error.SessionLeaseLost, registry.validateSqlLease(a, sessions.newSessionTxnId(7), 7));

    // Heartbeats can race a session compare before the owner changes.
    // A rejected compare is safe to rebuild. Losing a reply after apply
    // must never issue another proposal during the same heartbeat.
    const heartbeat = @import("antfly_platform").time.realtimeNs() + std.time.ns_per_s;
    const before_heartbeat = fixture.proposals;
    fixture.interrupt_gets = 1;
    fixture.reject_compare_once = true;
    try std.testing.expectEqual(@as(usize, 1), try registry.renewOwnedLeases(a, 7, heartbeat));
    try std.testing.expectEqual(before_heartbeat + 2, fixture.proposals);
    try std.testing.expectEqualDeep(guard, try registry.mutation(a, id, 7));
    fixture.lose_compare_reply_once = true;
    try std.testing.expectError(error.SessionWriteOutcomeUnknown, registry.renewOwnedLeases(a, 7, heartbeat + std.time.ns_per_s));
    try std.testing.expectEqual(before_heartbeat + 3, fixture.proposals);
    try std.testing.expectEqualDeep(guard, try registry.mutation(a, id, 7));

    const sibling = sessions.newSessionTxnId(7);
    _ = try registry.beginForPrincipalWithSettingsAndId(a, .{ .sql = .{ .database = "main", .namespace = "public", .isolation = .read_committed, .mode = .read_write } }, 7, "alice", &.{}, null, sibling);
    const sibling_guard = try registry.mutation(a, sibling, 7);
    const before_pair = fixture.proposals;
    fixture.lose_compare_reply_once = true;
    try std.testing.expectError(error.SessionWriteOutcomeUnknown, registry.renewOwnedLeases(a, 7, heartbeat + 2 * std.time.ns_per_s));
    try std.testing.expectEqual(before_pair + 2, fixture.proposals);
    for ([_]sessions.Mutation{ guard, sibling_guard }) |original| {
        try std.testing.expectEqualDeep(original, try registry.mutation(a, original.id, 7));
        const status = (try registry.getStatus(a, original.id)).?;
        try std.testing.expect(status.lease_expires_at >= heartbeat + 31 * std.time.ns_per_s);
    }

    const before_renewal = fixture.proposals;
    fixture.competitor = &second.store;
    try std.testing.expectEqualDeep(guard, try registry.mutation(a, id, 7));
    try std.testing.expect(fixture.competitor == null);
    try std.testing.expectEqual(before_renewal + 1, fixture.proposals);
    fixture.interrupt_gets = 5;
    try std.testing.expectError(error.SessionLeaseLost, registry.mutation(a, id, 7));
    try std.testing.expectEqual(@as(usize, 1), fixture.interrupt_gets);
    fixture.interrupt_gets = 0;
    try std.testing.expectError(error.SessionLeaseLost, registry.mutation(a, id, 8));
    try std.testing.expectEqual(before_renewal + 1, fixture.proposals);
    // Reproduce a busy journal during rollback. Every attempt to check the
    // cached session races another gateway. The first point proof must
    // succeed and the lease read must still use the original epoch.
    const before_race = fixture.proposals;
    fixture.competing_writer = &second.store;
    var concurrent = try registry.admitSql(a, id, "alice", 7, null, guard);
    defer concurrent.state.deinit(a);
    fixture.competing_writer = null;
    try std.testing.expectEqualDeep(guard, concurrent.guard);
    try std.testing.expectEqual(before_race + 1, fixture.proposals);
    const before_admission = fixture.proposals;
    const before_scans = fixture.scans;
    fixture.interrupt_prefixes = 1;
    var cached = try registry.admitSql(a, id, "alice", 7, null, guard);
    defer cached.state.deinit(a);
    try std.testing.expectEqual(@as(usize, 0), fixture.interrupt_prefixes);
    try std.testing.expectEqualDeep(guard, cached.guard);
    try std.testing.expectEqual(before_admission, fixture.proposals);
    fixture.interrupt_prefixes = 5;
    try std.testing.expectError(error.SessionLeaseLost, registry.admitSql(a, id, "alice", 7, null, guard));
    try std.testing.expectEqual(@as(usize, 1), fixture.interrupt_prefixes);
    fixture.interrupt_prefixes = 0;
    fixture.competitor = &second.store;
    var admission = try registry.admitSql(a, id, "alice", 7, null, null);
    defer admission.state.deinit(a);
    try std.testing.expect(fixture.competitor == null);
    try std.testing.expectEqualDeep(guard, admission.guard);
    try std.testing.expectEqual(before_admission + 1, fixture.proposals);
    var stale = guard;
    stale.tenure = guard.tenure.? +% 1;
    try std.testing.expectError(error.SessionLeaseLost, registry.admitSql(a, id, "alice", 7, null, stale));
    try std.testing.expectEqual(before_admission + 1, fixture.proposals);
    const before_reader = fixture.proposals;
    fixture.interrupt_prefixes = 1;
    try std.testing.expect((try first.durable.connectionLifecycle(id)) != null);
    try std.testing.expectEqual(@as(usize, 0), fixture.interrupt_prefixes);
    fixture.interrupt_prefixes = 1;
    fixture.interrupt_gets = 1;
    try std.testing.expectEqual(guard.tenure, try registry.sqlReaderTenure(a, id, "alice", 7));
    try std.testing.expectEqual(@as(usize, 0), fixture.interrupt_prefixes);
    try std.testing.expectEqual(@as(usize, 0), fixture.interrupt_gets);
    try std.testing.expectEqual(before_reader, fixture.proposals);
    try std.testing.expectEqual(before_scans, fixture.scans);

    // SET TRANSACTION must first reload the authoritative session. A cut
    // invalidated during that point read has not exposed any session bytes.
    const before_settings = fixture.proposals;
    fixture.interrupt_gets = 5;
    try std.testing.expectError(error.SessionLeaseLost, registry.setSqlCharacteristics(a, guard, .{ .isolation = .repeatable_read }));
    try std.testing.expectEqual(@as(usize, 1), fixture.interrupt_gets);
    try std.testing.expectEqual(before_settings, fixture.proposals);
    try registry.setSqlCharacteristics(a, guard, .{ .isolation = .repeatable_read });
    try std.testing.expectEqual(@as(usize, 0), fixture.interrupt_gets);
    try std.testing.expectEqual(before_settings + 1, fixture.proposals);
    var updated = try registry.admitSql(a, id, "alice", 7, null, guard);
    defer updated.state.deinit(a);
    try std.testing.expectEqual(.repeatable_read, updated.state.metadata.isolation);

    const proposals = fixture.proposals;
    const edit_opens = fixture.edit_opens;
    const continuations = fixture.edit_continuations;
    const rejected = fixture.rejected_edits;
    fixture.competitor = &second.store;
    _ = (try registry.stageValidated(a, guard, &.{ .tables = &.{} }, null)).?;
    try std.testing.expect(fixture.competitor == null);
    // The competing renewal, rejected stale compare and rebuilt compare
    // each reach the journal. Only the last compare may stage the edit.
    try std.testing.expectEqual(proposals + 3, fixture.proposals);
    try std.testing.expectEqual(rejected + 1, fixture.rejected_edits);
    // Both attempts must fetch session, expiry, lease and generation at
    // their own quorum cut without another RPC for each observed key.
    try std.testing.expectEqual(edit_opens + 2, fixture.edit_opens);
    try std.testing.expectEqual(continuations, fixture.edit_continuations);

    // The unscoped rollback must also tolerate a concurrent lease refresh
    // between its version read and its guarded deletion. Never adopt a new
    // tenure or submit a second deletion after an ambiguous result.
    var retiring = try registry.admitSql(a, id, "alice", 7, null, guard);
    defer retiring.state.deinit(a);
    const before_retire = fixture.proposals;
    try std.testing.expectError(error.SessionLeaseLost, registry.retireBeforeExecution(a, stale, retiring.state.version, false));
    try std.testing.expectEqual(before_retire, fixture.proposals);
    fixture.competitor = &second.store;
    try std.testing.expect(try registry.retireBeforeExecution(a, guard, retiring.state.version, false));
    try std.testing.expect(fixture.competitor == null);
    try std.testing.expectEqual(before_retire + 2, fixture.proposals);
    try std.testing.expect((try second.durable.load(id)) == null);

    var before_delete = try second.store.beginRead();
    defer before_delete.abort();
    for (0..17) |i| {
        {
            var edit = try first.store.beginWrite();
            errdefer edit.abort();
            if (i == 0) try edit.delete("another-session") else try edit.put("other", std.mem.asBytes(&i));
            try edit.commit();
        }
        if (i == 0) try std.testing.expectError(error.SessionLeaseLost, before_delete.get("another-session"));
        if (i == 15) try std.testing.expectEqualStrings("\x00\x80\xff", try before_delete.get("receipt"));
    }
    try std.testing.expectError(error.SessionLeaseLost, before_delete.get("receipt"));
    // A lagging projection cannot use the newer quorum bytes when the
    // proof history for the original cut has already expired.
    const before_lag = fixture.quorum_gets;
    fixture.lag_once = true;
    try std.testing.expectError(error.SessionLeaseLost, current.get("receipt"));
    try std.testing.expectEqual(before_lag + 1, fixture.quorum_gets);

    const connections = @import("../api/sql/session/connections.zig");
    // The enrollment compare commits but the owner misses its reply.
    // Recover all four inputs in one read. A renewal between separate
    // reads would invalidate the cut, so fail any such continuation.
    {
        const now_ms = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
        const enrolled: @import("../api/sql/session/connection_record.zig").Record = .{
            .id = @import("../api/sql/execution/resource_routing.zig").encode(7, @splat(1)),
            .principal = "reader",
            .principal_instance = @as([16]u8, @splat(1)),
            .wire_epoch = @as([16]u8, @splat(2)),
            .owner_node_id = 7,
            .expires_at_ms = now_ms + 60_000,
            .database = "main",
            .namespace = "public",
        };
        const reads = fixture.reads;
        const enrollment_attempts = fixture.proposals;
        fixture.expected_deadline = @import("antfly_platform").time.monotonicNs() +| 4 * std.time.ns_per_s;
        fixture.interrupt_gets = 1;
        fixture.lose_compare_reply_once = true;
        try connections.createWire(&first.durable, enrolled, now_ms, .{ .deadline_ns = fixture.expected_deadline });
        try std.testing.expectEqual(enrollment_attempts + 1, fixture.proposals);
        try std.testing.expectEqual(reads + 2, fixture.reads);
        try std.testing.expectEqual(@as(usize, 1), fixture.interrupt_gets);

        // The same fresh transaction ID fences both sides of registry
        // admission. A read can prove the exact edit or leave it unknown.
        // Never issue a second compare to decide which happened.
        const txn_id: [16]u8 = @splat(0x27);
        const steps = [_]connections.Action{
            .{ .begin = .{ .id = enrolled.id, .expected_revision = enrolled.revision, .txn_id = txn_id } },
            .{ .bind = .{ .id = enrolled.id, .txn_id = txn_id } },
        };
        const ctx: Context = .{ .deadline_ns = fixture.expected_deadline };
        for (steps) |action| {
            const prior_attempts = fixture.proposals;
            fixture.unknown_without_apply_once = true;
            try std.testing.expectError(error.SessionWriteOutcomeUnknown, connections.mutateControlled(&first.durable, action, enrolled.principal, enrolled.owner_node_id, now_ms, ctx));
            try std.testing.expectEqual(prior_attempts + 1, fixture.proposals);

            const before_ack = fixture.reads;
            fixture.lose_compare_reply_once = true;
            _ = try connections.mutateControlled(&first.durable, action, enrolled.principal, enrolled.owner_node_id, now_ms, ctx);
            try std.testing.expectEqual(prior_attempts + 2, fixture.proposals);
            try std.testing.expectEqual(before_ack + 2, fixture.reads);
        }
        try std.testing.expectEqual(@as(usize, 1), fixture.interrupt_gets);
        fixture.interrupt_gets = 0;
        fixture.expected_deadline = null;
        var active = try connections.load(&first.durable, a, enrolled.id, enrolled.principal, enrolled.owner_node_id, now_ms);
        defer active.deinit();
        try std.testing.expectEqual(.active, active.value.state);
        try std.testing.expectEqual(txn_id, active.value.active_txn.?);
    }

    const connection: [32]u8 = @splat('c');
    const before_create = fixture.reads;
    _ = try connections.mutate(&first.durable, .{ .create = .{ .id = connection, .principal = "alice", .owner_node_id = 7, .expires_at_ms = 1000, .database = "main", .namespace = "public" } }, "alice", 7, 1);
    try std.testing.expectEqual(before_create + 1, fixture.reads);
    // No producer was enrolled. A fabricated ticket cannot lend authority
    // past the idle TTL. Both the read and the attempted edit use one cut
    // each and neither can submit a mutation.
    const fence: @import("../system_catalog/command_fence.zig").Fence = .{
        .group = 7,
        .backend = .{ .incarnation = @splat('a'), .id = @splat(4), .fence = 1 },
        .command = .{ .sequence = 1, .executor = @splat(2), .nonce = @splat(3) },
        .database = 1,
        .principal = @splat(5),
        .standalone = false,
    };
    const before_ticket = fixture.reads;
    const before_begin = fixture.proposals;
    try std.testing.expectError(error.InvalidSqlConnection, connections.loadWithCommand(&first.durable, a, connection, "alice", 7, 1001, &fence));
    try std.testing.expectError(error.InvalidSqlConnection, connections.mutateWithCommand(&first.durable, .{ .notification_identity = .{
        .id = connection,
        .generation = 1,
        .sender_pid = 42,
    } }, "alice", 7, 2, &fence));
    try std.testing.expectEqual(before_ticket + 2, fixture.reads);
    try std.testing.expectEqual(before_begin, fixture.proposals);

    // Lose the cut during the guarded BEGIN read, before a compare is sent.
    // The original revision remains mandatory and only one proposal escapes.
    const begin: connections.Action = .{ .begin = .{ .id = connection, .expected_revision = 1, .txn_id = @splat(9) } };
    fixture.interrupt_opens = 5;
    try std.testing.expectError(error.SessionLeaseLost, connections.mutate(&first.durable, begin, "alice", 7, 2));
    try std.testing.expectEqual(@as(usize, 1), fixture.interrupt_opens);
    try std.testing.expectEqual(before_begin, fixture.proposals);
    _ = try connections.mutate(&first.durable, begin, "alice", 7, 2);
    try std.testing.expectEqual(@as(usize, 0), fixture.interrupt_opens);
    try std.testing.expectEqual(before_begin + 1, fixture.proposals);
    // Fetch the connection on the opening quorum read, without following
    // its cut across the network. An owner or principal mismatch still fails.
    const before_open = fixture.reads;
    try std.testing.expectError(error.SqlConnectionWrongOwner, connections.load(&first.durable, a, connection, "alice", 8, 2));
    try std.testing.expectError(error.SqlConnectionNotFound, connections.load(&first.durable, a, connection, "bob", 7, 2));
    var opened = try connections.load(&first.durable, a, connection, "alice", 7, 2);
    defer opened.deinit();
    try std.testing.expectEqual(before_open + 3, fixture.reads);
    try std.testing.expectEqual(.beginning, opened.value.state);
    try std.testing.expectEqual(begin.begin.txn_id, opened.value.active_txn.?);

    // Maintenance consumes up to 64 bounded headers in one pinned read.
    // An intervening heartbeat invalidates a continuation even when none
    // of the returned keys changed. One gateway cannot skip another's row.
    const page_prefix = record.session_prefix ++ "page/";
    {
        var edit = try first.store.beginWrite();
        errdefer edit.abort();
        for (0..65) |i| {
            var buf: [96]u8 = undefined;
            const key = try std.fmt.bufPrint(&buf, page_prefix ++ "{d:0>3}", .{i});
            try edit.put(key, if (i == 1) "x" else "head-staged-payload");
        }
        try edit.commit();
    }
    var reader = try second.store.beginRead();
    defer reader.abort();
    var page_arena = std.heap.ArenaAllocator.init(a);
    defer page_arena.deinit();
    const arena = page_arena.allocator();
    const before_page = fixture.reads;
    const page = try reader.readPrefixPage(arena, page_prefix, null, 4);
    try std.testing.expectEqual(before_page + 1, fixture.reads);
    try std.testing.expectEqual(64, page.len);
    try std.testing.expectEqualStrings(page_prefix ++ "000", page[0].key);
    try std.testing.expectEqualStrings("head", page[0].value);
    try std.testing.expectEqualStrings("", page[1].value);
    try std.testing.expectEqualStrings(page_prefix ++ "063", page[63].key);
    const last = try reader.readPrefixPage(arena, page_prefix, page[63].key, 4);
    try std.testing.expectEqual(1, last.len);
    try std.testing.expectEqualStrings(page_prefix ++ "064", last[0].key);
    try std.testing.expectEqual(0, (try reader.readPrefixPage(arena, page_prefix, last[0].key, 4)).len);
    try std.testing.expectEqual(before_page + 3, fixture.reads);
    const page_cut: wire.Cut = blk: {
        var txn = try physical.beginRead();
        defer txn.abort();
        break :blk .{ .identity = Fixture.identity, .epoch = try record.readEpoch(&txn, arena, Fixture.identity.group) };
    };
    const row: wire.ReadResult.Entry = .{ .key = try wire.encodeBytes(arena, page[0].key), .value = try wire.encodeBytes(arena, "head") };
    const repeated: [65]wire.ReadResult.Entry = @splat(row);
    for ([_][]const wire.ReadResult.Entry{
        &.{ row, row },
        &repeated,
        &.{.{ .key = try wire.encodeBytes(arena, "other"), .value = row.value }},
        &.{.{ .key = row.key, .value = try wire.encodeBytes(arena, "h") }},
    }) |invalid| {
        fixture.malformed = .{ .cut = page_cut, .page = invalid };
        try std.testing.expectError(error.InvalidTransactionSessionRecord, reader.readPrefixPage(arena, page_prefix, null, 4));
    }
    fixture.malformed = .{ .cut = page_cut, .page = &.{row} };
    try std.testing.expectError(error.InvalidTransactionSessionRecord, reader.readPrefixPage(arena, page_prefix, page[0].key, 4));
    fixture.malformed = null;
    try std.testing.expectError(error.Unsupported, reader.readPrefixPage(arena, page_prefix, null, record.cached_prefix_bytes + 1));
    try std.testing.expectError(error.InvalidTransactionSessionRecord, reader.readPrefixPage(arena, page_prefix, "other", 4));
    {
        var edit = try first.store.beginWrite();
        errdefer edit.abort();
        try edit.put("other-heartbeat", "changed");
        try edit.commit();
    }
    try std.testing.expectError(error.SessionLeaseLost, reader.readPrefixPage(arena, page_prefix, page[63].key, 4));

    // A control edit observes its owner, source and empty marker in one
    // request. All three observations still participate in the durable CAS.
    {
        var seed = try first.store.beginWrite();
        errdefer seed.abort();
        try seed.put("control-owner", "owner");
        try seed.put("control-work", "");
        try seed.commit();
    }
    const controls: []const []const u8 = &.{ "control-owner", "control-source", "control-work" };
    for (controls) |changed| {
        const reads = fixture.reads;
        var update = try first.durable.beginRoutingWriteForKeys(&first.store, .{}, controls);
        defer update.abort();
        try std.testing.expectEqualStrings("owner", try update.get(controls[0]));
        try std.testing.expectError(error.NotFound, update.get(controls[1]));
        try std.testing.expectEqualStrings("", try update.get(controls[2]));
        try update.put(controls[1], "next");
        try update.delete(controls[2]);
        try std.testing.expectEqual(reads + 1, fixture.reads);
        {
            var other = try second.store.beginWrite();
            errdefer other.abort();
            try other.put(changed, "concurrent");
            try other.commit();
        }
        try std.testing.expectError(error.SessionLeaseLost, update.commit());
        {
            var restore = try second.store.beginWrite();
            errdefer restore.abort();
            if (std.mem.eql(u8, changed, controls[1])) {
                try restore.delete(changed);
            } else {
                try restore.put(changed, if (std.mem.eql(u8, changed, controls[0])) "owner" else "");
            }
            try restore.commit();
        }
    }
    fixture.malformed = .{ .cut = cut, .points = &.{
        .{ .key = try wire.encodeBytes(arena, "wrong-key"), .value = null },
    } };
    try std.testing.expectError(error.InvalidTransactionSessionRecord, first.durable.beginRoutingWriteForKeys(&first.store, .{}, controls));
    try std.testing.expectError(error.InvalidTransactionSessionRecord, first.durable.beginRoutingWriteForKeys(&first.store, .{}, controls[0..1]));
    fixture.malformed = null;
}

test "remote transaction compare retries only a proven refusal within the original budget" {
    const Fixture = struct {
        calls: usize = 0,
        submitted: bool = false,
        failure: anyerror = error.NotLeader,
        refuse_again: bool = false,
        deadline: ?u64 = null,
        const identity: wire.Identity = .{ .group = 7, .incarnation = @splat(1) };

        fn call(raw: *anyopaque, a: A, request: Context, input: catalog.Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const compare = input.transaction_session_compare;
            try std.testing.expectEqualDeep(identity, compare.identity);
            const decoded = try wire.decodeBytes(a, compare.frame, 128);
            defer a.free(decoded);
            try std.testing.expectEqualStrings("same compare", decoded);
            self.calls += 1;
            if (self.calls == 1) {
                self.deadline = request.deadline_ns.?;
                request.sql_completion_submission.?.* = self.submitted;
                return self.failure;
            }
            try std.testing.expectEqual(self.deadline, request.deadline_ns);
            if (self.refuse_again and self.calls == 2) return error.NotLeader;
            return a.dupe(u8, "true");
        }
    };
    var fixture: Fixture = .{};
    var runtime: Runtime = undefined;
    runtime.init(std.testing.allocator, .{ .ptr = &fixture, .call = Fixture.call });
    defer runtime.deinit();
    var submitted = false;
    try std.testing.expect(try Runtime.compare(&runtime, "same compare", Fixture.identity, &submitted, .{}));
    try std.testing.expectEqual(@as(usize, 2), fixture.calls);
    fixture = .{ .refuse_again = true };
    try std.testing.expectError(error.NotLeader, Runtime.compare(&runtime, "same compare", Fixture.identity, &submitted, .{}));
    try std.testing.expectEqual(@as(usize, 2), fixture.calls);
    fixture = .{};
    try std.testing.expectError(error.DeadlineExceeded, Runtime.compare(&runtime, "same compare", Fixture.identity, &submitted, .{ .deadline_ns = 0 }));
    try std.testing.expectEqual(@as(usize, 0), fixture.calls);
    // Only the forwarding cap expired, before any proposal. The outer
    // guarded writer can recapture, using the original caller's deadline.
    const caller: Context = .{ .deadline_ns = @import("antfly_platform").time.monotonicNs() +| 20 * std.time.ns_per_s };
    fixture = .{ .failure = error.DeadlineExceeded };
    try std.testing.expectError(error.SessionWriteUnavailableBeforeProposal, Runtime.compare(&runtime, "same compare", Fixture.identity, &submitted, caller));
    try std.testing.expect(!submitted);
    try std.testing.expect(fixture.deadline.? < caller.deadline_ns.?);
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    // A capped attempt with a delivery witness is still ambiguous.
    fixture = .{ .failure = error.DeadlineExceeded, .submitted = true };
    try std.testing.expectError(error.DeadlineExceeded, Runtime.compare(&runtime, "same compare", Fixture.identity, &submitted, caller));
    try std.testing.expect(submitted);
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    submitted = false;
    const shorter: Context = .{ .deadline_ns = @import("antfly_platform").time.monotonicNs() +| 2 * std.time.ns_per_s };
    fixture = .{ .failure = error.DeadlineExceeded };
    try std.testing.expectError(error.DeadlineExceeded, Runtime.compare(&runtime, "same compare", Fixture.identity, &submitted, shorter));
    try std.testing.expectEqual(shorter.deadline_ns, fixture.deadline);
    try std.testing.expect(!submitted);

    fixture = .{ .submitted = true };
    try std.testing.expectError(error.NotLeader, Runtime.compare(&runtime, "same compare", Fixture.identity, &submitted, .{}));
    try std.testing.expect(submitted);
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    fixture = .{ .failure = error.MetadataMutationOutcomeUnknown };
    submitted = false;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, Runtime.compare(&runtime, "same compare", Fixture.identity, &submitted, .{}));
    try std.testing.expect(submitted);
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
}

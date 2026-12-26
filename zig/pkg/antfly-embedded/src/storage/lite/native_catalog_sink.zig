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

//! The concrete `storage/native_catalog_backend.zig:Sink` for Lite: durably
//! persists `PersistentIndex`'s main-backend records (segment ranges, the
//! active segment set, generation metadata) as native `.aflite`
//! index-catalog records, through the same `docstore.Store.submitIndexMutation`
//! group-commit queue every other Lite index-storage write already funnels
//! through (`lite/index_storage.zig`).
//!
//! One `Sink` instance wraps one `docstore.Store` and is shared by every
//! `PersistentIndex` (every full-text/dense/sparse/graph managed index) that
//! opens with `main_backend == .native_catalog` in that Lite DB; the
//! `scope` parameter each call carries (`PersistentIndex`'s own index path,
//! passed by `persistent.zig`'s `openMainStore`) disambiguates one index's
//! records from another's so they never collide in the shared `.index`
//! catalog root.
//!
//! Durable key shape: `reserved_prefix ++ scope ++ "\x00" ++ namespace ++
//! "\x00" ++ key`. `reserved_prefix` (`"\x00ncat/"`) can never collide with
//! an `lite/index_storage.zig` virtual-filesystem path (those are validated
//! to start with `/`) or with `native.NativeFile.artifact_lease_key_prefix`
//! (`"\x00AFLEASE/"`, and in a different catalog root besides). `namespace`
//! is one of `PersistentIndex`'s three fixed, NUL-free keyspace names
//! (`segments`/`meta`/`deletions`) or empty for the unnamed namespace, so
//! splitting on the *first* NUL after the scope separator unambiguously
//! recovers `namespace` even when `key` itself contains embedded NULs.

const std = @import("std");
const Allocator = std.mem.Allocator;
const docstore = @import("docstore.zig");
const native = @import("native.zig");
const native_catalog_backend = @import("../native_catalog_backend.zig");

pub const reserved_prefix = "\x00ncat/";

/// Exposed so WS4 phase 2's inline single-commit path (`lite/docstore.zig`'s
/// `Txn.putIndexCatalogBatch`) can encode durable index-catalog keys the
/// exact same way `Sink.submit`'s own `ApplyCtx.apply` does, whichever path
/// a given write takes.
pub fn durableKeyAlloc(allocator: Allocator, scope: []const u8, namespace: ?[]const u8, key: []const u8) ![]u8 {
    return try std.mem.concat(allocator, u8, &.{
        reserved_prefix,
        scope,
        &.{0},
        namespace orelse "",
        &.{0},
        key,
    });
}

pub fn scopePrefixAlloc(allocator: Allocator, scope: []const u8) ![]u8 {
    return try std.mem.concat(allocator, u8, &.{ reserved_prefix, scope, &.{0} });
}

/// Splits a durable key known to start with `reserved_prefix ++ scope ++
/// "\x00"` back into `(namespace, key)`. Returns `null` if `full_key` does
/// not belong to `scope` at all (defensive; callers are expected to have
/// already prefix-matched via a catalog cursor).
fn decodeKey(scope: []const u8, full_key: []const u8) !?struct { namespace: ?[]const u8, key: []const u8 } {
    const head_len = reserved_prefix.len + scope.len + 1;
    if (full_key.len < head_len) return null;
    if (!std.mem.startsWith(u8, full_key, reserved_prefix)) return null;
    if (!std.mem.eql(u8, full_key[reserved_prefix.len .. reserved_prefix.len + scope.len], scope)) return null;
    if (full_key[reserved_prefix.len + scope.len] != 0) return null;
    const remainder = full_key[head_len..];
    const sep = std.mem.indexOfScalar(u8, remainder, 0) orelse return error.InvalidNativeCatalogKey;
    const ns = remainder[0..sep];
    return .{ .namespace = if (ns.len == 0) null else ns, .key = remainder[sep + 1 ..] };
}

fn decodeAlloc(allocator: Allocator, scope: []const u8, full_key: []const u8, value: []const u8) !?native_catalog_backend.Entry {
    const decoded = try decodeKey(scope, full_key) orelse return null;
    const key = decoded.key;
    const owned_ns = if (decoded.namespace) |ns| try allocator.dupe(u8, ns) else null;
    errdefer if (owned_ns) |n| allocator.free(n);
    const owned_key = try allocator.dupe(u8, key);
    errdefer allocator.free(owned_key);
    return .{
        .namespace = owned_ns,
        .key = owned_key,
        .value = try allocator.dupe(u8, value),
    };
}

/// Applies one commit's mutations to `file`, inside its open transaction.
/// A `Resolver` runs here, under writer authority, reading `scope` at this
/// point of the transaction (earlier group members and other processes'
/// commits included); its decisions apply in its place.
fn applyMutations(allocator: Allocator, file: *native.NativeFile, scope: []const u8, mutations: []const native_catalog_backend.Mutation) !void {
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var batch = try std.ArrayListUnmanaged(native.CatalogMutation).initCapacity(a, mutations.len);
    for (mutations) |m| {
        if (native_catalog_backend.isResolution(m.namespace)) {
            try file.putIndexCatalogBatch(batch.items);
            batch.clearRetainingCapacity();
            const resolver = try native_catalog_backend.resolverOf(m);
            var reader: TipReader = .{ .file = file, .scope = scope };
            try resolver.run(.{ .ptr = &reader, .getFn = TipReader.get });
            for (resolver.outputs.items) |out| try batch.append(a, .{
                .key = try durableKeyAlloc(a, scope, out.namespace, out.key),
                .value = out.value,
                .is_delete = out.is_delete,
            });
            continue;
        }
        try batch.append(a, .{
            .key = try durableKeyAlloc(a, scope, m.namespace, m.key),
            .value = m.value,
            .is_delete = m.is_delete,
        });
    }
    // One call: every mutation this transaction accumulated lands in the
    // same native commit (one `syncData`/checkpoint publication) as
    // whatever else `submitIndexMutation`'s group-commit queue already
    // batched with it.
    try file.putIndexCatalogBatch(batch.items);
}

/// Runs `resolver` against `scope` at this point of `file`'s open
/// transaction and applies its decisions (a primary write's inline
/// publication, decided in its group apply rather than in its own thread).
pub fn applyResolver(allocator: Allocator, file: *native.NativeFile, scope: []const u8, resolver: *native_catalog_backend.Resolver) !void {
    var reader: TipReader = .{ .file = file, .scope = scope };
    try resolver.run(.{ .ptr = &reader, .getFn = TipReader.get });
    if (resolver.outputs.items.len == 0) return;
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const batch = try a.alloc(native.CatalogMutation, resolver.outputs.items.len);
    for (resolver.outputs.items, batch) |out, *m| m.* = .{
        .key = try durableKeyAlloc(a, scope, out.namespace, out.key),
        .value = out.value,
        .is_delete = out.is_delete,
    };
    try file.putIndexCatalogBatch(batch);
}

/// `native_catalog_backend.TipReader` over the open transaction.
const TipReader = struct {
    file: *native.NativeFile,
    scope: []const u8,

    fn get(ptr: *anyopaque, allocator: Allocator, namespace: ?[]const u8, key: []const u8) anyerror!?[]u8 {
        const self: *TipReader = @ptrCast(@alignCast(ptr));
        const durable_key = try durableKeyAlloc(allocator, self.scope, namespace, key);
        defer allocator.free(durable_key);
        return try self.file.getIndexCatalogRecordAlloc(allocator, durable_key);
    }
};

const ApplyCtx = struct {
    scope: []const u8,
    mutations: []const native_catalog_backend.Mutation,
    allocator: Allocator,

    fn apply(ptr: *anyopaque, file: *native.NativeFile) anyerror!void {
        const self: *ApplyCtx = @ptrCast(@alignCast(ptr));
        try applyMutations(self.allocator, file, self.scope, self.mutations);
    }
};

/// Deep-copies `items` so the caller's own buffer (`NamespaceTxn.pending`'s
/// arena) may be freed the moment `submitDeferred` returns, independent of
/// when the staged group-commit it joins actually applies. Mirrors
/// `sparse/sparse.zig`'s `dupeOwnedSparseMutationsAlloc` for the same
/// `native_catalog_backend.Mutation` shape.
fn dupeMutationsAlloc(allocator: Allocator, items: []const native_catalog_backend.Mutation) ![]native_catalog_backend.Mutation {
    const out = try allocator.alloc(native_catalog_backend.Mutation, items.len);
    errdefer allocator.free(out);
    var filled: usize = 0;
    errdefer freeMutationFields(allocator, out[0..filled]);
    for (items, 0..) |m, i| {
        out[i] = .{
            .namespace = if (m.namespace) |n| try allocator.dupe(u8, n) else null,
            .key = try allocator.dupe(u8, m.key),
            .value = if (m.is_delete) "" else try allocator.dupe(u8, m.value),
            .is_delete = m.is_delete,
        };
        filled = i + 1;
    }
    return out;
}

fn freeMutationFields(allocator: Allocator, items: []const native_catalog_backend.Mutation) void {
    for (items) |m| {
        if (m.namespace) |n| allocator.free(n);
        allocator.free(m.key);
        if (!m.is_delete) allocator.free(m.value);
    }
}

fn freeDupedMutations(allocator: Allocator, items: []const native_catalog_backend.Mutation) void {
    freeMutationFields(allocator, items);
    allocator.free(items);
}

/// Heap-owned context for a ride-along (`durable = false`) commit staged
/// via `Store.stageRideAlong` without waiting (`Sink.submitDeferred`).
/// Unlike the stack-allocated `ApplyCtx` above (valid only for the duration
/// of a blocking `submit` call), this must stay valid from `submitDeferred`
/// until whichever thread eventually drains the group-commit queue calls
/// `apply` -- arbitrarily later, possibly after `submitDeferred` has long
/// since returned -- so it owns a deep copy of `scope`/`mutations` and frees
/// itself only once, in `wait`, after that `apply` has definitely already
/// run (`Store.Ticket.wait` only returns once its group is durable/failed).
const DeferredApplyCtx = struct {
    allocator: Allocator,
    scope: []u8,
    mutations: []native_catalog_backend.Mutation,
    ticket: docstore.Store.Ticket,

    fn apply(ptr: *anyopaque, file: *native.NativeFile) anyerror!void {
        const self: *DeferredApplyCtx = @ptrCast(@alignCast(ptr));
        // A resolving commit is never deferred (its resolver dies with the
        // caller's frame).
        for (self.mutations) |m| if (native_catalog_backend.isResolution(m.namespace)) return error.InvalidResolver;
        try applyMutations(self.allocator, file, self.scope, self.mutations);
    }

    /// `native_catalog_backend.Pending.waitFn`: waits for this ride-along
    /// commit's group, then frees this context -- called exactly once, by
    /// whichever caller `wait()`s the `Pending` `submitDeferred` returned
    /// (directly, or via `Backend.pending_ride_along`'s batched drain).
    fn wait(ptr: *anyopaque) anyerror!void {
        const self: *DeferredApplyCtx = @ptrCast(@alignCast(ptr));
        defer {
            freeDupedMutations(self.allocator, self.mutations);
            self.allocator.free(self.scope);
            self.allocator.destroy(self);
        }
        return self.ticket.wait();
    }
};

pub const Sink = struct {
    store: *docstore.Store,
    allocator: Allocator,

    pub fn sink(self: *Sink) native_catalog_backend.Sink {
        return .{
            .scratch_policy = if (self.store.file.requiresArtifactProtection()) .encrypted else .plaintext,
            .ptr = self,
            .submit = submit,
            .submitTogether = submitTogether,
            .loadAllAlloc = loadAllAlloc,
            .loadMirror = loadMirror,
            .loadOneAlloc = loadOneAlloc,
            .loadMany = loadMany,
            .loadTipAlloc = loadTipAlloc,
            .resolves = true,
            .loadKeysAlloc = loadKeysAlloc,
            .deleteScope = deleteScope,
            .submitDeferred = submitDeferred,
            .pauseMaintenance = pauseMaintenance,
            .resumeMaintenance = resumeMaintenance,
            .committedSequence = committedSequence,
            .changesSince = changesSince,
        };
    }

    fn committedSequence(ptr: *anyopaque) u64 {
        const self: *Sink = @ptrCast(@alignCast(ptr));
        if (self.store.file.redo == null) return 0;
        return self.store.file.committedSequence();
    }

    /// From the redo log's change history, under one read: the read's
    /// overlay mark is the cut the keys are enumerated through and every
    /// value is read at, so a peer's later commit (a merge retiring a
    /// segment listed here) is either wholly in it or wholly after it.
    /// Complete while nothing past `since` has been reclaimed or folded
    /// into the cut's base: a fold (this process's or a peer's, adopted with
    /// its checkpoint) can carry commits this process never replayed, so it
    /// needs a full load, as an in-place connection refresh does. This
    /// handle's own commits are excluded; its mirror applied them as it
    /// made them.
    /// Runs between listing the changed keys and reading their values.
    pub var test_after_changes_listed: ?*const fn (sink: *Sink) anyerror!void = null;

    fn changesSince(ptr: *anyopaque, allocator: Allocator, scope: []const u8, since: u64) anyerror!?native_catalog_backend.Changes {
        const self: *Sink = @ptrCast(@alignCast(ptr));
        const own = if (self.store.file.redo) |*redo| redo else return null;
        var txn = try self.store.beginRead();
        defer txn.abort();
        const file = try txn.readFile();
        const redo = if (file.redo) |*redo| redo else return null;
        if (txn.checkpoint.redo_folded_through > since) return null;
        const mark = file.readMark(txn.checkpoint);
        const prefix = try scopePrefixAlloc(allocator, scope);
        defer allocator.free(prefix);
        const keys = redo.shared.changedKeysWithPrefixBetweenAlloc(allocator, file.runtime(), @backingInt(native.OverlayRoot.index), prefix, since, mark, own.origin) catch |err| switch (err) {
            error.ReadSnapshotReclaimed => return null,
            else => return err,
        };
        defer {
            for (keys) |key| allocator.free(key);
            allocator.free(keys);
        }
        if (@import("builtin").is_test) if (test_after_changes_listed) |hook| try hook(self);
        var result = std.ArrayListUnmanaged(native_catalog_backend.Mutation).empty;
        errdefer {
            for (result.items) |entry| {
                if (entry.namespace) |namespace| allocator.free(namespace);
                allocator.free(entry.key);
                allocator.free(entry.value);
            }
            result.deinit(allocator);
        }
        try result.ensureTotalCapacity(allocator, keys.len);
        for (keys) |key| {
            const entry = (try decodeAlloc(allocator, scope, key, "")) orelse continue;
            allocator.free(entry.value);
            errdefer {
                if (entry.namespace) |namespace| allocator.free(namespace);
                allocator.free(entry.key);
            }
            const value = try file.getIndexCatalogRecordAtMarkAlloc(allocator, key, txn.checkpoint, mark);
            result.appendAssumeCapacity(.{ .namespace = entry.namespace, .key = entry.key, .value = value orelse "", .is_delete = value == null });
        }
        return .{ .through = mark, .mutations = try result.toOwnedSlice(allocator) };
    }

    /// perf/lwa-maint-serialize: see `native_catalog_backend.Sink
    /// .pauseMaintenance`'s own doc comment.
    fn pauseMaintenance(ptr: *anyopaque) void {
        const self: *Sink = @ptrCast(@alignCast(ptr));
        self.store.beginMultiCommitSequence();
    }

    fn resumeMaintenance(ptr: *anyopaque) void {
        const self: *Sink = @ptrCast(@alignCast(ptr));
        self.store.endMultiCommitSequence();
    }

    fn submitTogether(ptr: *anyopaque, batches: *const [2]native_catalog_backend.ScopedMutations) anyerror!void {
        const self: *Sink = @ptrCast(@alignCast(ptr));
        const Context = struct {
            allocator: Allocator,
            batches: *const [2]native_catalog_backend.ScopedMutations,

            fn apply(raw: *anyopaque, file: *native.NativeFile) anyerror!void {
                const context: *@This() = @ptrCast(@alignCast(raw));
                for (context.batches) |batch| {
                    try applyMutations(context.allocator, file, batch.scope, batch.mutations);
                }
            }
        };
        const scopes = [_][]const u8{ batches[0].scope, batches[1].scope };
        var context: Context = .{ .allocator = self.allocator, .batches = batches };
        try self.store.submitIndexMutationForScopes(&scopes, &context, Context.apply);
    }

    fn submit(ptr: *anyopaque, scope: []const u8, mutations: []const native_catalog_backend.Mutation, durable: bool) anyerror!void {
        const self: *Sink = @ptrCast(@alignCast(ptr));
        if (mutations.len == 0) return;
        var ctx = ApplyCtx{ .scope = scope, .mutations = mutations, .allocator = self.allocator };
        // `durable` threads straight through to docstore.Store's own
        // group-commit queue, exactly as lite/index_storage.zig's
        // appendFileAbsolute already does for its own caller-supplied `sync`
        // flag: `durable=false` makes the mutation visible through the next
        // native checkpoint read without forcing its own `syncData` (see
        // native.zig's commitTransactionWithDurability's deferred-
        // publication path) -- the ride-along commit this backend's
        // `NamespaceTxn.setDurable(false)` asks for.
        try self.store.submitIndexMutationForScope(scope, &ctx, ApplyCtx.apply, durable);
    }

    /// `native_catalog_backend.Sink.submitDeferred`: like `submit` with
    /// `durable = false`, but never blocks. Routes through
    /// `Store.stageRideAlong` directly (not `submitIndexMutation`, which
    /// always leads -- and closes -- its own one-member group via
    /// `Store.stage`, exactly the "11 metric-build passes -> 11 commits"
    /// problem the design doc's §3.2a "group membership, not standalone
    /// commits" note describes): this lets several ride-along commits
    /// issued back to back (one per background maintenance pass) join the
    /// SAME eventual group-commit instead of each leading its own.
    fn submitDeferred(ptr: *anyopaque, scope: []const u8, mutations: []const native_catalog_backend.Mutation) anyerror!native_catalog_backend.Pending {
        const self: *Sink = @ptrCast(@alignCast(ptr));
        // A maintenance snapshot's index content must not ride along: a
        // later group can carry the serving store's own index commits, built
        // from state that does not include this one. Commit it now, under the
        // writer admission that fences stale snapshot publications.
        if (self.store.write_target != null) {
            try submit(ptr, scope, mutations, false);
            return .{ .ptr = undefined, .waitFn = completedWait };
        }
        const ctx = try self.allocator.create(DeferredApplyCtx);
        errdefer self.allocator.destroy(ctx);
        const owned_scope = try self.allocator.dupe(u8, scope);
        errdefer self.allocator.free(owned_scope);
        const owned_mutations = try dupeMutationsAlloc(self.allocator, mutations);
        errdefer freeDupedMutations(self.allocator, owned_mutations);
        ctx.* = .{
            .allocator = self.allocator,
            .scope = owned_scope,
            .mutations = owned_mutations,
            .ticket = undefined,
        };
        // `stageRideAlong` only enqueues (it never leads, so this never
        // blocks on another group's fsync, or on this one's); `ctx.ticket`
        // is written here, on this thread, before `submitDeferred` returns
        // the `Pending` that exposes it -- `apply` above never reads
        // `ctx.ticket`, so there is no race with whichever other thread
        // eventually drains the queue and calls it.
        ctx.ticket = try self.store.stageRideAlong(.{
            .context = ctx,
            .apply = DeferredApplyCtx.apply,
            .index_only = true,
        });
        return .{ .ptr = ctx, .waitFn = DeferredApplyCtx.wait };
    }

    fn completedWait(_: *anyopaque) anyerror!void {}

    fn deleteScope(ptr: *anyopaque, scope: []const u8) anyerror!void {
        const self: *Sink = @ptrCast(@alignCast(ptr));
        const prefix = try scopePrefixAlloc(self.allocator, scope);
        defer self.allocator.free(prefix);
        const Request = struct {
            prefix: []const u8,
            fn run(context: *anyopaque, file: *native.NativeFile) !void {
                const request: *@This() = @ptrCast(@alignCast(context));
                try file.deleteIndexCatalogPrefix(request.prefix, null);
            }
        };
        var request = Request{ .prefix = prefix };
        try self.store.submitIndexScopeDeletion(scope, prefix, &request, Request.run);
    }

    fn loadMirror(ptr: *anyopaque, scope: []const u8, builder: *native_catalog_backend.MirrorBuilder) anyerror!void {
        const self: *Sink = @ptrCast(@alignCast(ptr));
        self.store.noteLoadedIndexScope(scope);
        var txn = try self.store.beginRead();
        defer txn.abort();
        const file = try txn.readFile();
        const prefix = try scopePrefixAlloc(builder.allocator, scope);
        defer builder.allocator.free(prefix);
        var cursor = try file.indexCatalogCursor(txn.checkpoint, prefix);
        defer cursor.deinit();
        const Scan = struct {
            scope: []const u8,
            builder: *native_catalog_backend.MirrorBuilder,

            fn visit(ctx: @This(), full_key: []const u8, value: native.CatalogCursor.Value) !void {
                const key = try decodeKey(ctx.scope, full_key) orelse return;
                try ctx.builder.add(key.namespace, key.key, value);
            }
        };
        const scan = Scan{ .scope = scope, .builder = builder };
        while (try cursor.visitNext(scan, Scan.visit)) {}
    }

    fn loadAllAlloc(ptr: *anyopaque, allocator: Allocator, scope: []const u8) anyerror![]native_catalog_backend.Entry {
        return loadEntriesAlloc(ptr, allocator, scope, false);
    }

    fn loadKeysAlloc(ptr: *anyopaque, allocator: Allocator, scope: []const u8) anyerror![]native_catalog_backend.Entry {
        return loadEntriesAlloc(ptr, allocator, scope, true);
    }

    fn loadEntriesAlloc(ptr: *anyopaque, allocator: Allocator, scope: []const u8, comptime keys_only: bool) ![]native_catalog_backend.Entry {
        const self: *Sink = @ptrCast(@alignCast(ptr));
        // Unconditional: a maintenance snapshot's DB loads its indexes during
        // open, before the snapshot is given its write target.
        self.store.noteLoadedIndexScope(scope);
        // The doc map is read through `loadOneAlloc` only; never mirrored.
        return try self.loadScopeAlloc(allocator, scope, .mirrored, keys_only);
    }

    fn loadTipAlloc(ptr: *anyopaque, allocator: Allocator, scope: []const u8) anyerror![]native_catalog_backend.Entry {
        const self: *Sink = @ptrCast(@alignCast(ptr));
        return try self.loadScopeAlloc(allocator, scope, .tip, true);
    }

    fn loadScopeAlloc(self: *Sink, allocator: Allocator, scope: []const u8, which: enum { mirrored, tip }, comptime keys_only: bool) ![]native_catalog_backend.Entry {
        var txn = try self.store.beginRead();
        defer txn.abort();
        const file = try txn.readFile();

        const prefix = switch (which) {
            .mirrored => try scopePrefixAlloc(allocator, scope),
            .tip => try durableKeyAlloc(allocator, scope, native_catalog_backend.tip_namespace, ""),
        };
        defer allocator.free(prefix);

        var cursor = try file.indexCatalogCursor(txn.checkpoint, prefix);
        defer cursor.deinit();

        var result = std.ArrayListUnmanaged(native_catalog_backend.Entry).empty;
        errdefer {
            for (result.items) |e| {
                if (e.namespace) |n| allocator.free(n);
                allocator.free(e.key);
                allocator.free(e.value);
            }
            result.deinit(allocator);
        }
        while (true) {
            try result.ensureUnusedCapacity(allocator, 1);
            const decoded = if (keys_only) entry: {
                const record = (try cursor.next()) orelse break;
                defer file.allocator.free(record.key);
                break :entry try decodeAlloc(allocator, scope, record.key, "");
            } else entry: {
                const record = (try cursor.nextRecordAlloc(allocator)) orelse break;
                defer allocator.free(record.key);
                defer allocator.free(record.value);
                break :entry try decodeAlloc(allocator, scope, record.key, record.value);
            };
            const entry = decoded orelse continue;
            const is_tip = if (entry.namespace) |n| std.mem.eql(u8, n, native_catalog_backend.tip_namespace) else false;
            if (is_tip != (which == .tip)) {
                if (entry.namespace) |n| allocator.free(n);
                allocator.free(entry.key);
                allocator.free(entry.value);
                continue;
            }
            result.appendAssumeCapacity(entry);
        }
        return try result.toOwnedSlice(allocator);
    }

    fn loadMany(ptr: *anyopaque, allocator: Allocator, scope: []const u8, keys: []const native_catalog_backend.Mutation, values: []?[]const u8) anyerror!void {
        const self: *Sink = @ptrCast(@alignCast(ptr));
        var txn = try self.store.beginRead();
        defer txn.abort();
        const file = try txn.readFile();
        for (keys, values) |key, *value| {
            const durable_key = try durableKeyAlloc(self.allocator, scope, key.namespace, key.key);
            defer self.allocator.free(durable_key);
            value.* = try file.getIndexCatalogRecordAtCheckpointAlloc(allocator, durable_key, txn.checkpoint);
        }
    }

    /// One committed record, read from the file at its current tip.
    fn loadOneAlloc(ptr: *anyopaque, allocator: Allocator, scope: []const u8, namespace: ?[]const u8, key: []const u8) anyerror!?[]u8 {
        const self: *Sink = @ptrCast(@alignCast(ptr));
        var txn = try self.store.beginRead();
        defer txn.abort();
        const file = try txn.readFile();
        const durable_key = try durableKeyAlloc(allocator, scope, namespace, key);
        defer allocator.free(durable_key);
        return try file.getIndexCatalogRecordAtCheckpointAlloc(allocator, durable_key, txn.checkpoint);
    }
};

test "native catalog sink key encoding round-trips through decode" {
    const a = std.testing.allocator;
    const key = try durableKeyAlloc(a, "/lite-text/full_text_index_v0/index", "segments", "\x00\x01\x02binary-key");
    defer a.free(key);

    const decoded = try decodeAlloc(a, "/lite-text/full_text_index_v0/index", key, "value-bytes");
    try std.testing.expect(decoded != null);
    defer {
        if (decoded.?.namespace) |n| a.free(n);
        a.free(decoded.?.key);
        a.free(decoded.?.value);
    }
    try std.testing.expectEqualStrings("segments", decoded.?.namespace.?);
    try std.testing.expectEqualStrings("\x00\x01\x02binary-key", decoded.?.key);
    try std.testing.expectEqualStrings("value-bytes", decoded.?.value);
}

test "native catalog sink key encoding handles the unnamed namespace" {
    const a = std.testing.allocator;
    const key = try durableKeyAlloc(a, "scope-a", null, "plain-key");
    defer a.free(key);

    const decoded = try decodeAlloc(a, "scope-a", key, "v");
    try std.testing.expect(decoded != null);
    defer {
        a.free(decoded.?.key);
        a.free(decoded.?.value);
    }
    try std.testing.expect(decoded.?.namespace == null);
    try std.testing.expectEqualStrings("plain-key", decoded.?.key);
}

test "native catalog sink key encoding disambiguates scopes that share a prefix" {
    const a = std.testing.allocator;
    const key_a = try durableKeyAlloc(a, "a", "meta", "k");
    defer a.free(key_a);
    const key_ab = try durableKeyAlloc(a, "ab", "meta", "k");
    defer a.free(key_ab);

    try std.testing.expect(!std.mem.eql(u8, key_a, key_ab));
    try std.testing.expect(try decodeAlloc(a, "ab", key_a, "v") == null);
    if (try decodeAlloc(a, "a", key_ab, "v")) |decoded| {
        // Must not decode as a ("ab"'s scope prefix match for "a" fails
        // because the byte right after "a" is 'b', not the NUL separator).
        defer {
            if (decoded.namespace) |n| a.free(n);
            a.free(decoded.key);
            a.free(decoded.value);
        }
        return error.TestUnexpectedResult;
    }
}

test "native catalog sink commits scoped graph records as one member" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/ncat-pair.aflite", .{tmp.sub_path});
    defer a.free(path);
    var store = try docstore.Store.createWithOptions(a, path, .{ .use_redo_log = true, .io = std.testing.io });
    defer store.close();

    var sink: Sink = .{ .store = &store, .allocator = a };
    const forward = native_catalog_backend.ScopedMutations{
        .scope = "/graph/outgoing",
        .mutations = &.{.{ .namespace = null, .key = "edge", .value = "target" }},
    };
    const invalid = native_catalog_backend.ScopedMutations{
        .scope = "/graph/reverse",
        .mutations = &.{.{ .namespace = native_catalog_backend.resolve_namespace, .key = "resolver", .value = "" }},
    };
    try std.testing.expectError(error.InvalidResolver, sink.sink().submitTogether.?(&sink, &.{ forward, invalid }));
    const leaked = try Sink.loadOneAlloc(&sink, a, forward.scope, null, "edge");
    defer if (leaked) |bytes| a.free(bytes);
    try std.testing.expect(leaked == null);

    const reverse = native_catalog_backend.ScopedMutations{
        .scope = invalid.scope,
        .mutations = &.{.{ .namespace = null, .key = "edge", .value = "source" }},
    };
    const before = store.file.committedSequence();
    try sink.sink().submitTogether.?(&sink, &.{ forward, reverse });
    try std.testing.expectEqual(before + 1, store.file.committedSequence());
    for ([_]native_catalog_backend.ScopedMutations{ forward, reverse }) |batch| {
        const value = (try Sink.loadOneAlloc(&sink, a, batch.scope, null, "edge")) orelse return error.MissingEdge;
        defer a.free(value);
        try std.testing.expectEqualStrings(batch.mutations[0].value, value);
    }
}

fn freeChanges(a: Allocator, changes: native_catalog_backend.Changes) void {
    for (changes.mutations) |entry| {
        if (entry.namespace) |namespace| a.free(namespace);
        a.free(entry.key);
        a.free(entry.value);
    }
    a.free(changes.mutations);
}

/// A commit by another handle on the file.
fn submitAsPeer(store: *docstore.Store, catalog: native_catalog_backend.Sink, scope: []const u8, mutations: []const native_catalog_backend.Mutation) !void {
    const own_origin = store.file.redo.?.origin;
    store.file.redo.?.origin = own_origin +% 1;
    defer store.file.redo.?.origin = own_origin;
    try catalog.submit(catalog.ptr, scope, mutations, true);
}

fn findChange(changes: native_catalog_backend.Changes, namespace: ?[]const u8, key: []const u8) ?native_catalog_backend.Mutation {
    for (changes.mutations) |entry| {
        const same_namespace = if (namespace) |n| entry.namespace != null and std.mem.eql(u8, entry.namespace.?, n) else entry.namespace == null;
        if (same_namespace and std.mem.eql(u8, entry.key, key)) return entry;
    }
    return null;
}

// The change feed names another handle's records of one scope, with their
// values, never this handle's own, and gives none once a fold may have
// carried commits past the history.
test "native catalog sink change feed lists other writers' records until a fold" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/ncat-feed.aflite", .{tmp.sub_path});
    defer a.free(path);
    var store = try docstore.Store.createWithOptions(a, path, .{ .use_redo_log = true, .io = std.testing.io });
    defer store.close();
    var sink: Sink = .{ .store = &store, .allocator = a };
    const catalog = sink.sink();
    const since = catalog.committedSequence.?(catalog.ptr);

    try catalog.submit(catalog.ptr, "/a", &.{.{ .namespace = "meta", .key = "own", .value = "1" }}, true);
    {
        const changes = (try catalog.changesSince.?(catalog.ptr, a, "/a", since)).?;
        defer freeChanges(a, changes);
        try std.testing.expect(changes.through > since);
        try std.testing.expectEqual(@as(usize, 0), changes.mutations.len);
    }

    try submitAsPeer(&store, catalog, "/a", &.{
        .{ .namespace = "segments", .key = "\x00\x01" ++ "x", .value = "s" },
        .{ .namespace = null, .key = "plain", .value = "p" },
    });
    try submitAsPeer(&store, catalog, "/ab", &.{.{ .namespace = "meta", .key = "other-scope", .value = "o" }});
    try submitAsPeer(&store, catalog, "/a", &.{.{ .namespace = null, .key = "plain", .is_delete = true }});
    {
        const changes = (try catalog.changesSince.?(catalog.ptr, a, "/a", since)).?;
        defer freeChanges(a, changes);
        try std.testing.expectEqual(catalog.committedSequence.?(catalog.ptr), changes.through);
        try std.testing.expectEqual(@as(usize, 2), changes.mutations.len);
        const segment = findChange(changes, "segments", "\x00\x01x").?;
        try std.testing.expectEqualStrings("s", segment.value);
        try std.testing.expect(!segment.is_delete);
        try std.testing.expect(findChange(changes, null, "plain").?.is_delete);
    }

    try store.checkpointRedoLog();
    try std.testing.expect((try catalog.changesSince.?(catalog.ptr, a, "/a", since)) == null);
    // From the fold on, the history is complete again.
    const folded = catalog.committedSequence.?(catalog.ptr);
    const changes = (try catalog.changesSince.?(catalog.ptr, a, "/a", folded)).?;
    defer freeChanges(a, changes);
    try std.testing.expectEqual(@as(usize, 0), changes.mutations.len);
}

// A peer that merges a level-0 record away while the feed is being read
// lands wholly after the cut: the record listed is read as it was at the
// cut, not as already merged, and the next read picks up the merge.
test "native catalog sink change feed reads values at the cut it lists keys through" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/ncat-feed-cut.aflite", .{tmp.sub_path});
    defer a.free(path);
    var store = try docstore.Store.createWithOptions(a, path, .{ .use_redo_log = true, .io = std.testing.io });
    defer store.close();
    var sink: Sink = .{ .store = &store, .allocator = a };
    const catalog = sink.sink();
    const since = catalog.committedSequence.?(catalog.ptr);
    try submitAsPeer(&store, catalog, "/a", &.{.{ .namespace = "l0", .key = "A", .value = "segment-a" }});

    const Merge = struct {
        fn run(target: *Sink) anyerror!void {
            Sink.test_after_changes_listed = null;
            const merged = target.sink();
            try submitAsPeer(target.store, merged, "/a", &.{
                .{ .namespace = "l0", .key = "A", .is_delete = true },
                .{ .namespace = "segments", .key = "B", .value = "segment-b" },
            });
        }
    };
    Sink.test_after_changes_listed = Merge.run;
    defer Sink.test_after_changes_listed = null;
    const first = (try catalog.changesSince.?(catalog.ptr, a, "/a", since)).?;
    defer freeChanges(a, first);
    try std.testing.expectEqual(@as(usize, 1), first.mutations.len);
    const listed = findChange(first, "l0", "A").?;
    try std.testing.expect(!listed.is_delete);
    try std.testing.expectEqualStrings("segment-a", listed.value);
    try std.testing.expect(first.through < catalog.committedSequence.?(catalog.ptr));

    const second = (try catalog.changesSince.?(catalog.ptr, a, "/a", first.through)).?;
    defer freeChanges(a, second);
    try std.testing.expect(findChange(second, "l0", "A").?.is_delete);
    try std.testing.expectEqualStrings("segment-b", findChange(second, "segments", "B").?.value);
}

test "native catalog sink: a mid-stream index admission is visible to loadAllAlloc before any checkpoint" {
    // §9.7c: this is the exact seam every full-text/dense/sparse/graph
    // native-catalog managed index seeds its in-process mirror through
    // at open (`Backend.init`'s own `loadAllAlloc` call) and the exact
    // seam every write afterward goes through (`submit`) -- simulating
    // "an index admits a record mid-stream, with no checkpoint" at the
    // layer the redo-log overlay fix in this branch actually covers.
    //
    // The real end-to-end path (`db.addIndex` actually creating a
    // dense/sparse/graph index) currently fails for an unrelated reason
    // on its very first call -- a write-path LogFull/OutcomeUnknown bug
    // in index creation's own `deleteTree` (`installIndexForReconciliation`
    // -> `addWithAtomicMutation` -> `addWithOptions` ->
    // `prepareStorageForFreshCatalogEntry` -> `deleteTree`, via
    // `submitIndexMutation`'s own `waitSequence`), tracked separately
    // from this branch's own read-path work; see this branch's report.
    // This test exercises the read half of that scenario directly,
    // through `submitIndexMutation`/`loadAllAlloc` rather than through
    // the currently-broken creation path.
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/ncat-sink-mid-stream.aflite", .{tmp.sub_path});
    defer a.free(path);

    var store = try docstore.Store.createWithOptions(a, path, .{ .use_redo_log = true, .io = std.testing.io });
    defer store.close();

    var sink: Sink = .{ .store = &store, .allocator = a };
    const iface = sink.sink();
    const scope = "/dense-index-1";

    try iface.submit(iface.ptr, scope, &.{
        .{ .namespace = "segments", .key = "range:0001", .value = "seg-one" },
        .{ .namespace = "segments", .key = "range:0002", .value = "seg-two" },
        .{ .namespace = "meta", .key = "dims", .value = "768" },
    }, true);

    const findEntry = struct {
        fn run(entries: []const native_catalog_backend.Entry, namespace: []const u8, key: []const u8) ?[]const u8 {
            for (entries) |e| {
                if (e.namespace == null) continue;
                if (std.mem.eql(u8, e.namespace.?, namespace) and std.mem.eql(u8, e.key, key)) return e.value;
            }
            return null;
        }
    }.run;
    const freeEntries = struct {
        fn run(alloc: Allocator, entries: []native_catalog_backend.Entry) void {
            for (entries) |e| {
                if (e.namespace) |n| alloc.free(n);
                alloc.free(e.key);
                alloc.free(e.value);
            }
            alloc.free(entries);
        }
    }.run;

    // No checkpoint call anywhere above: every one of those three
    // records lives only in the redo-log overlay right now. Before the
    // `OverlayScanState` gate fix in this branch, a fresh `beginRead`'s
    // separately-opened `generation.file` silently saw zero records
    // here whenever the checkpoint it was handed (tracked, genuinely
    // current) didn't match `generation.file`'s own frozen snapshot --
    // exactly the same overlay-blind-scan bug `docstore.Cursor` hit.
    const loaded = try iface.loadAllAlloc(iface.ptr, a, scope);
    defer freeEntries(a, loaded);
    try std.testing.expectEqual(@as(usize, 3), loaded.len);
    try std.testing.expectEqualStrings("seg-one", findEntry(loaded, "segments", "range:0001").?);
    try std.testing.expectEqualStrings("seg-two", findEntry(loaded, "segments", "range:0002").?);
    try std.testing.expectEqualStrings("768", findEntry(loaded, "meta", "dims").?);

    // A follow-up write -- delete one record, overwrite none, admit a
    // new one -- still with no checkpoint. The overlay must merge
    // put/delete here exactly like the plain document/catalog scans do.
    try iface.submit(iface.ptr, scope, &.{
        .{ .namespace = "segments", .key = "range:0001", .is_delete = true },
        .{ .namespace = "segments", .key = "range:0003", .value = "seg-three" },
    }, true);

    const reloaded = try iface.loadAllAlloc(iface.ptr, a, scope);
    defer freeEntries(a, reloaded);
    try std.testing.expectEqual(@as(usize, 3), reloaded.len);
    try std.testing.expectEqual(@as(?[]const u8, null), findEntry(reloaded, "segments", "range:0001"));
    try std.testing.expectEqualStrings("seg-two", findEntry(reloaded, "segments", "range:0002").?);
    try std.testing.expectEqualStrings("seg-three", findEntry(reloaded, "segments", "range:0003").?);
    try std.testing.expectEqualStrings("768", findEntry(reloaded, "meta", "dims").?);

    try iface.submit(iface.ptr, scope, &.{
        .{ .namespace = native_catalog_backend.tip_namespace, .key = "doc", .value = "version" },
    }, true);
    const tip = try iface.loadTipAlloc.?(iface.ptr, a, scope);
    defer freeEntries(a, tip);
    try std.testing.expectEqual(@as(usize, 1), tip.len);
    try std.testing.expectEqualStrings("doc", tip[0].key);
    try std.testing.expectEqualStrings("", tip[0].value);

    const keys = try iface.loadKeysAlloc.?(iface.ptr, a, scope);
    defer freeEntries(a, keys);
    try std.testing.expectEqual(reloaded.len, keys.len);
    for (keys) |entry| {
        try std.testing.expectEqualStrings("", entry.value);
        try std.testing.expect(findEntry(reloaded, entry.namespace.?, entry.key) != null);
    }
}

test "native catalog mirror fills external values within one payload allocation" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/mirror.aflite", .{tmp.sub_path});
    defer a.free(path);
    const scope = "/mirror";
    const data = try a.alloc(u8, 1024 * 1024);
    defer a.free(data);
    for (data, 0..) |*byte, i| byte.* = @truncate(i);
    for ([_]bool{ false, true }) |redo| {
        const file_path = try std.fmt.allocPrint(a, "{s}-{d}", .{ path, @intFromBool(redo) });
        defer a.free(file_path);
        var store = try docstore.Store.createWithOptions(a, file_path, .{ .use_redo_log = redo, .io = std.testing.io });
        defer store.close();
        var sink = Sink{ .store = &store, .allocator = a };
        const iface = sink.sink();
        try iface.submit(iface.ptr, scope, &.{
            .{ .namespace = "segments", .key = "large", .value = data },
            .{ .namespace = null, .key = "small", .value = "value" },
            .{ .namespace = native_catalog_backend.tip_namespace, .key = "tip", .value = data },
        }, true);
        const buffer = try a.alloc(u8, data.len + 16384);
        defer a.free(buffer);
        var fixed = std.heap.FixedBufferAllocator.init(buffer);
        var backend = try native_catalog_backend.Backend.init(fixed.allocator(), .{ .scope = scope, .sink = iface });
        defer backend.close();
        try std.testing.expectEqual(@as(usize, 2), backend.state.state.tree.count());
        try std.testing.expect(backend.state.state.tree.get(native_catalog_backend.tip_namespace, "tip") == null);
        var runtime = try backend.runtimeNamespaceStore(a);
        defer runtime.deinit();
        var txn = try runtime.beginRead();
        defer txn.abort();
        try std.testing.expectEqualSlices(u8, data, try txn.get(.{ .name = "segments" }, "large"));
        try std.testing.expectEqualStrings("value", try txn.get(.{ .name = null }, "small"));
    }
}

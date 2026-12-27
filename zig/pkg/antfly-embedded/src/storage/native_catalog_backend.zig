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

//! A `backend_erased.NamespaceStore`-conformant main backend whose reads are
//! served from an in-process ordered-tree mirror (the same snapshot-isolated
//! structure `mem_backend.zig` uses -- this file mirrors its `NamespaceTxn`
//! closely), but whose writes are durably committed through an injected
//! `Sink`: exactly one `Sink.submit` call per `NamespaceTxn.commit()`,
//! covering every key written during that transaction.
//!
//! This file has no Lite-specific (`lite/*`) or native-`.aflite`-specific
//! imports: it only knows about `Sink`, a small `*anyopaque` + function-
//! pointer interface. The concrete Sink that durably persists mutations as
//! native index-catalog records (`lite/native.zig`'s `putIndexCatalogRecord*`
//! family, via `lite/docstore.zig`'s group-commit queue) lives in
//! `lite/native_catalog_sink.zig`, so this file keeps compiling (and
//! staying inert) for the hosted `antfly` build, which has no `lite/` tree.
//!
//! Used as `PersistentIndex`'s `.native_catalog` `MainBackend` (see
//! `persistent.zig`). The point: one `MainTxn.commit()` -- which through the
//! `.lsm` backend costs several LSM-WAL-backed native commits via
//! `lite/index_storage.zig`'s virtual filesystem -- costs exactly one
//! durable native commit here, regardless of how many keys it touches.

const std = @import("std");
const platform_atomic = @import("antfly_platform").atomic;
const platform_sync = @import("antfly_platform").sync;
const Allocator = std.mem.Allocator;
const backend_adapter = @import("backend_adapter.zig");
const backend_erased = @import("backend_erased.zig");
const backend_types = @import("backend_types.zig");
const ordered = @import("mem_ordered.zig");
// Diagnostic-only (test-build-gated); see write_amplification_trace.zig.
// Pushed here, once, so every `.native_catalog`-backed consumer --
// `persistent.zig`'s text index today, `sparse/sparse.zig`'s sparse index
// as of WS4-for-vectors -- gets the same `.main_txn_commit` attribution
// without its own call site. Safe to nest under a caller's own
// `wal_trace.scope(.main_txn_commit)` (e.g. `persistent.zig`'s `MainTxn.
// commit`): pushing the same tag twice is a no-op past the first push.
const wal_trace = @import("write_amplification_trace.zig");

/// One key's value in a namespace, as loaded from the durable sink.
/// `namespace == null` means the unnamed/default namespace.
pub const Entry = struct {
    namespace: ?[]const u8,
    key: []const u8,
    value: []const u8,
};

/// Builds an unpublished mirror one record at a time. A failed scan
/// releases the entire partial tree; existing readers keep their snapshot.
pub const MirrorBuilder = struct {
    allocator: Allocator,
    tree: ordered.Tree = .empty,
    tip_reads: bool,

    pub fn add(self: *MirrorBuilder, namespace: ?[]const u8, key: []const u8, source: anytype) !void {
        if ((self.tip_reads and isTipNamespace(namespace)) or isStagedOnly(namespace)) return;
        const next = try self.tree.putFrom(self.allocator, namespace, key, source);
        self.tree.release(self.allocator);
        self.tree = next;
    }
};

/// One mutation applied during a transaction, replayed into the sink at
/// commit time, in the order `put`/`delete` were called.
pub const Mutation = struct {
    namespace: ?[]const u8,
    key: []const u8,
    value: []const u8 = "",
    is_delete: bool = false,
};

/// `Sink.changesSince`'s result: every changed record's state at `through`.
pub const Changes = struct {
    through: u64,
    mutations: []Mutation,
};

/// An outstanding, not-yet-waited-on commit of a `.ride_along` `Sink.submit`
/// (see `Sink.submitDeferred`). Opaque: `Backend` never needs to know what
/// concrete thing `ptr` is (a `lite/docstore.zig` `Store.Ticket`'s container,
/// for `native_catalog_sink.zig`'s implementation), only that `wait()` must
/// run exactly once, eventually, to free it and observe its error (if any).
/// This is what lets several ride-along `NamespaceTxn.commit()`s -- e.g. one
/// per background pass of a multi-pass maintenance sweep -- each return
/// immediately (this backend's own in-memory mirror is already updated by
/// the time `commit()` returns, independent of this) instead of each
/// blocking on its own durability barrier; see `Backend.pending_ride_along`.
pub const Pending = struct {
    ptr: *anyopaque,
    waitFn: *const fn (ptr: *anyopaque) anyerror!void,

    pub fn wait(self: Pending) anyerror!void {
        return self.waitFn(self.ptr);
    }
};

/// Durable storage underlying this backend's in-memory mirror. Implemented
/// concretely by `lite/native_catalog_sink.zig` against a Lite `.aflite`
/// file's native index-catalog records. A single `Sink` value may be shared
/// by every `PersistentIndex` in one Lite DB (it wraps one `docstore.Store`);
/// `scope` disambiguates which index's records a call addresses, so the
/// sink's own durable keys never collide across indexes sharing one `.aflite`
/// file's native index-catalog root.
pub const ScopedMutations = struct {
    scope: []const u8,
    mutations: []const Mutation,
};

pub const Sink = struct {
    pub fn protectScratch(sink: ?Sink) bool {
        return if (sink) |catalog| catalog.scratch_policy == .encrypted else false;
    }

    /// A new catalog adapter must explicitly opt into plaintext scratch.
    scratch_policy: enum { encrypted, plaintext } = .encrypted,
    ptr: *anyopaque,
    /// Apply every mutation in `mutations`, in order, as ONE native
    /// transaction (one `syncData`/checkpoint publication if `durable`, or
    /// a visible-but-not-yet-synced ride-along commit otherwise -- see
    /// `NamespaceTxn.setDurable`), or none of them on failure. `mutations`
    /// is only valid for the duration of the call.
    submit: *const fn (ptr: *anyopaque, scope: []const u8, mutations: []const Mutation, durable: bool) anyerror!void,
    /// Commits every supplied scope in one durable transaction.
    submitTogether: ?*const fn (*anyopaque, *const [2]ScopedMutations) anyerror!void = null,
    /// Loads every entry currently committed under this sink's scope, to
    /// seed the in-memory mirror on open. Called once, synchronously, from
    /// `Backend.init`. The returned slice and every entry's bytes are
    /// allocated with the given allocator and freed by the caller
    /// immediately after use.
    loadAllAlloc: *const fn (ptr: *anyopaque, allocator: Allocator, scope: []const u8) anyerror![]Entry,
    /// Optional single-checkpoint scan. Each value is read directly into
    /// the immutable mirror, without retaining a second catalog-sized list.
    loadMirror: ?*const fn (*anyopaque, []const u8, *MirrorBuilder) anyerror!void = null,
    /// Optional: one committed entry read straight from the file, never from
    /// this backend's mirror. With it, the `tip_namespace` records stay out of
    /// the mirror and are always read this way (see `tip_namespace`).
    loadOneAlloc: ?*const fn (ptr: *anyopaque, allocator: Allocator, scope: []const u8, namespace: ?[]const u8, key: []const u8) anyerror!?[]u8 = null,
    /// Reads all keys at one durable checkpoint. Results use the supplied arena.
    loadMany: ?*const fn (ptr: *anyopaque, allocator: Allocator, scope: []const u8, keys: []const Mutation, values: []?[]const u8) anyerror!void = null,
    /// With `loadOneAlloc`: every committed `tip_namespace` key of `scope`
    /// (which `loadAllAlloc` leaves out), for removing them all. Values may
    /// be empty because deletion only consumes the keys.
    loadTipAlloc: ?*const fn (ptr: *anyopaque, allocator: Allocator, scope: []const u8) anyerror![]Entry = null,
    /// Whether `submit` runs a commit's `Resolver`s itself, while applying
    /// the commit at the file's tip. When false, the backend resolves them
    /// against its own view before submitting (a single-process sink).
    resolves: bool = false,
    /// Like loadAllAlloc, with empty values allocated by the same allocator.
    loadKeysAlloc: ?*const fn (ptr: *anyopaque, allocator: Allocator, scope: []const u8) anyerror![]Entry = null,
    deleteScope: ?*const fn (ptr: *anyopaque, scope: []const u8) anyerror!void = null,
    /// Optional, with `changesSince`: the file's committed sequence now. A
    /// load issued after this call reads at least through it.
    committedSequence: ?*const fn (ptr: *anyopaque) u64 = null,
    /// Optional: the records of `scope` other writers changed after
    /// committed sequence `since`, with their values, enumerated and read
    /// at one cut, and that cut's sequence. Null when the history from
    /// `since` is no longer complete (a full load is needed).
    changesSince: ?*const fn (ptr: *anyopaque, allocator: Allocator, scope: []const u8, since: u64) anyerror!?Changes = null,
    /// Optional (`null` for a `Sink` with no deferred path, e.g. the test
    /// fakes below): like `submit`, but for `durable = false` only, and
    /// never blocks waiting for the underlying group commit to apply --
    /// `mutations` is deep-copied before this returns, so the caller's own
    /// buffers (`NamespaceTxn.pending`'s arena) may be freed immediately
    /// after. Returns a `Pending` the caller must eventually `wait()` on
    /// (directly, or via `Backend.pending_ride_along`'s batching) to avoid
    /// leaking the underlying group-commit request and to observe a late
    /// failure. See the design doc's §3.2a "group membership, not
    /// standalone commits": this is what lets `NamespaceTxn.commit()` join
    /// the next group-commit queue instead of leading (and closing) its own
    /// one-member group every time, without adding a wait the caller doesn't
    /// need yet.
    submitDeferred: ?*const fn (ptr: *anyopaque, scope: []const u8, mutations: []const Mutation) anyerror!Pending = null,
    /// perf/lwa-maint-serialize: optional (`null` for a `Sink` with no
    /// background maintenance of its own, e.g. the test fakes below).
    /// Brackets a caller-driven sequence of more than one `submit`/commit
    /// that must land as one atomic-looking unit from background
    /// maintenance's point of view -- see `HBCIndex
    /// .pauseMaintenanceAcrossRemoval`'s own doc comment for the one
    /// caller (#1216's native-catalog index delete: a durable scope-clear
    /// `submit`, then a separate catalog-removal commit through a
    /// different store entirely). `pauseMaintenance` must be called
    /// before the first of those commits and `resumeMaintenance` after
    /// the last; calls must be paired and never nested.
    pauseMaintenance: ?*const fn (ptr: *anyopaque) void = null,
    resumeMaintenance: ?*const fn (ptr: *anyopaque) void = null,
};

/// Records a write reads only from the file, never from process memory: the
/// full-text doc map (one entry per live document), which is too large to
/// mirror and must always be current. When the sink has `loadOneAlloc`, this
/// namespace is never loaded into or kept in the mirror; a transaction reads
/// it from its own staged writes, then the file. See
/// docs/design/lite-performance/lite-full-text-storage.md.
pub const tip_namespace = "docmap";

/// A decision a commit makes at the tip, while it is applied under writer
/// authority, from reads of its own scope at that point: the commit's
/// earlier group members and every other process's commits included. A
/// background publication (a merge) prepares its work off the write path
/// and decides what depends on the current records (doc map entries,
/// tombstones, the segment counter) here, so it never acts on a stale view
/// and never has to be refused because the scope moved.
///
/// It reads the scope as of its position in the commit: staged first, it
/// sees nothing of the commit's own changes. `resolve` appends its mutations to
/// `outputs` (allocated from `arena`); they apply right after it, and the
/// backend applies them to its mirror once the commit succeeds. Returning
/// an error refuses the commit (`error.IndexScopeChanged` for a stale
/// publication). It may run more than once for one commit; each run starts
/// with `outputs` empty. Never stored or mirrored itself.
pub const Resolver = struct {
    ptr: *anyopaque,
    resolve: *const fn (ptr: *anyopaque, tip: TipReader, resolver: *Resolver) anyerror!void,
    arena: std.heap.ArenaAllocator,
    outputs: std.ArrayListUnmanaged(Mutation) = .empty,
    /// The mirror this resolver's decisions land in, when installs of them
    /// can run out of commit order. Each run takes the next decision stamp
    /// there: resolvers run inside their commits, one group and member at a
    /// time, so among committed decisions stamp order is commit order. A run
    /// whose commit fails leaves no trace; only installs record stamps
    /// (`Backend.applyDecided`).
    stamp_backend: ?*Backend = null,
    stamp: u64 = 0,

    pub fn init(allocator: Allocator, ptr: *anyopaque, resolve: *const fn (ptr: *anyopaque, tip: TipReader, resolver: *Resolver) anyerror!void) Resolver {
        return .{ .ptr = ptr, .resolve = resolve, .arena = .init(allocator) };
    }

    pub fn deinit(self: *Resolver) void {
        self.arena.deinit();
        self.* = undefined;
    }

    /// Runs `resolve` from a clean output list.
    pub fn run(self: *Resolver, tip: TipReader) !void {
        self.outputs = .empty;
        _ = self.arena.reset(.retain_capacity);
        try self.resolve(self.ptr, tip, self);
        if (self.stamp_backend) |backend| self.stamp = backend.decision_stamps.fetchAdd(1, .monotonic) + 1;
    }

    pub fn put(self: *Resolver, namespace: ?[]const u8, key: []const u8, value: []const u8) !void {
        const a = self.arena.allocator();
        try self.outputs.append(a, .{ .namespace = try dupeOpt(a, namespace), .key = try a.dupe(u8, key), .value = try a.dupe(u8, value) });
    }

    pub fn delete(self: *Resolver, namespace: ?[]const u8, key: []const u8) !void {
        const a = self.arena.allocator();
        try self.outputs.append(a, .{ .namespace = try dupeOpt(a, namespace), .key = try a.dupe(u8, key), .is_delete = true });
    }
};

/// One record of the resolving commit's scope, as of the point the resolver
/// runs; null when absent.
pub const TipReader = struct {
    ptr: *anyopaque,
    getFn: *const fn (ptr: *anyopaque, allocator: Allocator, namespace: ?[]const u8, key: []const u8) anyerror!?[]u8,

    pub fn get(self: TipReader, allocator: Allocator, namespace: ?[]const u8, key: []const u8) !?[]u8 {
        return self.getFn(self.ptr, allocator, namespace, key);
    }
};

pub const resolve_namespace = "\x00resolve";

/// The mutation that stages `resolver`. Its value names the resolver in this
/// process; it never reaches the file or the mirror.
pub fn resolution(resolver: *Resolver) [8]u8 {
    return std.mem.toBytes(@as(u64, @intFromPtr(resolver)));
}

pub fn isResolution(namespace: ?[]const u8) bool {
    return if (namespace) |name| std.mem.eql(u8, name, resolve_namespace) else false;
}

pub fn resolverOf(m: Mutation) !*Resolver {
    if (!isResolution(m.namespace) or m.value.len != 8) return error.InvalidResolver;
    const address = std.mem.bytesToValue(u64, m.value[0..8]);
    if (address == 0) return error.InvalidResolver;
    return @ptrFromInt(@as(usize, @intCast(address)));
}

fn isTipNamespace(namespace: ?[]const u8) bool {
    return if (namespace) |name| std.mem.eql(u8, name, tip_namespace) else false;
}

/// Staged only: never mirrored.
fn isStagedOnly(namespace: ?[]const u8) bool {
    return isResolution(namespace);
}

/// Durably removes every entry currently committed under `scope`, so a
/// later `Backend.init` for the same scope -- e.g. after the index that
/// owned it is deleted and a differently-configured index of the same name
/// is re-admitted -- starts from nothing instead of resurrecting the
/// deleted generation's stale records (dims, root node, postings, ...).
/// `durable = true`: the caller (index removal) must call this, and let it
/// complete, before committing the catalog mutation that makes the index's
/// removal visible, so a crash between the two can never leave the catalog
/// saying the index is gone while its stale scope survives underneath a
/// later re-admission. A no-op when nothing is committed under `scope`.
pub fn deleteAllForScope(allocator: Allocator, sink: Sink, scope: []const u8) !void {
    if (sink.deleteScope) |delete_scope| return delete_scope(sink.ptr, scope);
    var deletes = try ScopeDeletes.load(allocator, sink, scope);
    defer deletes.deinit();
    if (deletes.mutations.len == 0) return;
    try sink.submit(sink.ptr, scope, deletes.mutations, true);
}

/// A delete for every record committed under `scope`, for a caller that
/// commits them in its own transaction (index removal, alongside the catalog
/// mutation that makes the removal visible: neither half can land alone).
pub const ScopeDeletes = struct {
    allocator: Allocator,
    scope: []const u8,
    loaded: []Entry,
    mutations: []Mutation,

    pub fn load(allocator: Allocator, sink: Sink, scope: []const u8) !ScopeDeletes {
        const mirrored = try (sink.loadKeysAlloc orelse sink.loadAllAlloc)(sink.ptr, allocator, scope);
        const loaded = if (sink.loadTipAlloc) |load_tip| blk: {
            errdefer freeLoaded(allocator, mirrored);
            const tip = try load_tip(sink.ptr, allocator, scope);
            defer allocator.free(tip);
            errdefer for (tip) |entry| freeEntry(allocator, entry);
            const all = try allocator.alloc(Entry, mirrored.len + tip.len);
            @memcpy(all[0..mirrored.len], mirrored);
            @memcpy(all[mirrored.len..], tip);
            allocator.free(mirrored);
            break :blk all;
        } else mirrored;
        errdefer freeLoaded(allocator, loaded);
        const mutations = try allocator.alloc(Mutation, loaded.len);
        for (loaded, 0..) |entry, i| {
            mutations[i] = .{ .namespace = entry.namespace, .key = entry.key, .is_delete = true };
        }
        return .{ .allocator = allocator, .scope = scope, .loaded = loaded, .mutations = mutations };
    }

    pub fn deinit(self: *ScopeDeletes) void {
        self.allocator.free(self.mutations);
        freeLoaded(self.allocator, self.loaded);
        self.* = undefined;
    }

    fn freeLoaded(allocator: Allocator, loaded: []Entry) void {
        for (loaded) |entry| freeEntry(allocator, entry);
        allocator.free(loaded);
    }

    fn freeEntry(allocator: Allocator, entry: Entry) void {
        if (entry.namespace) |n| allocator.free(n);
        allocator.free(entry.key);
        allocator.free(entry.value);
    }
};

const State = struct {
    tree: ordered.Tree = .empty,

    fn deinit(self: *State, allocator: Allocator) void {
        self.tree.release(allocator);
        self.* = .{};
    }

    // O(1) snapshot: the persistent tree shares structure with the source.
    fn clone(self: *const State) State {
        return .{ .tree = self.tree.snapshot() };
    }

    fn get(self: *const State, namespace: backend_types.Namespace, key: []const u8) ![]const u8 {
        return self.tree.get(namespace.name, key) orelse error.NotFound;
    }

    fn put(self: *State, allocator: Allocator, namespace: backend_types.Namespace, key: []const u8, value: []const u8) !void {
        const next = try self.tree.put(allocator, namespace.name, key, value);
        self.tree.release(allocator);
        self.tree = next;
    }

    fn delete(self: *State, allocator: Allocator, namespace: backend_types.Namespace, key: []const u8) !void {
        const next = try self.tree.remove(allocator, namespace.name, key);
        self.tree.release(allocator);
        self.tree = next;
    }
};

const RcState = struct {
    refs: usize,
    state: State,
};

fn retainState(rc: *RcState) void {
    rc.refs += 1;
}

fn releaseState(allocator: Allocator, rc: *RcState) void {
    rc.refs -= 1;
    if (rc.refs == 0) {
        rc.state.deinit(allocator);
        allocator.destroy(rc);
    }
}

pub const Options = struct {
    sink: Sink,
    /// Disambiguates this backend's records from any other `PersistentIndex`
    /// sharing the same `Sink` (and therefore the same underlying native
    /// index-catalog root). Copied; the caller's `scope` need not outlive
    /// this call.
    scope: []const u8,
    backend: backend_types.OpenOptions = .{},
};

pub const Backend = struct {
    serialized_write_mutex: std.atomic.Mutex = .unlocked,
    allocator: Allocator,
    /// Advances each time the mirror's state is replaced, under `mutex`:
    /// work prepared against one state can tell whether it is still current.
    state_epoch: platform_atomic.Value(u64) = .init(0),
    /// The committed sequence through which the mirror holds every other
    /// writer's records (its own are applied as it commits): set by a full
    /// load and advanced by a change refresh.
    synced_through: platform_atomic.Value(u64) = .init(0),
    /// The sink keeps a change history, so `synced_through` means something.
    synced_known: bool = false,
    sink: Sink,
    scope: []const u8,
    open_options: backend_types.OpenOptions,
    state: *RcState,
    /// The index apply guard serializes creation with ordinary writers.
    /// Once created, the reservation also fences other write entry points
    /// until the coordinator has completed every dependent publication.
    writer_view_active: std.atomic.Value(bool) = .init(false),
    writer_view_parent: ?*Backend = null,
    writer_view_parked: bool = false,
    mutex: std.atomic.Mutex = .unlocked,
    /// Set when an externally committed write could not be applied to the
    /// in-memory mirror (`invalidateMirror`): the mirror no longer matches
    /// the durable catalog, so every later transaction fails closed instead
    /// of reading stale state or computing writes from it. Reopening the
    /// index rebuilds the mirror from the committed catalog.
    mirror_invalid: std.atomic.Value(bool) = .init(false),
    /// The next `Resolver.stamp` for this mirror's decisions.
    decision_stamps: platform_atomic.Value(u64) = .init(0),
    /// Guarded by `mutex`: per key, the stamp of the decision whose value the
    /// mirror holds, kept only while an older install may still arrive.
    applied_stamps: std.StringHashMapUnmanaged(u64) = .empty,
    /// Installs not yet applied (the owning index's pending level-0
    /// publications); stamps are recorded only while nonzero.
    pending_decisions: std.atomic.Value(u32) = .init(0),
    /// Ride-along commits (`NamespaceTxn.commit()` with `durable = false`)
    /// staged via `sink.submitDeferred` but not yet waited on (design doc
    /// §3.2a: background work rides along and is crash-recomputable, but a
    /// `Pending` still owns a heap-allocated group-commit request that
    /// must eventually be freed, and a late failure must eventually
    /// surface). Drained opportunistically -- never on a count or byte
    /// threshold of its own, which would just reintroduce the per-pass
    /// durability-barrier wait this exists to avoid; see
    /// `enqueuePendingRideAlong`. Writers to this backend are already
    /// serialized by the caller's own per-index lock
    /// (`capabilities().single_writer`), so this needs no lock of its own.
    pending_ride_along: std.ArrayListUnmanaged(Pending) = .empty,

    pub fn init(allocator: Allocator, options: Options) !Backend {
        const scope = try allocator.dupe(u8, options.scope);
        errdefer allocator.free(scope);

        // Before the load: everything committed by then is in it.
        const synced = sinkCommittedSequence(options.sink);
        var tree = try loadTree(allocator, options.sink, scope);
        errdefer tree.release(allocator);

        const rc = try allocator.create(RcState);
        rc.* = .{ .refs = 1, .state = .{ .tree = tree } };
        return .{
            .scope = scope,
            .allocator = allocator,
            .sink = options.sink,
            .open_options = options.backend,
            .state = rc,
            .synced_through = .init(synced orelse 0),
            .synced_known = synced != null,
        };
    }

    fn sinkCommittedSequence(sink: Sink) ?u64 {
        const committed = sink.committedSequence orelse return null;
        if (sink.changesSince == null) return null;
        return committed(sink.ptr);
    }

    /// Other writers' records of this scope committed since the mirror was
    /// last synced, with their current values: a refresh sized by the
    /// change. Null when the sink keeps no such history or it is no longer
    /// complete, so only a full load can refresh.
    pub const SyncedChanges = struct {
        arena: std.heap.ArenaAllocator,
        mutations: []Mutation,
        /// The committed sequence the changes run through.
        through: u64,
        /// The mirror's epoch before the values were read.
        mirror_epoch: u64,

        pub fn deinit(self: *SyncedChanges) void {
            self.arena.deinit();
            self.* = undefined;
        }
    };

    pub fn changesSinceSync(self: *Backend, allocator: Allocator) !?SyncedChanges {
        const changes_since = self.sink.changesSince orelse return null;
        if (!self.synced_known) return null;
        const since = self.synced_through.load(.acquire);
        // Before the read: anything published into the mirror after it
        // makes these changes stale.
        const mirror_epoch = self.state_epoch.load(.acquire);
        var arena = std.heap.ArenaAllocator.init(allocator);
        errdefer arena.deinit();
        const changes = (try changes_since(self.sink.ptr, arena.allocator(), self.scope, since)) orelse {
            arena.deinit();
            return null;
        };
        return .{ .arena = arena, .mutations = changes.mutations, .through = changes.through, .mirror_epoch = mirror_epoch };
    }

    /// The mirror now holds other writers' records through `through`.
    pub fn noteSyncedThrough(self: *Backend, through: u64) void {
        _ = self.synced_through.fetchMax(through, .acq_rel);
    }

    /// Fork the durable mirror for ordered preparation. The immutable tree
    /// nodes are shared with the serving backend until a write changes them.
    /// Only the host transaction may submit mutations to disk.
    pub fn forkWriterView(self: *Backend) !Backend {
        if (self.writer_view_parent != null) return error.IndexApplyBusy;
        if (self.writer_view_active.swap(true, .acq_rel)) return error.IndexApplyBusy;
        errdefer self.writer_view_active.store(false, .release);
        const scope = try self.allocator.dupe(u8, self.scope);
        errdefer self.allocator.free(scope);
        const rc = try self.allocator.create(RcState);
        errdefer self.allocator.destroy(rc);
        lockBackend(self);
        defer self.mutex.unlock();
        if (self.mirror_invalid.load(.acquire)) return error.IndexMirrorInvalid;
        rc.* = .{ .refs = 1, .state = self.state.state.clone() };
        const PrivateSink = struct {
            fn submit(_: *anyopaque, _: []const u8, _: []const Mutation, _: bool) anyerror!void {
                return error.WriterViewCannotCommit;
            }
        };
        var sink = self.sink;
        sink.submit = PrivateSink.submit;
        sink.submitDeferred = null;
        sink.deleteScope = null;
        return .{
            .allocator = self.allocator,
            .sink = sink,
            .scope = scope,
            .open_options = self.open_options,
            .state = rc,
            .writer_view_parent = self,
        };
    }

    /// Discard the private tree while retaining the runtime allocations.
    /// The index apply guard excludes preparation and durable publication.
    pub fn parkWriterView(self: *Backend) void {
        const parent = self.writer_view_parent.?;
        std.debug.assert(!self.writer_view_parked and self.state.refs == 1);
        self.state.state.deinit(self.allocator);
        self.writer_view_parked = true;
        parent.writer_view_active.store(false, .release);
    }

    pub fn resumeWriterView(self: *Backend) !void {
        const parent = self.writer_view_parent.?;
        std.debug.assert(self.writer_view_parked and self.state.refs == 1);
        if (parent.writer_view_active.swap(true, .acq_rel)) return error.IndexApplyBusy;
        errdefer parent.writer_view_active.store(false, .release);
        lockBackend(parent);
        defer parent.mutex.unlock();
        if (parent.mirror_invalid.load(.acquire)) return error.IndexMirrorInvalid;
        self.state.state = parent.state.state.clone();
        self.mirror_invalid.store(false, .release);
        self.writer_view_parked = false;
    }

    fn loadTree(allocator: Allocator, sink: Sink, scope: []const u8) !ordered.Tree {
        var builder = MirrorBuilder{ .allocator = allocator, .tip_reads = sink.loadOneAlloc != null };
        errdefer builder.tree.release(allocator);
        if (sink.loadMirror) |load| {
            try load(sink.ptr, scope, &builder);
            return builder.tree;
        }

        // Compatibility for sinks that only return allocator-owned records.
        const loaded = try sink.loadAllAlloc(sink.ptr, allocator, scope);
        defer allocator.free(loaded);
        var freed: usize = 0;
        defer for (loaded[freed..]) |entry| {
            if (entry.namespace) |n| allocator.free(n);
            allocator.free(entry.key);
            allocator.free(entry.value);
        };
        for (loaded) |entry| {
            try builder.add(entry.namespace, entry.key, entry.value);
            if (entry.namespace) |n| allocator.free(n);
            allocator.free(entry.key);
            allocator.free(entry.value);
            freed += 1;
        }
        return builder.tree;
    }

    /// Replaces the mirror with the scope as the sink now reads it, for a
    /// process that learned another one committed under this scope. Open
    /// transactions keep the state they retained. Clears an invalidated
    /// mirror: it is current again.
    pub fn reloadMirror(self: *Backend) !void {
        const synced = sinkCommittedSequence(self.sink);
        var tree = try loadTree(self.allocator, self.sink, self.scope);
        errdefer tree.release(self.allocator);
        const rc = try self.allocator.create(RcState);
        rc.* = .{ .refs = 1, .state = .{ .tree = tree } };
        lockBackend(self);
        const old = self.state;
        self.state = rc;
        _ = self.state_epoch.fetchAdd(1, .acq_rel);
        releaseState(self.allocator, old);
        self.mutex.unlock();
        if (synced) |through| self.synced_through.store(through, .release);
        self.mirror_invalid.store(false, .release);
    }

    /// A private, read-only backend over the same sink and scope, loaded
    /// from the file's tip now. Reads of it never touch this mirror.
    pub fn openTipView(self: *Backend, allocator: Allocator) !*Backend {
        const view = try allocator.create(Backend);
        errdefer allocator.destroy(view);
        view.* = try Backend.init(allocator, .{ .sink = self.sink, .scope = self.scope, .backend = .{ .read_only = true } });
        return view;
    }

    pub fn closeTipView(allocator: Allocator, view: *Backend) void {
        view.close();
        allocator.destroy(view);
    }

    /// Replaces this mirror's state with `view`'s, if the mirror is still
    /// at `expected_epoch`: nothing was published into it since the view
    /// was taken.
    pub fn adoptTipView(self: *Backend, view: *Backend, expected_epoch: u64) bool {
        lockBackend(view);
        const next = view.state;
        retainState(next);
        view.mutex.unlock();
        lockBackend(self);
        if (self.state_epoch.load(.acquire) != expected_epoch) {
            self.mutex.unlock();
            lockBackend(view);
            releaseState(view.allocator, next);
            view.mutex.unlock();
            return false;
        }
        const old = self.state;
        self.state = next;
        _ = self.state_epoch.fetchAdd(1, .acq_rel);
        releaseState(self.allocator, old);
        self.mutex.unlock();
        self.synced_through.store(view.synced_through.load(.acquire), .release);
        self.mirror_invalid.store(false, .release);
        return true;
    }

    pub fn close(self: *Backend) void {
        // Close is one of §3.2a's durability barriers: never leave a
        // ride-along `Pending` un-waited (and so its group-commit request
        // heap-leaked) just because nothing else happened to drain it.
        // Any error from a ride-along commit is unrecoverable at this point
        // (the work is designed to be safe to lose) -- it was already
        // logged/surfaced, if at all, inside `wait()`'s own implementation.
        self.drainPendingRideAlong() catch {};
        self.pending_ride_along.deinit(self.allocator);
        lockBackend(self);
        releaseState(self.allocator, self.state);
        self.clearStampsLocked();
        self.applied_stamps.deinit(self.allocator);
        self.mutex.unlock();
        self.allocator.free(self.scope);
        if (self.writer_view_parent) |parent| {
            if (!self.writer_view_parked) parent.writer_view_active.store(false, .release);
        }
        self.* = undefined;
    }

    /// Stash a ride-along commit's `Pending` for later, batched `wait()`ing
    /// (design doc §3.2a). Deliberately never drains itself on a count (or
    /// any other) threshold: with no concurrent foreground group and the
    /// idle-flush timer not yet due, nothing but that timer (or a future
    /// durable commit) ever resolves a ride-along ticket, so a `wait()`
    /// here would block for however long that takes -- re-imposing, just
    /// at a coarser granularity, the exact per-pass durability-barrier
    /// wait this exists to avoid (caught by
    /// "lite graph metric-build background passes ride along" wanting
    /// zero extra syncs: an earlier version of this function drained every
    /// 8 entries and forced the idle timer to fire mid-sequence). Draining
    /// instead happens only where `wait()` is either free (a just-returned
    /// durable commit on this same backend already covers every earlier
    /// ride-along ticket still in this list -- see `NamespaceTxn.commit`)
    /// or already required (`close`).
    fn enqueuePendingRideAlong(self: *Backend, pending: Pending) !void {
        try self.pending_ride_along.append(self.allocator, pending);
    }

    /// Waits on every accumulated ride-along `Pending`, in enqueue (so
    /// also apply/queue) order, then clears the list regardless of outcome
    /// -- a `Pending` whose `wait()` already ran must never be waited on
    /// again. Returns the first error encountered (after still waiting on
    /// the rest, so nothing downstream of it leaks), matching
    /// `driveMutationCoordinator`'s own "every member equally uncertain on
    /// a shared-commit failure" semantics.
    pub fn drainPendingRideAlong(self: *Backend) !void {
        defer self.pending_ride_along.clearRetainingCapacity();
        var first_err: ?anyerror = null;
        for (self.pending_ride_along.items) |pending| {
            pending.wait() catch |err| {
                if (first_err == null) first_err = err;
            };
        }
        if (first_err) |err| return err;
    }

    pub fn capabilities(_: *Backend) backend_types.Capabilities {
        return .{
            .ordered_ranges = true,
            .reverse_ranges = true,
            .cursors = true,
            .native_namespaces = false,
            .write_batches = .atomic,
            .single_writer = true,
            .read_snapshots = .snapshot,
        };
    }

    pub fn beginRead(self: *Backend) !NamespaceTxn {
        return try NamespaceTxn.open(self, true);
    }

    pub fn beginWrite(self: *Backend) !NamespaceTxn {
        if (self.open_options.read_only) return error.ReadOnly;
        return try NamespaceTxn.open(self, false);
    }

    pub fn beginBatch(self: *Backend) !NamespaceTxn {
        if (self.open_options.read_only) return error.ReadOnly;
        return try NamespaceTxn.open(self, false);
    }

    /// `options.durability == .ride_along` (see `backend_types.BatchOptions`
    /// and the design doc's §3.2a) marks the resulting transaction's
    /// eventual commit as background work: visible to this backend's own
    /// readers right away, but never forcing its own durable sync -- see
    /// `NamespaceTxn.setDurable`. Every other field of `options` is
    /// currently a no-op here, same as before this method inspected it.
    pub fn beginBatchWithOptions(self: *Backend, options: backend_types.BatchOptions) !NamespaceTxn {
        if (self.open_options.read_only) return error.ReadOnly;
        var txn = try NamespaceTxn.open(self, false);
        if (options.durability == .ride_along) txn.setDurable(false);
        return txn;
    }

    pub fn runtimeNamespaceStore(self: *Backend, allocator: Allocator) !backend_erased.NamespaceStore {
        return try backend_erased.namespaceStoreFrom(allocator, self, backend_types.Namespace, identityNamespace);
    }

    /// A single-namespace, flat (non-namespace-per-call) view of this
    /// backend, for callers that want a plain `backend_erased.Store`/
    /// `Batch` instead of the namespace-per-call `NamespaceStore` above:
    /// `sparse/sparse.zig`'s `SparseIndex` and dense's HBC backend (one
    /// fixed namespace), and `graph/graph.zig`'s `openEdgeStore` (the
    /// unnamed namespace -- forward/reverse adjacency is an entirely flat
    /// keyspace, one `Backend`/scope per store). Mirrors `mem_backend.zig`'s
    /// and `lsm_backend.zig`'s own `runtimeStore`/`BoundStore` shape; unlike
    /// `lsm_backend.zig`'s, this one needs no LSM-specific probe/current-scan/
    /// replay-lane specializations, since this backend has none of those.
    /// Composes `NamespaceTxn` rather than re-deriving its commit/clone-swap
    /// logic.
    pub fn runtimeStore(self: *Backend, allocator: Allocator, namespace: backend_types.Namespace) !backend_erased.Store {
        return try backend_erased.storeFrom(allocator, BoundStore{ .backend = self, .namespace = namespace });
    }

    pub fn canCommitTogether(self: *const Backend, other: *const Backend) bool {
        return self != other and !self.open_options.read_only and !other.open_options.read_only and
            self.sink.ptr == other.sink.ptr and self.sink.submitTogether != null and
            self.sink.submitTogether == other.sink.submitTogether;
    }

    /// The caller holds both write admissions and publishes both mirrors
    /// under its reader barrier after the durable submission succeeds.
    pub fn submitTogether(first: *BoundTxn, second: *BoundTxn) !void {
        const a = &first.inner;
        const b = &second.inner;
        std.debug.assert(a.backend.canCommitTogether(b.backend));
        std.debug.assert(!a.closed and !b.closed and !a.read_only and !b.read_only);
        if (a.hasResolver() or b.hasResolver()) return error.UnsupportedOperation;
        try a.backend.sink.submitTogether.?(a.backend.sink.ptr, &.{
            .{ .scope = a.backend.scope, .mutations = a.pending.items },
            .{ .scope = b.backend.scope, .mutations = b.pending.items },
        });
        wal_trace.recordCommit();
    }

    /// Like `runtimeStore(...).beginWrite()`, but returns the concrete
    /// (unerased) write handle instead of `backend_erased.WriteTxn`. For a
    /// caller that needs to inspect this transaction's own staged
    /// `Mutation` list before it commits (an inline publication building a
    /// small, bounded mutation set to fold into an externally-owned native
    /// transaction -- see `graph/graph.zig`'s `prepareInlineEdgePublication`,
    /// mirroring `persistent.zig`'s `prepareInlineSegmentPublication`),
    /// `backend_erased.Batch`'s vtable has no such accessor, so this bypasses
    /// erasure entirely. The caller owns the transaction and must close it.
    pub fn boundWrite(self: *Backend, namespace: backend_types.Namespace) !BoundTxn {
        return .{ .inner = try NamespaceTxn.open(self, false), .namespace = namespace };
    }

    const BoundStore = struct {
        backend: *Backend,
        namespace: backend_types.Namespace,

        pub fn writeSerialization(self: *@This()) backend_erased.WriteSerialization {
            return .{ .gate = &self.backend.serialized_write_mutex };
        }

        pub fn capabilities(self: *@This()) backend_types.Capabilities {
            return self.backend.capabilities();
        }

        pub fn beginRead(self: *@This()) !BoundTxn {
            return .{ .inner = try NamespaceTxn.open(self.backend, true), .namespace = self.namespace };
        }

        pub fn beginWrite(self: *@This()) !BoundTxn {
            if (self.backend.open_options.read_only) return error.ReadOnly;
            return .{ .inner = try NamespaceTxn.open(self.backend, false), .namespace = self.namespace };
        }

        pub fn beginBatch(self: *@This()) !BoundTxn {
            return try self.beginWrite();
        }

        /// WS7/§3.2a: `.ride_along` marks this batch's eventual commit as
        /// background work that must never force its own durability
        /// barrier -- see `NamespaceTxn.setDurable`'s doc comment. Mirrors
        /// `persistent.zig`'s direct `txn.setDurableHint(false)` call, but
        /// applied before this handle is erased into `backend_erased.Batch`
        /// (which has no generic durability-hint vtable slot today).
        pub fn beginBatchWithOptions(self: *@This(), options: backend_types.BatchOptions) !BoundTxn {
            var txn = try self.beginWrite();
            if (options.durability == .ride_along) txn.setDurable(false);
            return txn;
        }
    };

    /// Namespace-bound write/read handle, composing `NamespaceTxn`. Backs
    /// `BoundStore`'s `backend_erased.Store`/`Batch` erasure.
    pub const BoundTxn = struct {
        inner: NamespaceTxn,
        namespace: backend_types.Namespace,

        pub fn abort(self: *@This()) void {
            self.inner.abort();
        }

        /// Lets `backend_erased.ReadTxn.forkRead` fork graph adjacency reads
        /// (Cypher edge expansion pins one read per statement and forks it
        /// per page).
        pub fn forkBorrowedRead(self: *@This()) !@This() {
            return .{ .inner = try self.inner.forkRead(), .namespace = self.namespace };
        }

        pub fn commit(self: *@This()) !void {
            try self.inner.commit();
        }

        pub fn publishDurable(self: *@This()) void {
            // A bound batch stages no resolver, so it publishes no stamps,
            // and publishing without stamps allocates nothing.
            std.debug.assert(self.inner.staged_stamps.count() == 0);
            self.inner.publishMirror() catch unreachable;
        }

        pub fn getManySorted(self: *@This(), keys: []const []const u8, values: []?[]const u8) !void {
            for (keys, values) |key, *value| {
                value.* = self.get(key) catch |err| switch (err) {
                    error.NotFound => null,
                    else => return err,
                };
            }
        }

        pub fn containsManySorted(self: *@This(), keys: []const []const u8, present: []bool) !void {
            for (keys, present) |key, *exists| {
                exists.* = if (self.get(key)) |_| true else |err| switch (err) {
                    error.NotFound => false,
                    else => return err,
                };
            }
        }

        /// See `NamespaceTxn.setDurable`'s WS2/§3.2a ride-along note.
        pub fn setDurable(self: *@This(), durable: bool) void {
            self.inner.setDurable(durable);
        }

        // `anyerror`, not an inferred set: `graph/graph.zig`'s
        // `prepareInlineEdgePublication` calls generic helpers
        // (`readU64OrZero` and friends) directly against this concrete
        // type, bypassing `backend_erased` erasure (whose own vtable
        // function pointers are always `anyerror`-typed, which is why nothing
        // else going through this file hits this). Those helpers' `catch
        // |err| switch (err) { error.NotFound => ..., else => return err }`
        // shape needs a widened set, or `NamespaceTxn.get`'s true inferred
        // set (exactly `error{NotFound}`) makes the `else` prong
        // unreachable -- a compile error, not just a style nit.
        pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
            return try self.inner.get(self.namespace, key);
        }

        pub fn put(self: *@This(), key: []const u8, value: []const u8) anyerror!void {
            try self.inner.put(self.namespace, key, value);
        }

        pub fn delete(self: *@This(), key: []const u8) anyerror!void {
            try self.inner.delete(self.namespace, key);
        }

        pub fn openCursor(self: *@This()) !Cursor {
            return try self.inner.openCursor(self.namespace);
        }

        /// This transaction's staged mutations so far, in call order --
        /// valid only until the next `put`/`delete`/`abort`/`commit` call
        /// (the arena backing their bytes is `self.inner`'s own). A
        /// `boundWrite` caller harvesting these to fold into an externally
        /// owned commit must deep-copy before calling `abort()`.
        pub fn pendingMutations(self: *const @This()) []const Mutation {
            return self.inner.pending.items;
        }
    };

    /// WS4 phase 2: bring this backend's in-memory read mirror in sync with
    /// `mutations` that an EXTERNAL native transaction already committed
    /// durably -- bypassing this backend's own `Sink.submit` entirely (see
    /// `lite/docstore.zig`'s `Txn.putIndexCatalogBatch`, which writes the
    /// durable index-catalog records directly, in the same commit as a
    /// primary write). Call only after that external commit has returned
    /// successfully: this never talks to `sink`, so calling it any earlier
    /// would let a reader observe state with no durability behind it yet.
    ///
    /// Not safe to call concurrently with another write against this same
    /// `Backend` (a `NamespaceTxn.commit()`, or another call to this
    /// method): the caller must already hold whatever per-index
    /// serialization lock excludes that (every writer of one
    /// `PersistentIndex`, inline or not, already serializes through one
    /// such lock -- see `IndexManager.lockManagedIndexApply`). This mirrors
    /// `NamespaceTxn.commit`'s own clone-then-swap, without re-deriving the
    /// pending-mutation bookkeeping `NamespaceTxn` needs for its own
    /// (separate) commit.
    /// See `mirror_invalid`.
    fn tipReads(self: *const Backend) bool {
        return self.sink.loadOneAlloc != null;
    }

    /// Keys of committed `tip_namespace` entries (empty without tip reads).
    /// Free with `freeEntries`.
    pub fn loadTipEntriesAlloc(self: *const Backend, allocator: Allocator) ![]Entry {
        const load_tip = self.sink.loadTipAlloc orelse return try allocator.alloc(Entry, 0);
        return try load_tip(self.sink.ptr, allocator, self.scope);
    }

    pub fn loadCommittedValues(self: *Backend, allocator: Allocator, keys: []const Mutation, values: []?[]const u8) !void {
        std.debug.assert(keys.len == values.len);
        if (keys.len == 0) return;
        if (self.sink.loadMany) |load| return load(self.sink.ptr, allocator, self.scope, keys, values);
        if (self.sink.loadOneAlloc) |load| {
            for (keys, values) |key, *value| value.* = try load(self.sink.ptr, allocator, self.scope, key.namespace, key.key);
            return;
        }
        var txn = try self.beginRead();
        defer txn.abort();
        for (keys, values) |key, *value| {
            const bytes = txn.get(.{ .name = key.namespace }, key.key) catch |err| switch (err) {
                error.NotFound => {
                    value.* = null;
                    continue;
                },
                else => return err,
            };
            value.* = try allocator.dupe(u8, bytes);
        }
    }

    pub fn freeEntries(allocator: Allocator, entries: []Entry) void {
        ScopeDeletes.freeLoaded(allocator, entries);
    }

    pub fn invalidateMirror(self: *Backend) void {
        self.mirror_invalid.store(true, .release);
    }

    /// Applies mutations a committed decision (`stamp`, see
    /// `Resolver.stamp`) made, skipping keys whose mirror value came from a
    /// later decision: installs can complete out of commit order. Stamps are
    /// recorded only while `decisionsPending` (an older install may still
    /// come), and every caller holds the index's apply guard, so the check
    /// and the publication below are one step for this mirror.
    pub fn applyDecided(self: *Backend, mutations: []const Mutation, stamp: u64) !void {
        var arena = std.heap.ArenaAllocator.init(self.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        var latest = std.ArrayListUnmanaged(Mutation).empty;
        var staged = std.ArrayListUnmanaged(StagedStamp).empty;
        const record = stamp != 0 and self.decisionsPending();
        {
            lockBackend(self);
            defer self.mutex.unlock();
            for (mutations) |m| {
                if ((self.tipReads() and isTipNamespace(m.namespace)) or isStagedOnly(m.namespace)) continue;
                if (stamp != 0 and epochTracked(m.namespace)) {
                    const key = try epochKeyAlloc(a, m.namespace, m.key);
                    if ((self.applied_stamps.get(key) orelse 0) > stamp) continue;
                    if (record) try staged.append(a, .{ .key = key, .stamp = stamp });
                }
                try latest.append(a, m);
            }
        }
        // Everything the stamps need is allocated before the mirror changes.
        var owned = try self.ownStamps(staged.items);
        defer owned.deinit(self.allocator);
        {
            lockBackend(self);
            defer self.mutex.unlock();
            try self.applied_stamps.ensureUnusedCapacity(self.allocator, @intCast(owned.keys.len));
        }
        try self.applyExternallyCommittedMutations(latest.items);
        lockBackend(self);
        defer self.mutex.unlock();
        // Callers hold the index's apply guard, so nothing else records
        // stamps in between; a failure here still leaves the mirror ahead of
        // its stamps, which only a reload can repair.
        self.insertStampsLocked(&owned) catch |err| {
            self.invalidateMirror();
            return err;
        };
    }

    /// A key whose mirror value a decision at `stamp` set, staged with the
    /// tree or mutations that apply it.
    const StagedStamp = struct {
        key: []const u8,
        stamp: u64,
    };

    /// Backend-owned copies of staged stamp keys.
    const OwnedStamps = struct {
        keys: [][]u8 = &.{},
        stamps: []u64 = &.{},

        fn deinit(self: *OwnedStamps, allocator: Allocator) void {
            for (self.keys) |key| allocator.free(key);
            allocator.free(self.keys);
            allocator.free(self.stamps);
            self.* = .{};
        }
    };

    fn ownStamps(self: *Backend, staged: []const StagedStamp) !OwnedStamps {
        if (staged.len == 0) return .{};
        var owned: OwnedStamps = .{};
        errdefer owned.deinit(self.allocator);
        owned.keys = try self.allocator.alloc([]u8, staged.len);
        var made: usize = 0;
        errdefer {
            for (owned.keys[0..made]) |key| self.allocator.free(key);
            self.allocator.free(owned.keys);
            owned.keys = &.{};
        }
        for (staged, owned.keys) |item, *slot| {
            slot.* = try self.allocator.dupe(u8, item.key);
            made += 1;
        }
        owned.stamps = try self.allocator.alloc(u64, staged.len);
        for (staged, owned.stamps) |item, *slot| slot.* = item.stamp;
        return owned;
    }

    /// Under `mutex`. On success the map owns every key and `owned` is
    /// empty; on failure the map is unchanged and `owned` keeps its keys.
    fn insertStampsLocked(self: *Backend, owned: *OwnedStamps) !void {
        if (owned.keys.len == 0) return;
        try self.applied_stamps.ensureUnusedCapacity(self.allocator, @intCast(owned.keys.len));
        for (owned.keys, owned.stamps) |key, stamp| {
            const entry = self.applied_stamps.getOrPutAssumeCapacity(key);
            if (entry.found_existing) {
                self.allocator.free(key);
                entry.value_ptr.* = @max(entry.value_ptr.*, stamp);
            } else {
                entry.key_ptr.* = key;
                entry.value_ptr.* = stamp;
            }
        }
        self.allocator.free(owned.keys);
        self.allocator.free(owned.stamps);
        owned.* = .{};
    }

    /// Whether mutations from a decision at `stamp` may overwrite `m`'s key.
    fn decidedLatestLocked(self: *const Backend, m: Mutation, stamp: u64) bool {
        if (stamp == 0 or !epochTracked(m.namespace)) return true;
        var buffer: [512]u8 = undefined;
        var fba = std.heap.FixedBufferAllocator.init(&buffer);
        const key = epochKeyAlloc(fba.allocator(), m.namespace, m.key) catch return true;
        return (self.applied_stamps.get(key) orelse 0) <= stamp;
    }

    /// Owned keys and capacity are allocated before the map changes, so a
    /// failure leaves it as it was.
    fn recordStamps(self: *Backend, keys: []const []const u8, stamp: u64) !void {
        const staged = try self.allocator.alloc(StagedStamp, keys.len);
        defer self.allocator.free(staged);
        for (keys, staged) |key, *item| item.* = .{ .key = key, .stamp = stamp };
        var owned = try self.ownStamps(staged);
        defer owned.deinit(self.allocator);
        lockBackend(self);
        defer self.mutex.unlock();
        try self.insertStampsLocked(&owned);
    }

    /// No install can still be older than a recorded decision: drop them.
    pub fn forgetDecisions(self: *Backend) void {
        lockBackend(self);
        defer self.mutex.unlock();
        self.clearStampsLocked();
    }

    fn clearStampsLocked(self: *Backend) void {
        var keys = self.applied_stamps.keyIterator();
        while (keys.next()) |key| self.allocator.free(key.*);
        self.applied_stamps.clearRetainingCapacity();
    }

    fn decisionsPending(self: *const Backend) bool {
        return self.pending_decisions.load(.acquire) != 0;
    }

    /// An install of decisions not yet applied is now pending.
    pub fn beginPendingDecision(self: *Backend) void {
        _ = self.pending_decisions.fetchAdd(1, .acq_rel);
    }

    /// One pending install landed or was dropped; after the last, no older
    /// install can arrive and the recorded stamps go.
    pub fn finishPendingDecision(self: *Backend) void {
        if (self.pending_decisions.fetchSub(1, .acq_rel) == 1) self.forgetDecisions();
    }

    fn epochTracked(namespace: ?[]const u8) bool {
        return !isTipNamespace(namespace) and !isStagedOnly(namespace) and !isResolution(namespace);
    }

    fn epochKeyAlloc(a: Allocator, namespace: ?[]const u8, key: []const u8) ![]u8 {
        return std.mem.concat(a, u8, &.{ namespace orelse "", "\x00", key });
    }

    pub const PreparedMirror = struct {
        backend: *Backend,
        replacement: ?*RcState = null,

        pub fn deinit(self: *PreparedMirror) void {
            if (self.replacement) |rc| {
                lockBackend(self.backend);
                releaseState(self.backend.allocator, rc);
                self.backend.mutex.unlock();
            }
            self.replacement = null;
        }

        /// The caller holds mutation admission for this backend.
        pub fn get(self: *const PreparedMirror, namespace: backend_types.Namespace, key: []const u8) ![]const u8 {
            const state = self.replacement orelse self.backend.state;
            return state.state.get(namespace, key);
        }

        /// `publish`, if the mirror is still at `expected_epoch`: the
        /// replacement was built from that state.
        pub fn publishIfEpoch(self: *PreparedMirror, expected_epoch: u64) bool {
            const replacement = self.replacement orelse return self.backend.state_epoch.load(.acquire) == expected_epoch;
            lockBackend(self.backend);
            defer self.backend.mutex.unlock();
            if (self.backend.state_epoch.load(.acquire) != expected_epoch) return false;
            const old = self.backend.state;
            self.backend.state = replacement;
            _ = self.backend.state_epoch.fetchAdd(1, .acq_rel);
            self.replacement = old;
            return true;
        }

        pub fn publish(self: *PreparedMirror) void {
            const replacement = self.replacement orelse return;
            lockBackend(self.backend);
            const old = self.backend.state;
            self.backend.state = replacement;
            _ = self.backend.state_epoch.fetchAdd(1, .acq_rel);
            self.replacement = old;
            self.backend.mutex.unlock();
        }
    };

    /// The caller serializes mirror mutations from preparation through publication.
    pub fn prepareExternalMirror(self: *Backend, mutations: []const Mutation) !PreparedMirror {
        if (mutations.len == 0) return .{ .backend = self };
        lockBackend(self);
        var cloned = self.state.state.clone();
        self.mutex.unlock();

        errdefer cloned.deinit(self.allocator);
        for (mutations) |m| {
            if ((self.tipReads() and isTipNamespace(m.namespace)) or isStagedOnly(m.namespace)) continue;
            const namespace: backend_types.Namespace = .{ .name = m.namespace };
            if (m.is_delete) {
                // Matches `NamespaceTxn.delete`'s own unconditional `try`
                // below: a missing key is not an error for this mirror's
                // backing tree (unlike the real `get`, which does fail
                // with `error.NotFound`).
                try cloned.delete(self.allocator, namespace, m.key);
            } else {
                try cloned.put(self.allocator, namespace, m.key, m.value);
            }
        }

        const new_rc = try self.allocator.create(RcState);
        new_rc.* = .{ .refs = 1, .state = cloned };

        return .{ .backend = self, .replacement = new_rc };
    }

    pub fn applyExternallyCommittedMutations(self: *Backend, mutations: []const Mutation) !void {
        errdefer self.invalidateMirror();
        var prepared = try self.prepareExternalMirror(mutations);
        defer prepared.deinit();
        prepared.publish();
    }

    const NamespaceTxn = struct {
        allocator: Allocator,
        backend: *Backend,
        read_only: bool,
        rc: ?*RcState,
        // Keep large immutable payloads alive until submission, including
        // overwritten or deleted entries. The arena owns smaller copies.
        pending_values: std.ArrayListUnmanaged(ordered.ValueLease) = .empty,
        pending: std.ArrayListUnmanaged(Mutation) = .empty,
        pending_arena: std.heap.ArenaAllocator,
        closed: bool = false,
        // See `setDurable`. Defaults to durable: every existing caller that
        // never calls `setDurable(false)` keeps committing durably, exactly
        // as before this field existed.
        durable: bool = true,
        // `get` hands out bytes owned by the current tree. A later `put` or
        // `delete` in this transaction replaces that tree, and releasing it
        // would free a node this transaction wrote earlier and then read
        // back. Trees replaced after such a read stay alive here until the
        // transaction ends, which is as long as a `get` result may be used.
        read_since_write: bool = false,
        borrowed_trees: std.ArrayListUnmanaged(ordered.Tree) = .empty,
        // Stamps of the decisions this transaction's tree applies, keyed in
        // `pending_arena`. They reach the backend only with the tree, in
        // `publishMirror`: a tree that is never published leaves none.
        // Keyed by namespace and key, with the newest stamp staged for it.
        staged_stamps: std.StringHashMapUnmanaged(u64) = .empty,

        fn open(backend: *Backend, read_only: bool) !NamespaceTxn {
            if (backend.mirror_invalid.load(.acquire)) return error.IndexMirrorInvalid;
            lockBackend(backend);
            defer backend.mutex.unlock();
            if (!read_only and backend.writer_view_active.load(.acquire)) return error.IndexApplyBusy;
            const current = backend.state;
            const rc: *RcState = if (read_only) blk: {
                retainState(current);
                break :blk current;
            } else blk: {
                var cloned = current.state.clone();
                errdefer cloned.deinit(backend.allocator);
                _ = &cloned; // clone() does not allocate; keep parity with mem_backend's shape.
                const new_rc = try backend.allocator.create(RcState);
                new_rc.* = .{ .refs = 1, .state = cloned };
                break :blk new_rc;
            };
            return .{
                .allocator = backend.allocator,
                .backend = backend,
                .read_only = read_only,
                .rc = rc,
                .pending_arena = std.heap.ArenaAllocator.init(backend.allocator),
            };
        }

        fn teardown(self: *NamespaceTxn) void {
            if (self.closed) return;
            self.closed = true;
            if (self.rc) |rc| {
                lockBackend(self.backend);
                releaseState(self.allocator, rc);
                self.backend.mutex.unlock();
                self.rc = null;
            }
            self.releaseTransactionStorage();
        }

        fn releaseTransactionStorage(self: *NamespaceTxn) void {
            for (self.pending_values.items) |lease| lease.release(self.allocator);
            self.pending_arena.deinit();
            for (self.borrowed_trees.items) |*tree| tree.release(self.allocator);
            self.borrowed_trees.deinit(self.allocator);
            self.borrowed_trees = .empty;
        }

        /// Installs `next` as this transaction's tree, keeping the replaced
        /// tree alive when a `get` may still be borrowing from it. Capacity
        /// for that is reserved by the caller before `next` is built.
        fn replaceTree(self: *NamespaceTxn, next: ordered.Tree) void {
            const state = &self.rc.?.state;
            if (self.read_since_write) {
                self.borrowed_trees.appendAssumeCapacity(state.tree);
                self.read_since_write = false;
            } else state.tree.release(self.allocator);
            state.tree = next;
        }

        pub fn abort(self: *NamespaceTxn) void {
            self.teardown();
        }

        /// A read-only fork at the same immutable state. `RcState` is never
        /// mutated once published, so the fork only retains it; each fork
        /// keeps its own arena and closes independently of its parent.
        pub fn forkRead(self: *NamespaceTxn) !NamespaceTxn {
            if (!self.read_only or self.closed) return error.ReadSnapshotForkUnsupported;
            const rc = self.rc orelse return error.ReadSnapshotForkUnsupported;
            lockBackend(self.backend);
            retainState(rc);
            self.backend.mutex.unlock();
            return .{
                .allocator = self.allocator,
                .backend = self.backend,
                .read_only = true,
                .rc = rc,
                .pending_arena = std.heap.ArenaAllocator.init(self.allocator),
            };
        }

        /// Marks this (still-open) write transaction's eventual commit as a
        /// background/ride-along publication: it becomes visible to this
        /// backend's own readers immediately on commit, same as any other,
        /// but does not force its own durable sync -- it rides along on the
        /// next durable commit against the same underlying `.aflite` file
        /// (primary write, another index's durable commit, or an explicit
        /// idle-flush/close sync), per
        /// `native.NativeFile.commitTransactionWithDurability`'s deferred-
        /// publication path. Call before `commit()`. Never call this for a
        /// publication a caller is waiting on to be durably acknowledged --
        /// only for work that is safe to redo after a crash (segment merge/
        /// compaction, retirement cleanup, catch-up for async consumers).
        /// This is the WS2-shaped helper the design doc's "background work
        /// must never pay its own fsync" note asks for ahead of
        /// `Store.stageRideAlong`; once that lands, this flag is exactly
        /// what it should set instead.
        pub fn setDurable(self: *NamespaceTxn, durable: bool) void {
            self.durable = durable;
        }

        pub fn commit(self: *NamespaceTxn) !void {
            if (self.closed) return error.ReadOnly;
            if (self.read_only) return error.ReadOnly;
            if (self.rc == null) return error.ReadOnly;

            // Durable-first (when durable): readers (via the backend-state
            // swap below) must never observe a mutation this backend has not
            // yet durably committed through the sink. On failure, the
            // in-memory clone in `rc` is simply discarded by
            // `teardown`/`abort` -- the caller's errdefer pattern
            // (`errdefer txn.abort()` after `try txn.commit()`) handles that.
            // When `!self.durable`, the sink still applies the mutations (so
            // this backend's own readers see them right away) but does not
            // force a sync; see `setDurable`.
            if (self.pending.items.len != 0) {
                // `scopeDefault`, not `scope`: a caller that already pushed
                // a more specific tag (e.g. `hbc_adapter.zig`'s
                // `.hbc_vector_commit`/`.hbc_checkpoint_commit`) must keep
                // attribution for this commit's actual sync/write, instead
                // of this generic fallback shadowing it -- see
                // `write_amplification_trace.zig`'s `scopeDefault` doc
                // comment and its own "defers to an already-active caller
                // tag" regression test.
                const trace_scope = wal_trace.scopeDefault(.main_txn_commit);
                defer trace_scope.end();
                // Ride-along (`!self.durable`): stage without blocking, when
                // the sink supports it. `submitDeferred` deep-copies
                // `self.pending.items` before returning, so `pending_arena`
                // (below) stays safe to free right away even though the
                // real native commit this joins may not apply until some
                // later foreground group or idle-flush barrier drains the
                // queue -- see `Backend.pending_ride_along`'s doc comment
                // for why this call must not itself wait. Falls back to the
                // old always-blocking `submit` for a `Sink` with no deferred
                // path (every current fake/test `Sink`), which keeps this
                // exactly as correct -- just not as fast -- as before.
                // A resolving commit can be refused and must return its
                // resolutions before the mirror swap: never deferred.
                const resolving = self.hasResolver();
                if (resolving and !self.backend.sink.resolves) try self.resolveLocally();
                if (!self.durable and self.backend.sink.submitDeferred != null and !resolving) {
                    const pending = try self.backend.sink.submitDeferred.?(self.backend.sink.ptr, self.backend.scope, self.pending.items);
                    try self.backend.enqueuePendingRideAlong(pending);
                } else {
                    try self.backend.sink.submit(self.backend.sink.ptr, self.backend.scope, self.pending.items, self.durable);
                    // Opportunistic, free drain: this durable commit just
                    // led (or joined) a group-commit that -- being a
                    // foreground/durable group -- already swept up every
                    // ride-along member already staged on the same Store,
                    // this backend's own earlier ride-along commits
                    // included. Their `Pending.wait()` is therefore already
                    // resolved by the time `submit` above returns, so this
                    // never blocks. A failure here is a PAST ride-along
                    // commit's, not this (already-succeeded, already-
                    // durable) one's -- swallowed the same way `close()`
                    // does, consistent with ride-along work being safe to
                    // lose per the design doc's crash invariant.
                    if (self.durable) self.backend.drainPendingRideAlong() catch {};
                    wal_trace.recordCommit();
                }
                // A deferred submission records no commit of its own: it
                // advances no commit sequence until the group it joins
                // publishes, and that publish is what gets counted.
            }

            // Committed: a mirror that cannot take this commit no longer
            // matches the catalog, and must be reloaded before it serves.
            errdefer self.backend.invalidateMirror();

            // The sink resolved at the tip: its decisions join the mirror.
            if (self.backend.sink.resolves) for (self.pending.items) |m| {
                if (!isResolution(m.namespace)) continue;
                try self.mirrorResolved(try resolverOf(m));
            };

            try self.publishMirror();
        }

        /// Swaps in this transaction's tree together with the stamps of the
        /// decisions it applies, or neither.
        fn publishMirror(self: *NamespaceTxn) !void {
            const rc = self.rc.?;
            const staged = try self.pending_arena.allocator().alloc(StagedStamp, self.staged_stamps.count());
            var entries = self.staged_stamps.iterator();
            var i: usize = 0;
            while (entries.next()) |entry| : (i += 1) staged[i] = .{ .key = entry.key_ptr.*, .stamp = entry.value_ptr.* };
            var owned = try self.backend.ownStamps(staged);
            defer owned.deinit(self.allocator);
            lockBackend(self.backend);
            self.backend.insertStampsLocked(&owned) catch |err| {
                self.backend.mutex.unlock();
                return err;
            };
            const old = self.backend.state;
            self.backend.state = rc;
            _ = self.backend.state_epoch.fetchAdd(1, .acq_rel);
            releaseState(self.allocator, old);
            self.backend.mutex.unlock();
            self.rc = null;
            self.closed = true;
            self.releaseTransactionStorage();
        }

        /// Stages `resolver` (see `Resolver`); the caller keeps it alive
        /// until the commit returns.
        pub fn stageResolver(self: *NamespaceTxn, resolver: *Resolver) !void {
            if (self.read_only) return error.ReadOnly;
            const bytes = resolution(resolver);
            try self.stage(.{ .name = resolve_namespace }, "resolver", &bytes, false);
        }

        fn hasResolver(self: *const NamespaceTxn) bool {
            for (self.pending.items) |m| if (isResolution(m.namespace)) return true;
            return false;
        }

        fn mirrorResolved(self: *NamespaceTxn, resolver: *Resolver) !void {
            const arena = self.pending_arena.allocator();
            const record = resolver.stamp_backend != null and resolver.stamp != 0 and self.backend.decisionsPending();
            for (resolver.outputs.items) |m| {
                if ((self.backend.tipReads() and isTipNamespace(m.namespace)) or isStagedOnly(m.namespace)) continue;
                if (resolver.stamp_backend != null) {
                    lockBackend(self.backend);
                    const latest = self.backend.decidedLatestLocked(m, resolver.stamp);
                    self.backend.mutex.unlock();
                    if (!latest) continue;
                    if (epochTracked(m.namespace)) {
                        const key = try epochKeyAlloc(arena, m.namespace, m.key);
                        // A newer decision earlier in this commit set the key.
                        if ((self.staged_stamps.get(key) orelse 0) > resolver.stamp) continue;
                        if (record) {
                            const entry = try self.staged_stamps.getOrPut(arena, key);
                            entry.value_ptr.* = if (entry.found_existing) @max(entry.value_ptr.*, resolver.stamp) else resolver.stamp;
                        }
                    }
                }
                if (self.read_since_write) try self.borrowed_trees.ensureUnusedCapacity(self.allocator, 1);
                const namespace: backend_types.Namespace = .{ .name = m.namespace };
                self.replaceTree(if (m.is_delete)
                    try self.rc.?.state.tree.remove(self.allocator, namespace.name, m.key)
                else
                    try self.rc.?.state.tree.put(self.allocator, namespace.name, m.key, m.value));
            }
        }

        /// For a sink that does not resolve: runs each resolver against the
        /// state this transaction started from (the committed mirror, and
        /// the file for `tip_namespace`) and replaces it with its decisions.
        fn resolveLocally(self: *NamespaceTxn) !void {
            const Reader = struct {
                txn: *NamespaceTxn,
                fn get(ptr: *anyopaque, allocator: Allocator, namespace: ?[]const u8, key: []const u8) anyerror!?[]u8 {
                    const r: *@This() = @ptrCast(@alignCast(ptr));
                    const backend = r.txn.backend;
                    if (backend.tipReads() and isTipNamespace(namespace)) return backend.sink.loadOneAlloc.?(backend.sink.ptr, allocator, backend.scope, namespace, key);
                    lockBackend(backend);
                    defer backend.mutex.unlock();
                    const value = backend.state.state.get(.{ .name = namespace }, key) catch return null;
                    return try allocator.dupe(u8, value);
                }
            };
            var reader: Reader = .{ .txn = self };
            const tip: TipReader = .{ .ptr = &reader, .getFn = Reader.get };
            const arena = self.pending_arena.allocator();
            var resolved = std.ArrayListUnmanaged(Mutation).empty;
            for (self.pending.items) |m| {
                if (!isResolution(m.namespace)) {
                    try resolved.append(arena, m);
                    continue;
                }
                const resolver = try resolverOf(m);
                try resolver.run(tip);
                try resolved.appendSlice(arena, resolver.outputs.items);
                try self.mirrorResolved(resolver);
            }
            self.pending = resolved;
        }

        pub fn pinValue(self: *NamespaceTxn, namespace: backend_types.Namespace, key: []const u8) !?backend_erased.PinnedValue {
            if ((self.backend.tipReads() and isTipNamespace(namespace.name)) or isStagedOnly(namespace.name)) return null;
            const rc = self.rc orelse return error.TransactionClosed;
            const lease = rc.state.tree.retainValue(namespace.name, key) orelse return null;
            errdefer lease.release(self.allocator);
            const Pin = struct {
                allocator: Allocator,
                lease: ordered.ValueLease,

                fn release(ptr: *anyopaque) void {
                    const owner: *@This() = @ptrCast(@alignCast(ptr));
                    owner.lease.release(owner.allocator);
                    owner.allocator.destroy(owner);
                }
            };
            const owner = try self.allocator.create(Pin);
            owner.* = .{ .allocator = self.allocator, .lease = lease };
            return .{ .owner = owner, .bytes = lease.bytes(), .release = Pin.release };
        }

        pub fn get(self: *NamespaceTxn, namespace: backend_types.Namespace, key: []const u8) ![]const u8 {
            if (self.backend.tipReads() and isTipNamespace(namespace.name)) return self.getAtTip(namespace, key);
            const value = try self.rc.?.state.get(namespace, key);
            self.read_since_write = true;
            return value;
        }

        /// A `tip_namespace` read: this transaction's latest staged write,
        /// then the file. The value lives until the transaction ends.
        fn getAtTip(self: *NamespaceTxn, namespace: backend_types.Namespace, key: []const u8) ![]const u8 {
            var i = self.pending.items.len;
            while (i > 0) {
                i -= 1;
                const staged = self.pending.items[i];
                if (!isTipNamespace(staged.namespace) or !std.mem.eql(u8, staged.key, key)) continue;
                if (staged.is_delete) return error.NotFound;
                return staged.value;
            }
            const load_one = self.backend.sink.loadOneAlloc.?;
            return (try load_one(self.backend.sink.ptr, self.pending_arena.allocator(), self.backend.scope, namespace.name, key)) orelse error.NotFound;
        }

        pub fn put(self: *NamespaceTxn, namespace: backend_types.Namespace, key: []const u8, value: []const u8) !void {
            if (self.read_only) return error.ReadOnly;
            if ((self.backend.tipReads() and isTipNamespace(namespace.name)) or isStagedOnly(namespace.name)) return self.stage(namespace, key, value, false);
            return self.putMirrored(namespace, key, value, null);
        }

        pub fn tryAdopt(self: *NamespaceTxn, namespace: backend_types.Namespace, key: []const u8, owner: Allocator, bytes: *[]u8) !bool {
            if (self.read_only) return error.ReadOnly;
            // Stateless allocators can have undefined context pointers.
            // Only transfer allocations with a known process-wide owner.
            if (owner.vtable != self.allocator.vtable) return false;
            const builtin = @import("builtin");
            const shared = if (comptime builtin.link_libc and !builtin.single_threaded and builtin.os.tag != .freestanding)
                owner.vtable == std.heap.smp_allocator.vtable or owner.vtable == @import("lite/restore_allocator.zig").allocator.vtable
            else
                false;
            if (!shared) {
                if (comptime !builtin.is_test) return false;
                if (owner.vtable != std.testing.allocator.vtable or owner.ptr != std.testing.allocator.ptr or self.allocator.ptr != owner.ptr) return false;
            }
            if (bytes.len < ordered.min_lease_bytes or (self.backend.tipReads() and isTipNamespace(namespace.name)) or isStagedOnly(namespace.name)) return false;
            try self.putMirrored(namespace, key, bytes.*, bytes);
            return true;
        }

        fn putMirrored(self: *NamespaceTxn, namespace: backend_types.Namespace, key: []const u8, value: []const u8, owned: ?*[]u8) !void {
            if (self.read_since_write) try self.borrowed_trees.ensureUnusedCapacity(self.allocator, 1);
            const arena = self.pending_arena.allocator();
            try self.pending.ensureUnusedCapacity(arena, 1);
            const name = try dupeOpt(arena, namespace.name);
            const pending_key = try arena.dupe(u8, key);
            const large = value.len >= ordered.min_lease_bytes;
            if (large) try self.pending_values.ensureUnusedCapacity(arena, 1);
            const small_copy = if (large) null else try arena.dupe(u8, value);
            const next = if (owned) |slot|
                try self.rc.?.state.tree.putOwned(self.allocator, namespace.name, key, slot)
            else
                try self.rc.?.state.tree.put(self.allocator, namespace.name, key, value);
            const pending_value = small_copy orelse blk: {
                const lease = next.retainValue(namespace.name, key) orelse unreachable;
                self.pending_values.appendAssumeCapacity(lease);
                break :blk lease.bytes();
            };
            self.replaceTree(next);
            self.pending.appendAssumeCapacity(.{ .namespace = name, .key = pending_key, .value = pending_value });
        }

        /// Stages a `tip_namespace` mutation for the sink without touching
        /// the mirror.
        fn stage(self: *NamespaceTxn, namespace: backend_types.Namespace, key: []const u8, value: []const u8, is_delete: bool) !void {
            const arena = self.pending_arena.allocator();
            try self.pending.append(arena, .{
                .namespace = try dupeOpt(arena, namespace.name),
                .key = try arena.dupe(u8, key),
                .value = if (is_delete) "" else try arena.dupe(u8, value),
                .is_delete = is_delete,
            });
        }

        pub fn delete(self: *NamespaceTxn, namespace: backend_types.Namespace, key: []const u8) !void {
            if (self.read_only) return error.ReadOnly;
            if (self.backend.tipReads() and isTipNamespace(namespace.name)) return self.stage(namespace, key, "", true);
            if (self.read_since_write) try self.borrowed_trees.ensureUnusedCapacity(self.allocator, 1);
            self.replaceTree(try self.rc.?.state.tree.remove(self.allocator, namespace.name, key));
            try self.pending.append(self.pending_arena.allocator(), .{
                .namespace = try dupeOpt(self.pending_arena.allocator(), namespace.name),
                .key = try self.pending_arena.allocator().dupe(u8, key),
                .is_delete = true,
            });
        }

        pub fn openCursor(self: *NamespaceTxn, namespace: backend_types.Namespace) !Cursor {
            return Cursor.init(self.allocator, self.rc.?.state.tree, namespace);
        }

        /// This transaction's staged mutations so far, in call order --
        /// valid only until the next `put`/`delete`/`abort`/`commit` call
        /// (the arena backing their bytes is this transaction's own).
        /// Mirrors `BoundTxn.pendingMutations`'s doc comment: a caller
        /// harvesting these to fold into an externally-owned commit must
        /// deep-copy before calling `abort()`.
        pub fn pendingMutations(self: *const NamespaceTxn) []const Mutation {
            return self.pending.items;
        }
    };

    // Namespace-scoped cursor over a retained tree snapshot (required by
    // `loadActiveSegmentIdsFromTxn`/`loadSegmentIdsForMetaPrefix` and friends
    // in persistent.zig, which prefix-scan the `meta` keyspace to enumerate
    // active/retired segment ids on open). Holding its own snapshot keeps
    // the nodes alive even if the transaction that opened it later commits
    // or aborts.
    const Cursor = struct {
        alloc: Allocator,
        tree: ordered.Tree,
        namespace: backend_types.Namespace,
        inner: ordered.Cursor,

        fn init(alloc: Allocator, tree: ordered.Tree, namespace: backend_types.Namespace) Cursor {
            return .{
                .alloc = alloc,
                .tree = tree.snapshot(),
                .namespace = namespace,
                .inner = ordered.Cursor.init(alloc),
            };
        }

        pub fn close(self: *@This()) void {
            self.inner.deinit();
            self.tree.release(self.alloc);
            self.* = undefined;
        }

        fn entryOf(entry: ordered.Entry) backend_adapter.Entry {
            return .{ .key = entry.key, .value = entry.value };
        }

        // `?Entry` (null at the end), not `error.NotFound`: this concrete
        // `Cursor` is reachable two ways -- through `backend_erased.
        // Cursor`'s own bridge (`backend_erased.zig`'s `cursorFrom`), which
        // already normalizes either convention into `?Entry` at ITS
        // boundary and tolerates this one unchanged (its `catch |err| if
        // (err == error.NotFound) return null` simply never triggers
        // anymore), and directly, unerased, through `Backend.boundWrite`
        // for an inline publication harvesting `pendingMutations()` before
        // ever committing (`graph/graph.zig`'s `prepareInlineEdgePublication`,
        // `sparse/sparse.zig`'s `prepareInlineSparsePublication`). The
        // latter passes this transaction into generic `txn: anytype`
        // helpers written against `backend_erased.Cursor`'s own `?Entry`
        // convention (every other caller of those helpers only ever reaches
        // them through that erased wrapper), so returning `error.NotFound`
        // here instead of `null` was a latent type mismatch, invisible
        // until a caller's cursor-using code was first instantiated
        // against this concrete, unerased type.
        fn forward(self: *@This(), found: ?ordered.Entry) !?backend_adapter.Entry {
            const entry = found orelse return null;
            if (!sameNamespace(entry.name, self.namespace.name)) return null;
            return entryOf(entry);
        }

        pub fn first(self: *@This()) !?backend_adapter.Entry {
            return self.forward(try self.inner.seekAtOrAfter(self.tree, self.namespace.name, ""));
        }

        pub fn seekAtOrAfter(self: *@This(), key: []const u8) !?backend_adapter.Entry {
            return self.forward(try self.inner.seekAtOrAfter(self.tree, self.namespace.name, key));
        }

        pub fn next(self: *@This()) !?backend_adapter.Entry {
            return self.forward(try self.inner.next());
        }

        pub fn last(self: *@This()) !?backend_adapter.Entry {
            var found = try self.inner.last(self.tree);
            while (found) |entry| {
                switch (namespaceOrder(entry.name, self.namespace.name)) {
                    .eq => return entryOf(entry),
                    .gt => found = try self.inner.prev(),
                    .lt => return null,
                }
            }
            return null;
        }

        pub fn prev(self: *@This()) !?backend_adapter.Entry {
            const entry = (try self.inner.prev()) orelse return null;
            if (!sameNamespace(entry.name, self.namespace.name)) return null;
            return entryOf(entry);
        }

        pub fn seekAtOrBefore(self: *@This(), key: []const u8) !?backend_adapter.Entry {
            const entry = (try self.inner.seekAtOrBefore(self.tree, self.namespace.name, key)) orelse return null;
            if (!sameNamespace(entry.name, self.namespace.name)) return null;
            return entryOf(entry);
        }
    };
};

fn namespaceOrder(a: ?[]const u8, b: ?[]const u8) std.math.Order {
    if (a == null and b == null) return .eq;
    if (a == null) return .lt;
    if (b == null) return .gt;
    return std.mem.order(u8, a.?, b.?);
}

fn dupeOpt(allocator: Allocator, value: ?[]const u8) !?[]const u8 {
    const v = value orelse return null;
    return try allocator.dupe(u8, v);
}

fn lockBackend(backend: *Backend) void {
    platform_sync.lockYielding(&backend.mutex);
}

fn sameNamespace(a: ?[]const u8, b: ?[]const u8) bool {
    if (a == null and b == null) return true;
    if (a == null or b == null) return false;
    return std.mem.eql(u8, a.?, b.?);
}

fn identityNamespace(namespace: backend_types.Namespace) !backend_types.Namespace {
    return namespace;
}

const TestSink = struct {
    allocator: Allocator,
    entries: std.ArrayListUnmanaged(Entry) = .empty,
    submit_calls: usize = 0,
    durable_submit_calls: usize = 0,
    non_durable_submit_calls: usize = 0,

    fn deinit(self: *TestSink) void {
        for (self.entries.items) |e| {
            if (e.namespace) |n| self.allocator.free(n);
            self.allocator.free(e.key);
            self.allocator.free(e.value);
        }
        self.entries.deinit(self.allocator);
    }

    fn findIndex(self: *TestSink, namespace: ?[]const u8, key: []const u8) ?usize {
        for (self.entries.items, 0..) |e, i| {
            if (sameNamespace(e.namespace, namespace) and std.mem.eql(u8, e.key, key)) return i;
        }
        return null;
    }

    fn submit(ptr: *anyopaque, scope: []const u8, mutations: []const Mutation, durable: bool) anyerror!void {
        const self: *TestSink = @ptrCast(@alignCast(ptr));
        _ = scope;
        self.submit_calls += 1;
        if (durable) self.durable_submit_calls += 1 else self.non_durable_submit_calls += 1;
        for (mutations) |m| {
            if (m.is_delete) {
                if (self.findIndex(m.namespace, m.key)) |i| {
                    const removed = self.entries.swapRemove(i);
                    if (removed.namespace) |n| self.allocator.free(n);
                    self.allocator.free(removed.key);
                    self.allocator.free(removed.value);
                }
                continue;
            }
            if (self.findIndex(m.namespace, m.key)) |i| {
                self.allocator.free(self.entries.items[i].value);
                self.entries.items[i].value = try self.allocator.dupe(u8, m.value);
                continue;
            }
            try self.entries.append(self.allocator, .{
                .namespace = if (m.namespace) |n| try self.allocator.dupe(u8, n) else null,
                .key = try self.allocator.dupe(u8, m.key),
                .value = try self.allocator.dupe(u8, m.value),
            });
        }
    }

    fn loadAllAlloc(ptr: *anyopaque, allocator: Allocator, scope: []const u8) anyerror![]Entry {
        const self: *TestSink = @ptrCast(@alignCast(ptr));
        _ = scope;
        // `Sink.loadAllAlloc`'s contract: every returned entry's bytes are
        // allocated with `allocator` and freed by the caller. A shallow
        // `allocator.dupe(Entry, ...)` only copies the struct slice --
        // each entry's `namespace`/`key`/`value` would still alias this
        // sink's own `self.entries` storage, which the caller then frees
        // out from under it (and this sink double-frees again on its own
        // `deinit`/overwrite). Deep-copy every field.
        const out = try allocator.alloc(Entry, self.entries.items.len);
        var copied: usize = 0;
        errdefer {
            for (out[0..copied]) |entry| {
                if (entry.namespace) |n| allocator.free(n);
                allocator.free(entry.key);
                allocator.free(entry.value);
            }
            allocator.free(out);
        }
        for (self.entries.items, 0..) |entry, i| {
            out[i] = .{
                .namespace = if (entry.namespace) |n| try allocator.dupe(u8, n) else null,
                .key = try allocator.dupe(u8, entry.key),
                .value = try allocator.dupe(u8, entry.value),
            };
            copied += 1;
        }
        return out;
    }

    fn sink(self: *TestSink) Sink {
        return .{ .ptr = self, .submit = submit, .loadAllAlloc = loadAllAlloc };
    }
};

// A mirror update that fails after its external commit leaves the mirror
// behind the durable catalog: every later transaction fails closed instead
// of reading it or computing writes from it.
test "native catalog backend fails closed once its mirror misses a committed write" {
    const a = std.testing.allocator;
    var test_sink = TestSink{ .allocator = a };
    defer test_sink.deinit();
    var backend = try Backend.init(a, .{ .sink = test_sink.sink(), .scope = "idx1" });
    defer backend.close();
    var read = try backend.beginRead();
    read.abort();
    backend.invalidateMirror();
    try std.testing.expectError(error.IndexMirrorInvalid, backend.beginRead());
    try std.testing.expectError(error.IndexMirrorInvalid, backend.beginWrite());
}

test "native catalog backend records a key's first decision stamp as is and keeps the newest" {
    const a = std.testing.allocator;
    var test_sink = TestSink{ .allocator = a };
    defer test_sink.deinit();
    var backend = try Backend.init(a, .{ .sink = test_sink.sink(), .scope = "idx1" });
    defer backend.close();
    try backend.recordStamps(&.{ "a", "b" }, 3);
    try std.testing.expectEqual(@as(?u64, 3), backend.applied_stamps.get("a"));
    try std.testing.expectEqual(@as(?u64, 3), backend.applied_stamps.get("b"));
    try backend.recordStamps(&.{"a"}, 5);
    try backend.recordStamps(&.{"b"}, 2);
    try std.testing.expectEqual(@as(?u64, 5), backend.applied_stamps.get("a"));
    try std.testing.expectEqual(@as(?u64, 3), backend.applied_stamps.get("b"));
}

/// A `TestSink` that runs each commit's resolvers against its entries, as
/// Lite's sink does at the file's tip, so the mirror applies them after the
/// commit.
const ResolvingTestSink = struct {
    inner: TestSink,

    fn submit(ptr: *anyopaque, scope: []const u8, mutations: []const Mutation, durable: bool) anyerror!void {
        const self: *ResolvingTestSink = @ptrCast(@alignCast(ptr));
        for (mutations) |m| {
            if (isResolution(m.namespace)) {
                const resolver = try resolverOf(m);
                try resolver.run(.{ .ptr = self, .getFn = tipGet });
                try TestSink.submit(&self.inner, scope, resolver.outputs.items, durable);
                continue;
            }
            try TestSink.submit(&self.inner, scope, &.{m}, durable);
        }
    }

    fn tipGet(ptr: *anyopaque, allocator: Allocator, namespace: ?[]const u8, key: []const u8) anyerror!?[]u8 {
        const self: *ResolvingTestSink = @ptrCast(@alignCast(ptr));
        const i = self.inner.findIndex(namespace, key) orelse return null;
        return try allocator.dupe(u8, self.inner.entries.items[i].value);
    }

    fn loadAllAlloc(ptr: *anyopaque, allocator: Allocator, scope: []const u8) anyerror![]Entry {
        const self: *ResolvingTestSink = @ptrCast(@alignCast(ptr));
        return TestSink.loadAllAlloc(&self.inner, allocator, scope);
    }

    fn sink(self: *ResolvingTestSink) Sink {
        return .{ .ptr = self, .submit = submit, .loadAllAlloc = loadAllAlloc, .resolves = true };
    }
};

// Stamps describe published mirror state only. Whatever allocation fails
// once the sink has committed a resolver's decision, the backend records no
// stamp for the discarded tree, and a mirror left behind the catalog fails
// closed. With no failure the decision's stamp lands with its value.
test "native catalog backend publishes decision stamps only with the mirror that applies them" {
    const a = std.testing.allocator;
    const Decide = struct {
        fn resolve(_: *anyopaque, _: TipReader, resolver: *Resolver) anyerror!void {
            try resolver.put("doc_map", "doc:a", "v2");
        }
    };
    var context: u8 = 0;
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = fail_index });
        var sink_impl = ResolvingTestSink{ .inner = .{ .allocator = a } };
        defer sink_impl.inner.deinit();
        var backend = Backend.init(failing.allocator(), .{ .sink = sink_impl.sink(), .scope = "idx1" }) catch continue;
        defer backend.close();
        backend.beginPendingDecision();
        defer backend.finishPendingDecision();
        var resolver = Resolver.init(a, &context, Decide.resolve);
        defer resolver.deinit();
        resolver.stamp_backend = &backend;
        var txn = backend.beginWrite() catch continue;
        txn.stageResolver(&resolver) catch {
            txn.abort();
            continue;
        };
        txn.commit() catch {
            txn.abort();
            try std.testing.expectEqual(@as(u32, 0), backend.applied_stamps.count());
            if (sink_impl.inner.findIndex("doc_map", "doc:a") != null) {
                try std.testing.expect(backend.mirror_invalid.load(.acquire));
            }
            continue;
        };
        try std.testing.expectEqual(@as(?u64, resolver.stamp), backend.applied_stamps.get("doc_map\x00doc:a"));
        var read = try backend.beginRead();
        defer read.abort();
        try std.testing.expectEqualStrings("v2", try read.get(.{ .name = "doc_map" }, "doc:a"));
        break;
    }
    try std.testing.expect(fail_index > 0);
}

// One resolver deciding many keys stages each key's stamp once, in a map
// keyed by namespace and key, rather than scanning what it staged so far.
test "native catalog backend stages one stamp per key for a resolver with many outputs" {
    const a = std.testing.allocator;
    const key_count = 4096;
    const Decide = struct {
        fn resolve(_: *anyopaque, _: TipReader, resolver: *Resolver) anyerror!void {
            var buf: [32]u8 = undefined;
            for (0..key_count) |i| try resolver.put("doc_map", try std.fmt.bufPrint(&buf, "doc:{d}", .{i}), "v");
        }
    };
    var sink_impl = ResolvingTestSink{ .inner = .{ .allocator = a } };
    defer sink_impl.inner.deinit();
    var backend = try Backend.init(a, .{ .sink = sink_impl.sink(), .scope = "idx1" });
    defer backend.close();
    backend.beginPendingDecision();
    defer backend.finishPendingDecision();
    var context: u8 = 0;
    var resolver = Resolver.init(a, &context, Decide.resolve);
    defer resolver.deinit();
    resolver.stamp_backend = &backend;
    var txn = try backend.beginWrite();
    errdefer txn.abort();
    try txn.stageResolver(&resolver);
    try txn.commit();
    try std.testing.expectEqual(@as(u32, key_count), backend.applied_stamps.count());
    try std.testing.expectEqual(@as(?u64, resolver.stamp), backend.applied_stamps.get("doc_map\x00doc:4095"));
}

test "native catalog backend supports prefix cursors over a namespace" {
    // Regression: PersistentIndex.open's loadActiveSegmentIdsFromTxn /
    // loadSegmentIdsForMetaPrefix prefix-scan the `meta` keyspace via
    // MainTxn.openCursor on every open. This backend originally reported
    // `capabilities().cursors = false` and defined no `openCursor` method,
    // so `backend_erased` never wired up `open_cursor`, and any real
    // PersistentIndex.open against this backend failed with
    // error.Unsupported before a single document could be indexed.
    const a = std.testing.allocator;
    var test_sink = TestSink{ .allocator = a };
    defer test_sink.deinit();

    var backend = try Backend.init(a, .{ .sink = test_sink.sink(), .scope = "idx1" });
    defer backend.close();
    var runtime = try backend.runtimeNamespaceStore(a);
    defer runtime.deinit();

    try std.testing.expect(runtime.capabilities().cursors);

    {
        var txn = try runtime.beginWrite();
        try txn.put(.{ .name = "meta" }, "active-segment/\x00\x00\x00\x00\x00\x00\x00\x01", "1");
        try txn.put(.{ .name = "meta" }, "active-segment/\x00\x00\x00\x00\x00\x00\x00\x02", "1");
        try txn.put(.{ .name = "meta" }, "other-key", "unrelated");
        try txn.commit();
    }

    var txn = try runtime.beginRead();
    defer txn.abort();
    var cursor = try txn.openCursor(.{ .name = "meta" });
    defer cursor.close();

    var found = try cursor.seekAtOrAfter("active-segment/");
    var count: usize = 0;
    while (found) |entry| {
        if (!std.mem.startsWith(u8, entry.key, "active-segment/")) break;
        count += 1;
        found = try cursor.next();
    }
    try std.testing.expectEqual(@as(usize, 2), count);
}

test "native catalog erased pins outlive rollback and removal without holding a transaction" {
    const a = std.testing.allocator;
    var sink = TestSink{ .allocator = a };
    defer sink.deinit();
    var backend = try Backend.init(a, .{ .sink = sink.sink(), .scope = "segments" });
    defer backend.close();
    var runtime = try backend.runtimeNamespaceStore(a);
    defer runtime.deinit();
    const ns: backend_types.Namespace = .{ .name = "segments" };
    const value: [ordered.min_lease_bytes]u8 = @splat(41);
    var seed = try runtime.beginWrite();
    try seed.put(ns, "k", &value);
    try seed.commit();
    var read = try runtime.beginRead();
    const committed = (try read.pinValue(ns, "k")).?;
    defer committed.release(committed.owner);
    read.abort();
    var txn = try runtime.beginWrite();
    const updated: [value.len]u8 = @splat(99);
    var slot = try a.dupe(u8, &updated);
    defer a.free(slot);
    const ptr = slot.ptr;
    try std.testing.expect(!try txn.tryAdopt(ns, "k", std.heap.page_allocator, &slot));
    try std.testing.expectEqualSlices(u8, &updated, slot);
    try std.testing.expect(try txn.tryAdopt(ns, "k", a, &slot));
    try std.testing.expectEqual(@as(usize, 0), slot.len);
    const uncommitted = (try txn.pinValue(ns, "k")).?;
    defer uncommitted.release(uncommitted.owner);
    try std.testing.expect(ptr == uncommitted.bytes.ptr);
    txn.abort();
    var remove = try runtime.beginWrite();
    try remove.delete(ns, "k");
    try remove.commit();
    try std.testing.expectEqualSlices(u8, &value, committed.bytes);
    try std.testing.expectEqualSlices(u8, &updated, uncommitted.bytes);
}

test "native catalog backend pins pending segment values independently through replacement and deletion" {
    const a = std.testing.allocator;
    var test_sink = TestSink{ .allocator = a };
    defer test_sink.deinit();
    var backend = try Backend.init(a, .{ .sink = test_sink.sink(), .scope = "index" });
    defer backend.close();
    const ns: backend_types.Namespace = .{ .name = "segments" };
    for ([_]bool{ false, true }) |commit| {
        var txn = try backend.beginWrite();
        defer txn.abort();
        var value: [ordered.min_lease_bytes]u8 = @splat(17);
        try txn.put(ns, "segment", &value);
        const original = txn.pending.items[0].value;
        try std.testing.expect(original.ptr == txn.rc.?.state.tree.get(ns.name, "segment").?.ptr);
        @memset(&value, 42);
        try txn.put(ns, "segment", &value);
        try txn.delete(ns, "segment");
        try std.testing.expect(std.mem.allEqual(u8, original, 17));
        try std.testing.expectEqualSlices(u8, &value, txn.pending.items[1].value);
        if (commit) try txn.commit();
    }
}

test "native catalog backend keeps a value read back in a write transaction alive across later writes" {
    // Regression: a write transaction that put a key, read it back, and put
    // it again freed the first value's tree node, so the borrowed read (a
    // graph metric page's worker id) pointed at freed memory and a later
    // encode copied it onto itself (`@memcpy arguments alias`).
    const a = std.testing.allocator;
    var test_sink = TestSink{ .allocator = a };
    defer test_sink.deinit();

    var backend = try Backend.init(a, .{ .sink = test_sink.sink(), .scope = "idx1" });
    defer backend.close();
    var runtime = try backend.runtimeNamespaceStore(a);
    defer runtime.deinit();

    var txn = try runtime.beginWrite();
    errdefer txn.abort();
    try txn.put(.{ .name = "meta" }, "page", "worker-a");
    const first = try txn.get(.{ .name = "meta" }, "page");
    try txn.put(.{ .name = "meta" }, "page", "worker-b");
    try txn.delete(.{ .name = "meta" }, "page");
    try std.testing.expectEqualStrings("worker-a", first);
    try txn.put(.{ .name = "meta" }, "page", "worker-c");
    const second = try txn.get(.{ .name = "meta" }, "page");
    try txn.put(.{ .name = "meta" }, "page", "worker-d");
    try std.testing.expectEqualStrings("worker-c", second);
    try std.testing.expectEqualStrings("worker-a", first);
    try txn.commit();
}

test "native catalog backend reads and writes through the sink, one submit per commit" {
    const a = std.testing.allocator;
    var test_sink = TestSink{ .allocator = a };
    defer test_sink.deinit();

    var backend = try Backend.init(a, .{ .sink = test_sink.sink(), .scope = "idx1" });
    defer backend.close();

    var runtime = try backend.runtimeNamespaceStore(a);
    defer runtime.deinit();

    {
        var txn = try runtime.beginWrite();
        try txn.put(.{}, "meta:a", "1");
        try txn.put(.{ .name = "segments" }, "seg:1", "bytes-1");
        try txn.put(.{ .name = "segments" }, "seg:2", "bytes-2");
        try txn.commit();
    }
    try std.testing.expectEqual(@as(usize, 1), test_sink.submit_calls);
    try std.testing.expectEqual(@as(usize, 3), test_sink.entries.items.len);

    {
        var txn = try runtime.beginRead();
        defer txn.abort();
        try std.testing.expectEqualStrings("1", try txn.get(.{}, "meta:a"));
        try std.testing.expectEqualStrings("bytes-1", try txn.get(.{ .name = "segments" }, "seg:1"));
    }

    {
        var txn = try runtime.beginWrite();
        try txn.delete(.{ .name = "segments" }, "seg:1");
        try txn.commit();
    }
    try std.testing.expectEqual(@as(usize, 2), test_sink.submit_calls);
    try std.testing.expectEqual(@as(usize, 2), test_sink.entries.items.len);

    {
        var txn = try runtime.beginRead();
        defer txn.abort();
        try std.testing.expectError(error.NotFound, txn.get(.{ .name = "segments" }, "seg:1"));
        try std.testing.expectEqualStrings("bytes-2", try txn.get(.{ .name = "segments" }, "seg:2"));
    }
}

test "native catalog backend seeds its mirror from the sink on open" {
    const a = std.testing.allocator;
    var test_sink = TestSink{ .allocator = a };
    defer test_sink.deinit();
    try TestSink.submit(&test_sink, "idx1", &.{
        .{ .namespace = "meta", .key = "k", .value = "preexisting" },
    }, true);
    test_sink.submit_calls = 0;

    var backend = try Backend.init(a, .{ .sink = test_sink.sink(), .scope = "idx1" });
    defer backend.close();
    var runtime = try backend.runtimeNamespaceStore(a);
    defer runtime.deinit();

    var txn = try runtime.beginRead();
    defer txn.abort();
    try std.testing.expectEqualStrings("preexisting", try txn.get(.{ .name = "meta" }, "k"));
    try std.testing.expectEqual(@as(usize, 0), test_sink.submit_calls);
}

test "native catalog backend read transactions are snapshot isolated across a commit" {
    const a = std.testing.allocator;
    var test_sink = TestSink{ .allocator = a };
    defer test_sink.deinit();

    var backend = try Backend.init(a, .{ .sink = test_sink.sink(), .scope = "idx1" });
    defer backend.close();
    var runtime = try backend.runtimeNamespaceStore(a);
    defer runtime.deinit();

    {
        var txn = try runtime.beginWrite();
        try txn.put(.{}, "k", "before");
        try txn.commit();
    }

    var read_before = try runtime.beginRead();
    defer read_before.abort();

    {
        var txn = try runtime.beginWrite();
        try txn.put(.{}, "k", "after");
        try txn.commit();
    }

    try std.testing.expectEqualStrings("before", try read_before.get(.{}, "k"));

    var read_after = try runtime.beginRead();
    defer read_after.abort();
    try std.testing.expectEqualStrings("after", try read_after.get(.{}, "k"));
}

test "native catalog backend setDurable makes a ride-along commit visible without marking it durable" {
    const a = std.testing.allocator;
    var test_sink = TestSink{ .allocator = a };
    defer test_sink.deinit();

    var backend = try Backend.init(a, .{ .sink = test_sink.sink(), .scope = "idx1" });
    defer backend.close();
    var runtime = try backend.runtimeNamespaceStore(a);
    defer runtime.deinit();

    {
        var txn = try runtime.beginWrite();
        txn.setDurableHint(false);
        try txn.put(.{ .name = "meta" }, "merge-result", "ride-along");
        try txn.commit();
    }
    try std.testing.expectEqual(@as(usize, 1), test_sink.submit_calls);
    try std.testing.expectEqual(@as(usize, 0), test_sink.durable_submit_calls);
    try std.testing.expectEqual(@as(usize, 1), test_sink.non_durable_submit_calls);

    // Ride-along commits are still immediately visible to this backend's
    // own readers; only the sink's own durability bookkeeping differs.
    {
        var txn = try runtime.beginRead();
        defer txn.abort();
        try std.testing.expectEqualStrings("ride-along", try txn.get(.{ .name = "meta" }, "merge-result"));
    }

    // Omitting setDurable keeps the default: durable.
    {
        var txn = try runtime.beginWrite();
        try txn.put(.{ .name = "meta" }, "ack-result", "foreground");
        try txn.commit();
    }
    try std.testing.expectEqual(@as(usize, 1), test_sink.durable_submit_calls);
}

test "native catalog backend sink failure aborts the transaction without publishing" {
    const a = std.testing.allocator;
    var test_sink = TestSink{ .allocator = a };
    defer test_sink.deinit();

    const FailingSink = struct {
        fn submit(_: *anyopaque, _: []const u8, _: []const Mutation, _: bool) anyerror!void {
            return error.InjectedSyncFault;
        }
    };

    var backend = try Backend.init(a, .{ .sink = test_sink.sink(), .scope = "idx1" });
    defer backend.close();
    var runtime = try backend.runtimeNamespaceStore(a);
    defer runtime.deinit();

    // Swap in a failing sink for this one write.
    backend.sink = .{ .ptr = &test_sink, .submit = FailingSink.submit, .loadAllAlloc = TestSink.loadAllAlloc };

    {
        var txn = try runtime.beginWrite();
        try txn.put(.{}, "k", "v");
        try std.testing.expectError(error.InjectedSyncFault, txn.commit());
        txn.abort();
    }

    var read = try runtime.beginRead();
    defer read.abort();
    try std.testing.expectError(error.NotFound, read.get(.{}, "k"));
}

test "native catalog backend applyExternallyCommittedMutations syncs the read mirror without calling the sink" {
    // WS4 phase 2: an externally-driven native commit (lite/docstore.zig's
    // Txn.putIndexCatalogBatch) never calls this backend's Sink.submit --
    // it writes the durable index-catalog records itself, in the same
    // transaction as a primary write. This is the "install the in-memory
    // snapshot" step that must run after that commit succeeds, so this
    // backend's own readers (and later writers computing e.g. the next
    // segment id from what they can read back) see it.
    const a = std.testing.allocator;
    var test_sink = TestSink{ .allocator = a };
    defer test_sink.deinit();

    var backend = try Backend.init(a, .{ .sink = test_sink.sink(), .scope = "idx1" });
    defer backend.close();
    var runtime = try backend.runtimeNamespaceStore(a);
    defer runtime.deinit();

    // A snapshot taken before the external mutations must stay frozen
    // (copy-on-write, exactly like a transaction's own commit).
    var read_before = try runtime.beginRead();
    defer read_before.abort();

    try backend.applyExternallyCommittedMutations(&.{
        .{ .namespace = "segments", .key = "seg:1", .value = "bytes-1" },
        .{ .namespace = "meta", .key = "active-segment/1", .value = "1" },
    });
    try std.testing.expectEqual(@as(usize, 0), test_sink.submit_calls);

    try std.testing.expectError(error.NotFound, read_before.get(.{ .name = "segments" }, "seg:1"));

    var read_after = try runtime.beginRead();
    defer read_after.abort();
    try std.testing.expectEqualStrings("bytes-1", try read_after.get(.{ .name = "segments" }, "seg:1"));
    try std.testing.expectEqualStrings("1", try read_after.get(.{ .name = "meta" }, "active-segment/1"));

    // A delete of a record this mirror never had is tolerated, not an error.
    try backend.applyExternallyCommittedMutations(&.{
        .{ .namespace = "segments", .key = "never-existed", .is_delete = true },
        .{ .namespace = "meta", .key = "active-segment/1", .is_delete = true },
    });
    var read_final = try runtime.beginRead();
    defer read_final.abort();
    try std.testing.expectError(error.NotFound, read_final.get(.{ .name = "meta" }, "active-segment/1"));
    try std.testing.expectEqualStrings("bytes-1", try read_final.get(.{ .name = "segments" }, "seg:1"));
}

test "native catalog backend runtimeStore gives a flat (non-namespaced) erased Store" {
    // graph/graph.zig's `openEdgeStore` uses this, not `runtimeNamespaceStore`:
    // forward/reverse adjacency is a flat keyspace, one `Backend`/scope per
    // store, with no namespace indirection.
    const a = std.testing.allocator;
    var test_sink = TestSink{ .allocator = a };
    defer test_sink.deinit();

    var backend = try Backend.init(a, .{ .sink = test_sink.sink(), .scope = "graph:g:forward" });
    defer backend.close();
    var runtime = try backend.runtimeStore(a, .{});
    defer runtime.deinit();

    try std.testing.expect(runtime.capabilities().cursors);

    {
        var batch = try runtime.beginBatch();
        try batch.put("edge:a->b", "1.0");
        try batch.commit();
    }
    try std.testing.expectEqual(@as(usize, 1), test_sink.submit_calls);

    var read = try runtime.beginRead();
    defer read.abort();
    try std.testing.expectEqualStrings("1.0", try read.get("edge:a->b"));
}

test "native catalog backend runtimeStore reads fork at the parent's snapshot and outlive it" {
    // Cypher edge expansion forks the graph adjacency read it pinned for the
    // statement; without a fork the erased read reports
    // ReadSnapshotForkUnsupported.
    const a = std.testing.allocator;
    var test_sink = TestSink{ .allocator = a };
    defer test_sink.deinit();

    var backend = try Backend.init(a, .{ .sink = test_sink.sink(), .scope = "graph:g:forward" });
    defer backend.close();
    var runtime = try backend.runtimeStore(a, .{});
    defer runtime.deinit();

    {
        var batch = try runtime.beginBatch();
        try batch.put("edge:a->b", "1.0");
        try batch.commit();
    }
    var read = try runtime.beginRead();
    var fork = try read.forkRead();
    defer fork.abort();
    read.abort();
    {
        var batch = try runtime.beginBatch();
        try batch.put("edge:a->b", "2.0");
        try batch.put("edge:b->c", "3.0");
        try batch.commit();
    }
    try std.testing.expectEqualStrings("1.0", try fork.get("edge:a->b"));
    try std.testing.expectError(error.NotFound, fork.get("edge:b->c"));
    var nested = try fork.forkRead();
    defer nested.abort();
    var cursor = try nested.openCursor();
    defer cursor.close();
    const first = (try cursor.first()).?;
    try std.testing.expectEqualStrings("edge:a->b", first.key);
    try std.testing.expect((try cursor.next()) == null);

    var write = try backend.boundWrite(.{});
    defer write.abort();
    try std.testing.expectError(error.ReadSnapshotForkUnsupported, write.forkBorrowedRead());
}

test "native catalog backend runtimeStore binds one namespace, isolated from other namespaces" {
    // `runtimeStore` is what a vector-index caller (sparse's SparseIndex,
    // and dense's HBC backend) uses instead of `runtimeNamespaceStore`: a
    // single namespace baked into the returned `backend_erased.Store`, same
    // shape as `mem_backend.zig`/`lsm_backend.zig`'s own `runtimeStore`.
    const a = std.testing.allocator;
    var test_sink = TestSink{ .allocator = a };
    defer test_sink.deinit();

    var backend = try Backend.init(a, .{ .sink = test_sink.sink(), .scope = "sparse-idx1" });
    defer backend.close();

    var store = try backend.runtimeStore(a, .{ .name = "postings" });
    defer store.deinit();

    {
        var txn = try store.beginWrite();
        try txn.put("term:a", "doc-1");
        try txn.commit();
    }
    try std.testing.expectEqual(@as(usize, 1), test_sink.submit_calls);

    {
        var read = try store.beginRead();
        defer read.abort();
        try std.testing.expectEqualStrings("doc-1", try read.get("term:a"));
    }

    // A write through this namespace-bound store must not leak into a
    // sibling namespace's keyspace -- `NamespaceTxn` already scopes by
    // namespace, but `runtimeStore`'s whole point is to bind that scope
    // once instead of trusting every call site to pass it correctly.
    var other_namespace = try backend.runtimeNamespaceStore(a);
    defer other_namespace.deinit();
    var other_read = try other_namespace.beginRead();
    defer other_read.abort();
    try std.testing.expectError(error.NotFound, other_read.get(.{ .name = "meta" }, "term:a"));
    try std.testing.expectEqualStrings("doc-1", try other_read.get(.{ .name = "postings" }, "term:a"));
}

test "native catalog backend boundWrite exposes pending mutations before commit, for an external fold-in" {
    // The shape `graph/graph.zig`'s `prepareInlineEdgePublication` depends
    // on: build up a transaction's puts, harvest its `pendingMutations()`
    // (deep-copying before `abort()`, since the arena backing them dies
    // with the transaction), and never call `commit()` -- this `Sink` must
    // see zero submits for the harvested mutations to be foldable into a
    // different, externally-owned native transaction instead.
    const a = std.testing.allocator;
    var test_sink = TestSink{ .allocator = a };
    defer test_sink.deinit();

    var backend = try Backend.init(a, .{ .sink = test_sink.sink(), .scope = "graph:g:reverse" });
    defer backend.close();

    var txn = try backend.boundWrite(.{});
    try txn.put("edge:b<-a", "1.0");
    try txn.put("meta:edge_count", "1");

    const pending = txn.pendingMutations();
    try std.testing.expectEqual(@as(usize, 2), pending.len);
    try std.testing.expectEqualStrings("edge:b<-a", pending[0].key);
    try std.testing.expectEqualStrings("1.0", pending[0].value);
    try std.testing.expectEqualStrings("meta:edge_count", pending[1].key);

    txn.abort();
    try std.testing.expectEqual(@as(usize, 0), test_sink.submit_calls);
    try std.testing.expectEqual(@as(usize, 0), test_sink.entries.items.len);
}

test "native catalog backend runtimeStore beginBatchWithOptions rides along without its own durable submit" {
    const a = std.testing.allocator;
    var test_sink = TestSink{ .allocator = a };
    defer test_sink.deinit();

    var backend = try Backend.init(a, .{ .sink = test_sink.sink(), .scope = "sparse-idx1" });
    defer backend.close();

    var store = try backend.runtimeStore(a, .{ .name = "postings" });
    defer store.deinit();

    {
        var batch = try store.beginBatchWithOptions(.{ .durability = .ride_along });
        try batch.put("merge-result", "ride-along");
        try batch.commit();
    }
    try std.testing.expectEqual(@as(usize, 1), test_sink.submit_calls);
    try std.testing.expectEqual(@as(usize, 0), test_sink.durable_submit_calls);
    try std.testing.expectEqual(@as(usize, 1), test_sink.non_durable_submit_calls);

    {
        var read = try store.beginRead();
        defer read.abort();
        try std.testing.expectEqualStrings("ride-along", try read.get("merge-result"));
    }

    // The plain (default-durability) path through the same Store is
    // unaffected: omitting `.ride_along` keeps paying a durable submit.
    {
        var batch = try store.beginBatchWithOptions(.{});
        try batch.put("ack-result", "foreground");
        try batch.commit();
    }
    try std.testing.expectEqual(@as(usize, 1), test_sink.durable_submit_calls);
}

test "native catalog backend beginBatchWithOptions on the NamespaceStore surface also rides along" {
    // Same coverage as the runtimeStore test above, but through
    // `Backend.beginBatchWithOptions` directly -- the surface
    // `runtimeNamespaceStore`'s erased `NamespaceBatch` wraps. Regression
    // guard for this method's `.ride_along` handling (it used to discard
    // `options` entirely).
    const a = std.testing.allocator;
    var test_sink = TestSink{ .allocator = a };
    defer test_sink.deinit();

    var backend = try Backend.init(a, .{ .sink = test_sink.sink(), .scope = "idx1" });
    defer backend.close();

    {
        var txn = try backend.beginBatchWithOptions(.{ .durability = .ride_along });
        try txn.put(.{ .name = "meta" }, "merge-result", "ride-along");
        try txn.commit();
    }
    try std.testing.expectEqual(@as(usize, 0), test_sink.durable_submit_calls);
    try std.testing.expectEqual(@as(usize, 1), test_sink.non_durable_submit_calls);
}

test "native catalog writer view isolates queued mutations from the serving root" {
    const a = std.testing.allocator;
    var backing = TestSink{ .allocator = a };
    defer backing.deinit();
    var serving = try Backend.init(a, .{ .sink = backing.sink(), .scope = "index" });
    defer serving.close();
    var writer = try serving.forkWriterView();
    defer writer.close();

    try std.testing.expectError(error.IndexApplyBusy, serving.beginWrite());

    try writer.applyExternallyCommittedMutations(&.{.{ .namespace = null, .key = "key", .value = "queued" }});
    var next = try writer.beginWrite();
    defer next.abort();
    try std.testing.expectEqualStrings("queued", try next.get(.{}, "key"));
    try next.put(.{}, "key", "second");
    try std.testing.expectError(error.WriterViewCannotCommit, next.commit());

    var query = try serving.beginRead();
    defer query.abort();
    try std.testing.expectError(error.NotFound, query.get(.{}, "key"));
    try std.testing.expectEqual(@as(usize, 0), backing.entries.items.len);
}

test "native catalog mirror keeps original snapshot after a partial reload fails" {
    const FailingScan = struct {
        const Broken = struct {
            len: usize = 8192,
            pub fn readInto(_: @This(), dest: []u8) !void {
                @memset(dest[0..64], 0xa5);
                return error.InvalidNativeValueChain;
            }
        };

        fn load(_: *anyopaque, _: []const u8, builder: *MirrorBuilder) !void {
            try builder.add(null, "key", @as([]const u8, "unpublished"));
            try builder.add("segments", "broken", Broken{});
        }
    };
    const a = std.testing.allocator;
    var sink = TestSink{ .allocator = a };
    defer sink.deinit();
    try TestSink.submit(&sink, "idx", &.{.{ .namespace = null, .key = "key", .value = "original" }}, true);
    var backend = try Backend.init(a, .{ .sink = sink.sink(), .scope = "idx" });
    defer backend.close();
    var runtime = try backend.runtimeNamespaceStore(a);
    defer runtime.deinit();
    var prior = try runtime.beginRead();
    defer prior.abort();
    backend.sink.loadMirror = FailingScan.load;
    try std.testing.expectError(error.InvalidNativeValueChain, backend.reloadMirror());
    var current = try runtime.beginRead();
    defer current.abort();
    try std.testing.expectEqualStrings("original", try prior.get(.{}, "key"));
    try std.testing.expectEqualStrings("original", try current.get(.{}, "key"));
    try std.testing.expectError(error.NotFound, current.get(.{ .name = "segments" }, "broken"));
}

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

//! Table-facing state of a leader-replicated LEANN index (one per replica).
//!
//! Two inputs, kept apart:
//!
//! - Local derived replay (`noteWrites`) tells this replica which documents
//!   changed. It updates replica-local vector-id bindings and a durable
//!   "dirty" set of keys awaiting replication, each with the digest of its
//!   latest vector (or a delete marker). Every replica keeps this set, so a
//!   new leader already holds whatever was not yet replicated.
//! - Committed records (`applyRecord`, in Raft order) change the graph. A
//!   key leaves the dirty set when the committed vector and the local replay
//!   agree (matching digest). Either input can arrive first. A newer local
//!   change that raced ahead of the record is kept for re-planning.
//!
//! Only the leader calls `plan`, which turns dirty keys into one record at a
//! time (or a rebuild, past the delete threshold). Records the log skips as
//! stale leave their keys dirty, so they are simply planned again.

const std = @import("std");
const Allocator = std.mem.Allocator;
const leann = @import("antfly_vectorindex").leann;
const search_results = @import("antfly_vectorindex").search_results;
const search_types = @import("antfly_vectorindex").search_types;
const replica_mod = @import("leann_replica.zig");
const SearchGate = @import("leann_store.zig").SearchGate;
const RequestFilter = @import("leann_store.zig").Filter;
const Filter = @import("leann_filter.zig").Filter;

pub const file_name = "leann.replica";
const magic = "LEANNRST";
/// Version 2 adds transient coverage. Version 3 records the source replay
/// boundary independently of the position of committed graph records.
/// Version 4 distinguishes a committed removal awaiting local replay from
/// a bound vector whose first insert has yet to commit.
const format_version: u32 = 4;
pub const ReplaySeal = @import("projection_seal.zig").Seal;

pub fn writeReplaySeal(out: *std.Io.Writer, seal: ?ReplaySeal) !void {
    try out.writeByte(@intFromBool(seal != null));
    if (seal) |value| try out.writeAll(&try value.encode());
}

pub fn readReplaySeal(r: *leann.Frame) !?ReplaySeal {
    switch (try r.takeByte()) {
        0 => return null,
        1 => {
            var encoded: ReplaySeal.Encoded = undefined;
            try r.reserve(encoded.len);
            try r.input.readSliceAll(&encoded);
            return try ReplaySeal.decode(&encoded);
        },
        else => return error.InvalidProjectionSeal,
    }
}
const delete_digest: u64 = 0;
/// Dirty marker for "re-index from the stored vector": set after an install
/// for keys the generation lacks. `vectorDigest` values are odd, so even
/// sentinels never collide with them.
const refresh_digest: u64 = 2;
/// The committed graph arrived before local replay supplied its vector id.
/// This holds coverage open but is never a request to change the graph.
const awaiting_binding: u64 = 4;

const Dirty = struct {
    digest: u64,
    seq: u64,
    /// A committed graph removal displaced this exact, previously clean
    /// binding. Keep the old digest in case the source still owns the key.
    removed_before_replay: bool = false,
};

/// Loads a stored vector by local vector id and key (HBC's loader shape).
pub const VectorLoader = struct {
    load_batch_session: ?*const fn (*anyopaque, Allocator, []const u64, []const []const u8, []f32, []bool, *u64, *@import("leann_recovery.zig").Session) anyerror!void = null,
    ctx: *anyopaque,
    load: *const fn (ctx: *anyopaque, alloc: Allocator, vector_id: u64, metadata: []const u8) anyerror![]f32,
    /// Optional batch form (see `leann_replica.VectorLoader.load_batch`).
    load_batch: ?*const fn (ctx: *anyopaque, alloc: Allocator, vector_ids: []const u64, metadata: []const []const u8, out: []f32, found: []bool) anyerror!void = null,
    load_batch_timed: ?*const fn (ctx: *anyopaque, alloc: Allocator, vector_ids: []const u64, metadata: []const []const u8, out: []f32, found: []bool, reembed_ns: *u64) anyerror!void = null,
    /// Validate an indexed digest without re-embedding the source.
    validate_digest: ?*const fn (ctx: *anyopaque, alloc: Allocator, metadata: []const u8, digest: u64) anyerror!bool = null,
};

pub const Options = struct {
    replica: replica_mod.Options,
    /// Keys per planned record.
    max_record_keys: usize = 256,
    /// Encoded bytes per planned record, well under the Raft command limit
    /// (`types.leann_record_max_bytes`, 8 MiB) once the incarnation envelope
    /// and an inlined first generation (`inline_generation_limit`) are added.
    /// Large vectors make a full `max_record_keys` batch exceed it, so the
    /// planner halves the batch until the record fits.
    max_record_bytes: usize = 4 << 20,
    /// See `ReplicatedState.inflight_waits`.
    max_inflight_waits: u32 = 8,
    /// Plan a rebuild once this fraction of graph nodes is deleted.
    rebuild_deleted_fraction: f64 = 0.2,
    /// Plan a checkpoint generation after this many records, which bounds
    /// the log history replicas keep for catch-up.
    checkpoint_records: u64 = 20_000,
    search_ef: u32 = 0,
    bound_scale: f32 = 1.0,
    batch_size: u32 = 0,
    /// Re-embedding time per query before reporting incomplete coverage;
    /// zero disables the budget.
    reembed_budget_ms: u32 = 0,
    /// `vector_storage: transient`: stored vectors the graph covers are
    /// replaced by stubs (through elide records), so rebuilds use the
    /// RaBitQ codes instead of loading vectors.
    transient: bool = false,
    media_int8: bool = false,
};

/// A planned record, plus generation bytes the leader must make fetchable
/// when the record does not inline them.
pub const Planned = struct {
    record: []u8,
    blob: ?Blob = null,
    invalidated_removal: bool = false,

    pub const Blob = struct { generation: u64, digest: u64, bytes: []u8 };

    pub fn deinit(self: *Planned, alloc: Allocator) void {
        alloc.free(self.record);
        if (self.blob) |b| alloc.free(b.bytes);
        self.* = undefined;
    }
};

/// Generations larger than the inline limit travel through the log as
/// chunk records; replicas store them and the digest-only install record
/// assembles them. Chunk records start with `chunk_magic`, replica records
/// with a different byte, so one command type carries both.
pub const chunk_magic: u8 = 0x43; // 'C'
pub const chunk_bytes: usize = 1 << 20;

pub const Chunk = struct { generation: u64, digest: u64, seq: u32, total: u32, data: []const u8 };

/// Every persisted record is wrapped with the identity of the index
/// incarnation that planned it. Records are keyed by index name, so after
/// an index is dropped and recreated under the same name, records of the
/// old incarnation (left behind, or committed late) must not reach the new
/// one; every replica computes the same identity and skips them alike.
const incarnation_magic = "LNI1";

pub fn wrapIncarnation(alloc: Allocator, incarnation: u64, record: []const u8) ![]u8 {
    const out = try alloc.alloc(u8, incarnation_magic.len + 8 + record.len);
    @memcpy(out[0..incarnation_magic.len], incarnation_magic);
    std.mem.writeInt(u64, out[incarnation_magic.len..][0..8], incarnation, .little);
    @memcpy(out[incarnation_magic.len + 8 ..], record);
    return out;
}

pub const Incarnated = struct { incarnation: u64, record: []const u8 };

/// Null when `bytes` is not a wrapped record.
pub fn unwrapIncarnation(bytes: []const u8) ?Incarnated {
    if (bytes.len <= incarnation_magic.len + 8 or !std.mem.eql(u8, bytes[0..incarnation_magic.len], incarnation_magic)) return null;
    return .{
        .incarnation = std.mem.readInt(u64, bytes[incarnation_magic.len..][0..8], .little),
        .record = bytes[incarnation_magic.len + 8 ..],
    };
}

pub fn isChunkRecord(record: []const u8) bool {
    return record.len > 0 and record[0] == chunk_magic;
}

/// Splits generation bytes into encoded chunk records, in order.
pub fn encodeChunkRecords(alloc: Allocator, blob: Planned.Blob) ![][]u8 {
    const total: usize = @max(1, std.math.divCeil(usize, blob.bytes.len, chunk_bytes) catch unreachable);
    const out = try alloc.alloc([]u8, total);
    var made: usize = 0;
    errdefer {
        for (out[0..made]) |r| alloc.free(r);
        alloc.free(out);
    }
    for (0..total) |i| {
        const data = blob.bytes[@min(i * chunk_bytes, blob.bytes.len)..@min((i + 1) * chunk_bytes, blob.bytes.len)];
        const rec = try alloc.alloc(u8, 1 + 8 + 8 + 4 + 4 + data.len + 4);
        rec[0] = chunk_magic;
        std.mem.writeInt(u64, rec[1..9], blob.generation, .little);
        std.mem.writeInt(u64, rec[9..17], blob.digest, .little);
        std.mem.writeInt(u32, rec[17..21], @intCast(i), .little);
        std.mem.writeInt(u32, rec[21..25], @intCast(total), .little);
        @memcpy(rec[25..][0..data.len], data);
        std.mem.writeInt(u32, rec[rec.len - 4 ..][0..4], @import("antfly_hash").Crc32.hash(rec[0 .. rec.len - 4]), .little);
        out[i] = rec;
        made += 1;
    }
    return out;
}

/// Elide records list keys whose stored vector the graph already covers,
/// with that vector's digest. Applying one replaces each matching stored
/// vector by a stub inside the Raft apply transaction (see
/// `IndexManager.elideLeannVectorsTxn`); a vector that changed since (a
/// different digest) is left alone. Graph state is untouched.
pub const elide_magic: u8 = 0x45; // 'E'

pub const ElideEntry = struct { key: []const u8, digest: u64 };

pub fn isElideRecord(record: []const u8) bool {
    return record.len > 0 and record[0] == elide_magic;
}

pub fn encodeElideRecord(alloc: Allocator, entries: []const ElideEntry) ![]u8 {
    var w: std.Io.Writer.Allocating = .init(alloc);
    defer w.deinit();
    const wr = &w.writer;
    try wr.writeByte(elide_magic);
    try wr.writeInt(u32, @intCast(entries.len), .little);
    for (entries) |e| {
        try writeBytes(wr, e.key);
        try wr.writeInt(u64, e.digest, .little);
    }
    const crc = @import("antfly_hash").Crc32.hash(w.written());
    try wr.writeInt(u32, crc, .little);
    return w.toOwnedSlice();
}

/// Decodes an elide record; keys borrow from `record`.
pub fn decodeElideRecord(alloc: Allocator, record: []const u8) ![]ElideEntry {
    if (record.len < 9 or record[0] != elide_magic) return error.InvalidRecord;
    const body = record[0 .. record.len - 4];
    if (@import("antfly_hash").Crc32.hash(body) != std.mem.readInt(u32, record[record.len - 4 ..][0..4], .little)) return error.InvalidRecord;
    var r: std.Io.Reader = .fixed(body[1..]);
    const n = r.takeInt(u32, .little) catch return error.InvalidRecord;
    if (n > body.len / 12) return error.InvalidRecord;
    const out = try alloc.alloc(ElideEntry, n);
    errdefer alloc.free(out);
    for (out) |*e| {
        e.key = readBytes(&r) catch return error.InvalidRecord;
        e.digest = r.takeInt(u64, .little) catch return error.InvalidRecord;
    }
    if (r.bufferedLen() != 0) return error.InvalidRecord;
    return out;
}

/// Decodes a chunk record; `data` borrows from `record`.
pub fn decodeChunkRecord(record: []const u8) !Chunk {
    if (record.len < 29 or record[0] != chunk_magic) return error.InvalidRecord;
    if (@import("antfly_hash").Crc32.hash(record[0 .. record.len - 4]) != std.mem.readInt(u32, record[record.len - 4 ..][0..4], .little)) return error.InvalidRecord;
    const c = Chunk{
        .generation = std.mem.readInt(u64, record[1..9], .little),
        .digest = std.mem.readInt(u64, record[9..17], .little),
        .seq = std.mem.readInt(u32, record[17..21], .little),
        .total = std.mem.readInt(u32, record[21..25], .little),
        .data = record[25 .. record.len - 4],
    };
    if (c.total == 0 or c.seq >= c.total or c.data.len > chunk_bytes) return error.InvalidRecord;
    return c;
}

pub const Stats = struct {
    live: u64,
    graph_nodes: u64,
    deleted_nodes: u64,
    dirty: u64,
    generation: u64,
    applied_raft_index: u64,
};

pub const ReplicatedState = struct {
    alloc: Allocator,
    opts: Options,
    replica: replica_mod.Replica,
    replay_seal: ?ReplaySeal = null,
    /// key -> local vector id. Owns the keys.
    bindings: std.StringHashMapUnmanaged(u64) = .empty,
    /// local vector id -> key (borrowed from `bindings`).
    key_of: std.AutoHashMapUnmanaged(u64, []const u8) = .empty,
    /// Key -> vector digest or pending marker, plus the earliest outstanding
    /// sequence. Owns the keys.
    dirty: std.StringHashMapUnmanaged(Dirty) = .empty,
    /// Reconstructed from the dirty set on open. Never send a record or
    /// rebuild a generation for a key that only awaits local replay.
    awaiting_bindings: usize = 0,
    /// Ephemeral round-robin probe position, never part of the replay fence.
    binding_cursor: u32 = 0,
    /// Increments on every `markDirty`; see `coverageTarget`.
    dirty_seq: u64 = 0,
    /// Transient storage only: key -> digest of a vector a committed record
    /// put in the graph whose stored copy may still be full. The leader
    /// turns these into elide records. Owns the keys.
    covered: std.StringHashMapUnmanaged(u64) = .empty,
    /// Raft index of the last record applied (or skipped).
    applied_raft_index: u64 = 0,
    /// Earliest Raft index a replica needs to rebuild this state from the
    /// log: the current generation's first chunk, or its install record.
    /// Records before it may be pruned.
    generation_floor: u64 = 0,
    /// Lowest chunk Raft index read by the fetcher for the install being
    /// applied; set by the caller's fetcher.
    last_fetch_floor: ?u64 = null,
    /// Set while a planned record is uncommitted; cleared when any record
    /// applies or is skipped.
    inflight: bool = false,
    /// Planning attempts made while a record was in flight. Past
    /// `max_inflight_waits` the leader re-plans: the proposal may have been
    /// dropped without a leadership change. A duplicate is harmless, since
    /// whichever record applies second is stale.
    inflight_waits: u32 = 0,
    loader: ?VectorLoader = null,
    fetcher: ?replica_mod.GenerationFetcher = null,

    pub fn init(alloc: Allocator, opts: Options) !ReplicatedState {
        if (opts.transient and opts.replica.config.quantizer != .rabitq) return error.InvalidIndexConfig;
        return .{ .alloc = alloc, .opts = opts, .replica = try replica_mod.Replica.init(alloc, opts.replica) };
    }

    pub fn deinit(self: *ReplicatedState) void {
        self.replica.deinit();
        var it = self.bindings.keyIterator();
        while (it.next()) |k| self.alloc.free(k.*);
        self.bindings.deinit(self.alloc);
        self.key_of.deinit(self.alloc);
        var dit = self.dirty.keyIterator();
        while (dit.next()) |k| self.alloc.free(k.*);
        self.dirty.deinit(self.alloc);
        var cit = self.covered.keyIterator();
        while (cit.next()) |k| self.alloc.free(k.*);
        self.covered.deinit(self.alloc);
        self.* = undefined;
    }

    /// Check a private rebuild before the activation fence. A binding
    /// must resolve in both directions and either have a committed vector
    /// or carry a request that the next leader can actually plan. Tombstones
    /// and graph-only keys waiting for local replay are not source members.
    pub fn requireShadowBindings(self: *const ReplicatedState) !void {
        if (self.bindings.count() != self.key_of.count()) return error.RepairSourceCoverageIncomplete;
        var bound = self.bindings.iterator();
        while (bound.next()) |entry| {
            const key = entry.key_ptr.*;
            const reverse = self.key_of.get(entry.value_ptr.*) orelse return error.RepairSourceCoverageIncomplete;
            if (key.len == 0 or !std.mem.eql(u8, key, reverse)) return error.RepairSourceCoverageIncomplete;
            if (!self.dirty.contains(key) and self.replica.liveDigest(key) == null)
                return error.RepairSourceCoverageIncomplete;
        }
        var pending = self.dirty.iterator();
        while (pending.next()) |entry| {
            const digest = entry.value_ptr.digest;
            const needs_binding = digest == refresh_digest or digest & 1 != 0;
            if (!needs_binding and digest != delete_digest and digest != awaiting_binding)
                return error.RepairSourceCoverageIncomplete;
            if (self.bindings.contains(entry.key_ptr.*) != needs_binding)
                return error.RepairSourceCoverageIncomplete;
        }
    }

    pub fn stats(self: *const ReplicatedState) Stats {
        const index = self.replica.index;
        return .{
            .live = self.replica.liveCount(),
            .graph_nodes = if (index) |*i| i.node_count else 0,
            .deleted_nodes = if (index) |*i| i.deleted_count else 0,
            .dirty = self.dirty.count(),
            .generation = self.replica.generation,
            .applied_raft_index = self.applied_raft_index,
        };
    }

    // ---------------------------------------------------------------------
    // Local derived replay
    // ---------------------------------------------------------------------

    /// Records local writes (`vector_id`, `vector`, `metadata` = key) and
    /// deletes (by vector id). Idempotent.
    pub fn noteWrites(self: *ReplicatedState, items: anytype, deletes: []const u64) !void {
        for (deletes) |vector_id| {
            const key = self.key_of.get(vector_id) orelse continue;
            try self.noteUnbind(key);
            _ = self.key_of.remove(vector_id);
            const kv = self.bindings.fetchRemove(key).?;
            self.alloc.free(kv.key);
        }
        for (items) |item| {
            const key: []const u8 = item.metadata;
            if (key.len == 0) return error.MissingLeannKey;
            if (item.vector.len != self.opts.replica.config.dims) return error.DimensionMismatch;
            try self.bind(key, item.vector_id);
            const digest = replica_mod.vectorDigest(item.vector);
            const pending = self.dirty.get(key);
            // Rebinding an already committed vector is local work. A real
            // rewrite or delete can still be in flight, so retain its fence.
            if ((pending == null or pending.?.digest == awaiting_binding) and self.replica.liveDigest(key) == digest) {
                if (self.opts.transient) try self.markCovered(key, digest);
                self.clearDirty(key);
                continue;
            }
            try self.markDirty(key, digest);
        }
    }

    /// Shard range change (a split narrowed this shard, or a child opened
    /// over its range): every key `keep` rejects is unbound and marked for
    /// deletion, whether it is in the graph, the exact buffer, or only bound.
    /// The leader plans the deletes like any other (graph deletes, buffer
    /// deletes, or `forget` for keys the graph never saw), so every replica
    /// drops them at the same log position. Idempotent.
    pub fn dropKeysWhere(self: *ReplicatedState, ctx: anytype, comptime keep: fn (@TypeOf(ctx), []const u8) bool) !usize {
        var doomed = std.ArrayListUnmanaged([]u8).empty;
        defer {
            for (doomed.items) |k| self.alloc.free(k);
            doomed.deinit(self.alloc);
        }
        var seen = std.StringHashMapUnmanaged(void).empty;
        defer seen.deinit(self.alloc);
        const Collect = struct {
            fn add(state: *ReplicatedState, list: *std.ArrayListUnmanaged([]u8), set: *std.StringHashMapUnmanaged(void), key: []const u8) !void {
                if (set.contains(key)) return;
                const owned = try state.alloc.dupe(u8, key);
                errdefer state.alloc.free(owned);
                try set.put(state.alloc, owned, {});
                errdefer _ = set.remove(owned);
                try list.append(state.alloc, owned);
            }
        };
        var bound = self.bindings.keyIterator();
        while (bound.next()) |k| if (!keep(ctx, k.*)) try Collect.add(self, &doomed, &seen, k.*);
        var live = self.replica.node_of.keyIterator();
        while (live.next()) |k| if (!keep(ctx, k.*)) try Collect.add(self, &doomed, &seen, k.*);
        for (self.replica.buffer_keys.items) |k| if (!keep(ctx, k)) try Collect.add(self, &doomed, &seen, k);
        for (doomed.items) |key| {
            // Install retryable deletion intent before releasing the only
            // binding for a key that may not yet have reached the graph.
            try self.markDirty(key, delete_digest);
            if (self.bindings.fetchRemove(key)) |kv| {
                _ = self.key_of.remove(kv.value);
                self.alloc.free(kv.key);
            }
        }
        return doomed.items.len;
    }

    /// Replay of a key whose stored vector is an elided stub with `digest`
    /// (see `LeannStore.noteElided`).
    pub fn noteElided(self: *ReplicatedState, key: []const u8, vector_id: u64, digest: u64) !void {
        if (key.len == 0) return error.MissingLeannKey;
        try self.bind(key, vector_id);
        const live = self.replica.liveDigest(key);
        if (live == null or live.? != digest) return self.markDirty(key, refresh_digest);
        // Only a local binding wait can close without another commit. A
        // matching stub may replay repeatedly while a delete or rewrite
        // is still in flight. Preserve its earliest fence and latest value.
        if (self.dirty.get(key)) |pending| {
            if (pending.digest != awaiting_binding) return self.markDirty(key, digest);
            self.clearDirty(key);
        }
    }

    /// Only consume a committed removal when local replay unbinds the
    /// very same key. Graph absence alone still requires an ordered forget.
    fn noteUnbind(self: *ReplicatedState, key: []const u8) !void {
        if (self.dirty.get(key)) |pending| {
            if (pending.removed_before_replay and self.replica.liveDigest(key) == null) {
                self.clearDirty(key);
                return;
            }
        }
        try self.markDirty(key, delete_digest);
    }

    fn bind(self: *ReplicatedState, key: []const u8, vector_id: u64) !void {
        const current = self.bindings.get(key);
        if (current == vector_id) return;
        // Reserve before detaching either side of the one-to-one mapping.
        // A vector id can move to a new key or to another existing key.
        // In both cases the displaced graph entry needs a committed delete,
        // even if its value has not reached the graph yet.
        const owned = if (current == null) try self.alloc.dupe(u8, key) else null;
        errdefer if (owned) |bytes| self.alloc.free(bytes);
        if (owned != null) try self.bindings.ensureUnusedCapacity(self.alloc, 1);
        try self.key_of.ensureUnusedCapacity(self.alloc, 1);
        if (self.key_of.get(vector_id)) |old_key| {
            try self.noteUnbind(old_key);
            const kv = self.bindings.fetchRemove(old_key).?;
            self.alloc.free(kv.key);
        }
        if (owned) |bytes| {
            self.bindings.putAssumeCapacity(bytes, vector_id);
            self.key_of.putAssumeCapacity(vector_id, bytes);
        } else {
            _ = self.key_of.remove(current.?);
            const entry = self.bindings.getEntry(key).?;
            entry.value_ptr.* = vector_id;
            self.key_of.putAssumeCapacity(vector_id, entry.key_ptr.*);
        }
    }

    fn markDirty(self: *ReplicatedState, key: []const u8, digest: u64) !void {
        self.dirty_seq += 1;
        if (self.dirty.getPtr(key)) |d| {
            // Keep the earliest outstanding sequence: a waiter that saw the
            // older write stays blocked until a committed record settles
            // the key, even though a newer write replaced its digest.
            if (d.digest == awaiting_binding) self.awaiting_bindings -= 1;
            if (digest == awaiting_binding) self.awaiting_bindings += 1;
            d.digest = digest;
            d.removed_before_replay = false;
            return;
        }
        const owned = try self.alloc.dupe(u8, key);
        errdefer self.alloc.free(owned);
        try self.dirty.put(self.alloc, owned, .{ .digest = digest, .seq = self.dirty_seq });
        if (digest == awaiting_binding) self.awaiting_bindings += 1;
    }

    /// The write sequence a caller must see covered for every key marked
    /// dirty so far. Pass it to `covers`.
    pub fn coverageTarget(self: *const ReplicatedState) u64 {
        return self.dirty_seq;
    }

    /// True once committed records and local replay agree on every key
    /// marked dirty at or before `target`. Rewrites retain the first
    /// outstanding sequence.
    pub fn covers(self: *const ReplicatedState, target: u64) bool {
        var it = self.dirty.valueIterator();
        while (it.next()) |d| if (d.seq <= target) return false;
        return true;
    }

    fn clearDirty(self: *ReplicatedState, key: []const u8) void {
        if (self.dirty.fetchRemove(key)) |kv| {
            if (kv.value.digest == awaiting_binding) self.awaiting_bindings -= 1;
            self.alloc.free(kv.key);
        }
    }

    fn markCovered(self: *ReplicatedState, key: []const u8, digest: u64) !void {
        if (self.covered.getPtr(key)) |d| {
            d.* = digest;
            return;
        }
        const owned = try self.alloc.dupe(u8, key);
        errdefer self.alloc.free(owned);
        try self.covered.put(self.alloc, owned, digest);
    }

    fn clearCovered(self: *ReplicatedState, key: []const u8) void {
        if (self.covered.fetchRemove(key)) |kv| self.alloc.free(kv.key);
    }

    // ---------------------------------------------------------------------
    // Leader planning
    // ---------------------------------------------------------------------

    /// Plans the next record, or returns null when nothing is pending or a
    /// record is already in flight. Leader only.
    pub fn plan(self: *ReplicatedState, alloc: Allocator) !?Planned {
        if (self.inflight) {
            self.inflight_waits += 1;
            if (self.inflight_waits < self.opts.max_inflight_waits) return null;
            self.inflight = false;
        }
        self.inflight_waits = 0;
        if (self.dirty.count() == 0) {
            if (try self.planRebuildIfNeeded(alloc)) |planned| return planned;
            return try self.planElide(alloc);
        }
        // A rebuild would also omit unbound keys as missing vectors.
        if (self.dirty.count() == self.awaiting_bindings) return null;
        const loader = self.loader orelse return error.MissingVectorLoader;

        var work = std.ArrayListUnmanaged(replica_mod.Work).empty;
        defer {
            for (work.items) |w| if (w.vector) |v| alloc.free(v);
            work.deinit(alloc);
        }
        var has_displaced_binding = false;
        var it = self.dirty.iterator();
        while (it.next()) |e| {
            if (work.items.len >= self.opts.max_record_keys) break;
            const key = e.key_ptr.*;
            if (e.value_ptr.digest == awaiting_binding) continue;
            if (e.value_ptr.digest == delete_digest) {
                // Deletes of keys not indexed yet become `forget` ops; the
                // leader never settles pending work without a record.
                try work.append(alloc, .{ .key = key, .vector = null });
                continue;
            }
            const vector_id = self.bindings.get(key) orelse continue;
            const v = loader.load(loader.ctx, alloc, vector_id, key) catch |err| switch (err) {
                error.NotFound => continue,
                else => return err,
            };
            has_displaced_binding = has_displaced_binding or e.value_ptr.removed_before_replay;
            try work.append(alloc, .{ .key = key, .vector = v });
        }
        // Upserts whose stored vector is gone are skipped: their delete is
        // still on its way through derived replay.
        if (work.items.len == 0) return null;
        var ctx = KeyLoader{ .state = self, .loader = loader };
        var take = work.items.len;
        while (true) {
            // Planning leaves the replica unchanged, so a smaller retry is
            // safe. The first generation goes out of band (chunks) when it
            // exceeds the inline limit, so it never counts here.
            const planned = (try self.replica.planDetailed(alloc, work.items[0..take], ctx.keyLoader(), self.opts.replica.inline_generation_limit)) orelse return null;
            if (planned.record.len > self.opts.max_record_bytes and take > 1) {
                alloc.free(planned.record);
                if (planned.generation_bytes) |b| alloc.free(b);
                take = take / 2;
                continue;
            }
            if (planned.record.len > self.opts.max_record_bytes) {
                alloc.free(planned.record);
                if (planned.generation_bytes) |b| alloc.free(b);
                return error.LeannRecordTooLarge;
            }
            self.inflight = true;
            const blob: ?Planned.Blob = if (planned.generation_bytes) |b| .{ .generation = planned.generation, .digest = planned.digest, .bytes = b } else null;
            // A promoted replica may already have proposed a restoration
            // before derived replay unbinds the old vector. The earlier
            // removal can no longer acknowledge that subsequent deletion.
            var invalidated = false;
            if (has_displaced_binding) for (work.items[0..take]) |w| {
                const pending = self.dirty.getPtr(w.key).?;
                if (!pending.removed_before_replay) continue;
                pending.removed_before_replay = false;
                invalidated = true;
            };
            return .{ .record = planned.record, .blob = blob, .invalidated_removal = invalidated };
        }
    }

    /// Transient storage: once nothing else is pending, ask every replica to
    /// replace stored vectors the graph covers by stubs.
    fn planElide(self: *ReplicatedState, alloc: Allocator) !?Planned {
        if (!self.opts.transient or self.covered.count() == 0) return null;
        var entries = std.ArrayListUnmanaged(ElideEntry).empty;
        defer entries.deinit(alloc);
        var it = self.covered.iterator();
        while (it.next()) |e| {
            if (entries.items.len >= self.opts.max_record_keys) break;
            try entries.append(alloc, .{ .key = e.key_ptr.*, .digest = e.value_ptr.* });
        }
        const record = try encodeElideRecord(alloc, entries.items);
        self.inflight = true;
        return .{ .record = record };
    }

    pub fn needsPlan(self: *const ReplicatedState) bool {
        if (self.dirty.count() != 0) return self.dirty.count() > self.awaiting_bindings;
        return (self.opts.transient and self.covered.count() != 0) or self.needsRebuild();
    }

    /// A lagging owner can publish an old insert after another owner already
    /// settled the delete. Only the caught-up source can distinguish this
    /// case from a graph arriving ahead of local binding replay. Resolve at
    /// most one proposal's worth of probes, including negative results.
    /// A resize or removal between passes can change the bucket order.
    /// Wrapping visits every waiter once the pending set settles.
    pub fn resolveUnbound(self: *ReplicatedState, source: anytype) !void {
        if (self.awaiting_bindings == 0) return;
        var it = self.dirty.iterator();
        it.index = @min(self.binding_cursor, self.dirty.capacity());
        defer self.binding_cursor = it.index;
        for (0..@min(self.opts.max_record_keys, self.dirty.count())) |_| {
            const entry = it.next() orelse blk: {
                it = self.dirty.iterator();
                break :blk it.next() orelse break;
            };
            if (entry.value_ptr.digest != awaiting_binding) continue;
            const key = entry.key_ptr.*;
            if (self.bindings.contains(key) or !try source.absent(key)) continue;
            entry.value_ptr.digest = delete_digest;
            self.awaiting_bindings -= 1;
        }
    }

    fn needsRebuild(self: *const ReplicatedState) bool {
        const index = self.replica.index orelse return false;
        return index.deletedFraction() >= self.opts.rebuild_deleted_fraction or
            self.replica.version >= self.opts.checkpoint_records;
    }

    fn planRebuildIfNeeded(self: *ReplicatedState, alloc: Allocator) !?Planned {
        if (!self.needsRebuild()) return null;
        const planned = (if (self.opts.transient)
            self.replica.planRebuildFromCodes(alloc)
        else blk: {
            const loader = self.loader orelse return error.MissingVectorLoader;
            var ctx = KeyLoader{ .state = self, .loader = loader };
            break :blk self.replica.planRebuild(alloc, ctx.keyLoader());
        }) catch |err| switch (err) {
            // Nothing live to rebuild from; keep the current graph.
            error.NoLiveVectors => return null,
            else => return err,
        };
        self.inflight = true;
        const inlined = planned.bytes.len <= self.opts.replica.inline_generation_limit;
        if (inlined) {
            alloc.free(planned.bytes);
            return .{ .record = planned.record };
        }
        return .{ .record = planned.record, .blob = .{ .generation = planned.generation, .digest = planned.digest, .bytes = planned.bytes } };
    }

    /// Key -> stored vector, through the local binding.
    const KeyLoader = struct {
        state: *ReplicatedState,
        loader: VectorLoader,
        reembed_ns: ?*u64 = null,
        recovery: ?*@import("leann_recovery.zig").Session = null,

        fn keyLoader(self: *KeyLoader) replica_mod.VectorLoader {
            return .{ .bounds_current = if (self.state.dirty.count() != 0) boundsCurrent else null, .ctx = self, .load = load, .validate_digest = if (self.loader.validate_digest != null) validateDigest else null, .load_batch = if (self.loader.load_batch != null or self.loader.load_batch_timed != null or self.loader.load_batch_session != null) loadBatch else null };
        }

        fn validateDigest(raw: *anyopaque, alloc: Allocator, key: []const u8, digest: u64) anyerror!bool {
            const self: *KeyLoader = @ptrCast(@alignCast(raw));
            if (!self.state.bindings.contains(key)) return false;
            return self.loader.validate_digest.?(self.loader.ctx, alloc, key, digest);
        }

        fn boundsCurrent(raw: *anyopaque, key: []const u8) bool {
            const self: *const KeyLoader = @ptrCast(@alignCast(raw));
            return !self.state.dirty.contains(key);
        }

        fn loadBatch(raw: *anyopaque, alloc: Allocator, keys: []const []const u8, out: []f32, found: []bool) anyerror!void {
            const self: *KeyLoader = @ptrCast(@alignCast(raw));
            const ids = try alloc.alloc(u64, keys.len);
            defer alloc.free(ids);
            // Unbound keys (deleted locally, or deleted nodes' empty keys)
            // stay not found; the loader skips empty metadata.
            const metas = try alloc.alloc([]const u8, keys.len);
            defer alloc.free(metas);
            for (keys, ids, metas) |k, *id, *m| {
                const bound = if (k.len == 0) null else self.state.bindings.get(k);
                id.* = bound orelse 0;
                m.* = if (bound == null) "" else k;
            }
            var ignored_ns: u64 = 0;
            if (self.loader.load_batch_session) |load_session| {
                var fallback: @import("leann_recovery.zig").Session = .{};
                defer fallback.deinit();
                try load_session(self.loader.ctx, alloc, ids, metas, out, found, self.reembed_ns orelse &ignored_ns, self.recovery orelse &fallback);
            } else if (self.loader.load_batch_timed) |timed| {
                try timed(self.loader.ctx, alloc, ids, metas, out, found, self.reembed_ns orelse &ignored_ns);
            } else try self.loader.load_batch.?(self.loader.ctx, alloc, ids, metas, out, found);
        }

        fn load(raw: *anyopaque, alloc: Allocator, key: []const u8) anyerror![]f32 {
            const self: *KeyLoader = @ptrCast(@alignCast(raw));
            const vector_id = self.state.bindings.get(key) orelse return error.NotFound;
            return self.loader.load(self.loader.ctx, alloc, vector_id, key);
        }
    };

    // ---------------------------------------------------------------------
    // Committed records
    // ---------------------------------------------------------------------

    /// Advances past the record at `raft_index` without applying it (a
    /// record of another index incarnation).
    pub fn skipRecord(self: *ReplicatedState, raft_index: u64) void {
        if (raft_index > self.applied_raft_index) self.applied_raft_index = raft_index;
    }

    /// Applies the record committed at `raft_index`. Records at or below the
    /// last applied index are ignored, so replay after a crash is safe.
    /// Returns `error.GenerationUnavailable` (state unchanged) when a needed
    /// generation cannot be fetched yet.
    pub fn applyRecord(self: *ReplicatedState, record: []const u8, raft_index: u64) !replica_mod.Outcome {
        if (raft_index <= self.applied_raft_index) return .stale;
        if (isElideRecord(record)) {
            // The stubs were written in the Raft apply transaction; only the
            // pending set changes here.
            const entries = try decodeElideRecord(self.alloc, record);
            defer self.alloc.free(entries);
            for (entries) |e| if (self.covered.get(e.key)) |d| if (d == e.digest) self.clearCovered(e.key);
            self.applied_raft_index = raft_index;
            self.inflight = false;
            self.inflight_waits = 0;
            return .applied;
        }
        if (isChunkRecord(record)) {
            // Stored by the caller; consumed by a later install record. The
            // planner's in-flight rebuild continues.
            _ = try decodeChunkRecord(record);
            self.applied_raft_index = raft_index;
            return .applied;
        }
        self.last_fetch_floor = null;
        const outcome = try self.replica.applyObservingReplacements(record, self.fetcher, self);
        if (outcome == .applied) {
            const effects = try replica_mod.Replica.recordEffects(self.alloc, record);
            defer self.alloc.free(effects.effects);
            for (effects.effects) |e| {
                if (self.opts.transient) {
                    if (e.digest) |d| try self.markCovered(e.key, d) else self.clearCovered(e.key);
                }
                const local = self.dirty.getPtr(e.key) orelse {
                    if (!effects.full_state) {
                        if (!self.bindings.contains(e.key)) {
                            if (e.digest != null) try self.markDirty(e.key, awaiting_binding);
                        }
                    }
                    continue;
                };
                if (e.digest != null) local.removed_before_replay = false;
                // A graph rewrite emits a delete followed by an insert.
                // The intermediate delete cannot settle a local tombstone.
                const covered = if (e.digest) |d|
                    local.digest == d or local.digest == refresh_digest
                else
                    (local.digest == delete_digest or local.digest == awaiting_binding) and self.replica.liveDigest(e.key) == null;
                if (covered) self.clearDirty(e.key);
            }
            if (effects.full_state) {
                self.generation_floor = @min(raft_index, self.last_fetch_floor orelse raft_index);
                try self.reconcileAfterInstall();
                // Keep only pending stubs the new state still holds as is.
                var stale = std.ArrayListUnmanaged([]const u8).empty;
                defer stale.deinit(self.alloc);
                var cit = self.covered.iterator();
                while (cit.next()) |c| {
                    const live = self.replica.liveDigest(c.key_ptr.*);
                    if (live == null or live.? != c.value_ptr.*) try stale.append(self.alloc, c.key_ptr.*);
                }
                for (stale.items) |k| self.clearCovered(k);
            }
        }
        self.applied_raft_index = raft_index;
        self.inflight = false;
        self.inflight_waits = 0;
        return outcome;
    }

    /// A late owner can replace a vector which local replay has already
    /// bound. A clean binding identifies the prior digest as the local
    /// value. Preserve it until local replay or a matching commit catches up.
    pub fn displaced(self: *ReplicatedState, key: []const u8, previous: u64) !void {
        if (!self.bindings.contains(key) or self.dirty.contains(key)) return;
        try self.markDirty(key, previous);
        // The replica has applied every operation in this record by the
        // time it reports displacement, including any replacement insert.
        self.dirty.getPtr(key).?.removed_before_replay = self.replica.liveDigest(key) == null;
    }

    /// After an install replaced the state: pending keys the generation
    /// already holds (same digest) are done. Preserve explicit deletes
    /// and queue missing bound keys for refresh. A recovering owner can
    /// drain the whole generation before replaying any local bindings.
    fn reconcileAfterInstall(self: *ReplicatedState) !void {
        var done = std.ArrayListUnmanaged([]const u8).empty;
        defer done.deinit(self.alloc);
        var dit = self.dirty.iterator();
        while (dit.next()) |e| {
            const live = self.replica.liveDigest(e.key_ptr.*);
            if (live != null) e.value_ptr.removed_before_replay = false;
            const want = e.value_ptr.digest;
            const covered = if (want == delete_digest or want == awaiting_binding) live == null else live == want;
            if (covered) try done.append(self.alloc, e.key_ptr.*);
        }
        for (done.items) |k| self.clearDirty(k);
        var bit = self.bindings.keyIterator();
        while (bit.next()) |k| {
            if (self.dirty.contains(k.*) or self.replica.contains(k.*)) continue;
            try self.markDirty(k.*, refresh_digest);
        }
        var lit = self.replica.digest_of.keyIterator();
        while (lit.next()) |k| {
            if (self.dirty.contains(k.*) or self.bindings.contains(k.*)) continue;
            try self.markDirty(k.*, awaiting_binding);
        }
    }

    // ---------------------------------------------------------------------
    // Search
    // ---------------------------------------------------------------------

    /// Answers an HBC search request. Graph results are keys; they map to
    /// this replica's vector ids through the bindings (keys without a local
    /// binding, e.g. deleted locally ahead of the log, are skipped).
    pub fn search(self: *const ReplicatedState, alloc: Allocator, req: search_types.SearchRequest) !search_results.SearchResults {
        return self.searchWithStats(alloc, req, null);
    }

    pub fn searchWithStats(self: *const ReplicatedState, alloc: Allocator, req: search_types.SearchRequest, search_stats: ?*leann.SearchStats) !search_results.SearchResults {
        return self.searchWithWorkingAllocatorAndStats(alloc, alloc, req, search_stats);
    }

    pub fn searchWithWorkingAllocatorAndStats(self: *const ReplicatedState, result_alloc: Allocator, input_alloc: Allocator, req: search_types.SearchRequest, search_stats: ?*leann.SearchStats) !search_results.SearchResults {
        if (search_stats) |profile| profile.* = .{};
        var out = search_results.SearchResults.init(result_alloc, req.k);
        errdefer out.deinit();
        if (req.k == 0) return out;
        if (req.cancellation) |token| if (token.isCancelled()) return error.Cancelled;
        if (req.deadline_ns) |deadline| if (@import("antfly_platform").time.monotonicNs() >= deadline) return error.Timeout;
        const loader = self.loader orelse return error.MissingVectorLoader;
        const budget_ms = if (self.opts.transient) self.opts.reembed_budget_ms else 0;
        var gate = SearchGate.init(req, if (loader.load_batch_session != null) 0 else budget_ms);
        var recovery = @import("leann_recovery.zig").Session{ .cancellation = req.cancellation, .deadline_ns = req.deadline_ns, .budget_ns = @as(u64, budget_ms) * std.time.ns_per_ms };
        defer recovery.deinit();
        var pressure = @import("leann_recovery.zig").Session.WorkingAllocator.init(input_alloc, &recovery);
        const alloc = pressure.allocator();
        var ctx = KeyLoader{ .state = @constCast(self), .loader = loader, .reembed_ns = &gate.reembed_ns, .recovery = &recovery };
        var filter = try Filter.init(alloc, req);
        defer filter.deinit(alloc);
        const FilterContext = struct {
            state: *const ReplicatedState,
            filter: *const Filter,

            fn allows(raw: *const anyopaque, key: []const u8) !bool {
                const context: *const @This() = @ptrCast(@alignCast(raw));
                const id = context.state.bindings.get(key) orelse return false;
                return context.filter.allows(id, key);
            }

            fn order(raw: *const anyopaque, key: []const u8) u64 {
                const context: *const @This() = @ptrCast(@alignCast(raw));
                return context.state.bindings.get(key).?;
            }

            fn cancelled(raw: *const anyopaque) bool {
                const context: *const @This() = @ptrCast(@alignCast(raw));
                return context.filter.cancelled();
            }
        };
        const filter_ctx = FilterContext{ .state = self, .filter = &filter };
        const direct_mode = filter.directMode(self.opts.replica.config.dims, self.replica.liveCount(), self.opts.transient, self.opts.replica.config.quantizer == .rabitq);
        const direct = direct_mode != .graph;
        const keys: [][]const u8 = if (direct) try alloc.alloc([]const u8, filter.included_count.?) else &.{};
        defer if (direct) alloc.free(keys);
        var key_count: usize = 0;
        if (direct) {
            var ids = filter.ids.include.keyIterator();
            while (ids.next()) |id| {
                if (filter.ids.exclude.contains(id.*)) continue;
                const key = self.key_of.get(id.*) orelse continue;
                keys[key_count] = key;
                key_count += 1;
            }
        }

        var local_stats: leann.SearchStats = .{};
        const profile = search_stats orelse &local_stats;
        const hits = try self.replica.search(alloc, req.query, std.math.cast(u32, req.k) orelse std.math.maxInt(u32), .{
            .ef = self.opts.search_ef,
            .bound_scale = self.opts.bound_scale,
            .batch_size = self.opts.batch_size,
            .stats = profile,
            .gate = gate.recomputeGate(),
            .exhaustive = search_types.requiresExhaustiveCoverage(req),
            .score_quantized_source = self.opts.media_int8,
            .filter = if (filter.active()) .{
                .ctx = &filter_ctx,
                .allows = FilterContext.allows,
                .result_order = FilterContext.order,
                .cancelled = FilterContext.cancelled,
                .eligible_count = filter.eligibleCount(),
                .direct_verify_bounds = direct_mode == .bounds,
                .distance_over = req.distance_over,
                .distance_under = req.distance_under,
                .direct_keys = if (direct) keys[0..key_count] else null,
            } else null,
        }, ctx.keyLoader());
        defer alloc.free(hits);
        if (profile.budget_exhausted) return error.ReembedBudgetExceeded;
        for (hits) |hit| {
            const vector_id = self.bindings.get(hit.key) orelse continue;
            out.addResultWithOwnedMetadata(vector_id, hit.distance, 0, if (req.load_metadata) try result_alloc.dupe(u8, hit.key) else null);
        }
        if (filter.active()) out.candidate_coverage = profile.matches.candidateCoverage(out.getHits().len);
        out.sort();
        return out;
    }

    pub fn getMetadata(self: *const ReplicatedState, alloc: Allocator, vector_id: u64) !?[]u8 {
        const key = self.key_of.get(vector_id) orelse return null;
        return try alloc.dupe(u8, key);
    }

    // ---------------------------------------------------------------------
    // Persistence
    // ---------------------------------------------------------------------

    pub fn encode(self: *const ReplicatedState, alloc: Allocator) ![]u8 {
        var w: std.Io.Writer.Allocating = .init(alloc);
        defer w.deinit();
        try self.writeEncoded(alloc, &w.writer);
        return w.toOwnedSlice();
    }

    pub fn writeEncoded(self: *const ReplicatedState, alloc: Allocator, out: *std.Io.Writer) !void {
        var buffer: [4096]u8 = undefined;
        defer std.crypto.secureZero(u8, &buffer);
        var checked = out.hashed(@import("antfly_hash").Crc32.init(), &buffer);
        const wr = &checked.writer;
        try wr.writeAll(magic);
        try wr.writeInt(u32, format_version, .little);
        try writeReplaySeal(wr, self.replay_seal);
        try wr.writeInt(u64, self.applied_raft_index, .little);
        try wr.writeInt(u64, self.generation_floor, .little);
        try self.replica.writeFramedState(alloc, wr);
        try wr.writeInt(u32, self.bindings.count(), .little);
        var it = self.bindings.iterator();
        while (it.next()) |e| {
            try writeBytes(wr, e.key_ptr.*);
            try wr.writeInt(u64, e.value_ptr.*, .little);
        }
        try wr.writeInt(u32, self.dirty.count(), .little);
        var dit = self.dirty.iterator();
        while (dit.next()) |e| {
            try writeBytes(wr, e.key_ptr.*);
            try wr.writeInt(u64, e.value_ptr.digest, .little);
            try wr.writeByte(@intFromBool(e.value_ptr.removed_before_replay));
        }
        try wr.writeInt(u32, self.covered.count(), .little);
        var cit = self.covered.iterator();
        while (cit.next()) |e| {
            try writeBytes(wr, e.key_ptr.*);
            try wr.writeInt(u64, e.value_ptr.*, .little);
        }
        try wr.flush();
        try out.writeInt(u32, checked.hasher.final(), .little);
    }

    pub fn decode(alloc: Allocator, opts: Options, bytes: []const u8) !ReplicatedState {
        if (bytes.len < magic.len + 16) return error.InvalidLeannState;
        const body = bytes[0 .. bytes.len - 4];
        if (@import("antfly_hash").Crc32.hash(body) != std.mem.readInt(u32, bytes[bytes.len - 4 ..][0..4], .little)) return error.InvalidLeannState;
        var input: std.Io.Reader = .fixed(body);
        var r = leann.Frame{ .input = &input, .remaining = body.len };
        return readBody(alloc, opts, &r, .plaintext);
    }

    pub fn readBody(alloc: Allocator, opts: Options, r: *leann.Frame, comptime source: enum { plaintext, protected }) !ReplicatedState {
        r.expectMagic(magic) catch return error.InvalidLeannState;
        const version = r.takeInt(u32, .little) catch return error.InvalidLeannState;
        if (source == .protected and version != format_version) return error.InvalidLeannState;
        if (version == 0 or version > format_version) return error.InvalidLeannState;
        const seal = if (version >= 3) try readReplaySeal(r) else null;
        const applied = r.takeInt(u64, .little) catch return error.InvalidLeannState;
        const floor = r.takeInt(u64, .little) catch return error.InvalidLeannState;
        var self = ReplicatedState{
            .replay_seal = seal,
            .generation_floor = floor,
            .alloc = alloc,
            .opts = opts,
            .replica = try replica_mod.Replica.readFramedState(alloc, opts.replica, r),
            .applied_raft_index = applied,
        };
        errdefer self.deinit();
        const nb = r.takeInt(u32, .little) catch return error.InvalidLeannState;
        for (0..nb) |_| {
            const key = try r.readSized(alloc);
            errdefer alloc.free(key);
            const id = try r.takeInt(u64, .little);
            // The serialized maps contain each binding exactly once. Transfer
            // ownership directly instead of copying a temporary decoded key.
            if (self.bindings.contains(key) or self.key_of.contains(id)) return error.InvalidLeannState;
            try self.bindings.ensureUnusedCapacity(alloc, 1);
            try self.key_of.ensureUnusedCapacity(alloc, 1);
            self.bindings.putAssumeCapacity(key, id);
            self.key_of.putAssumeCapacity(id, key);
        }
        const nd = r.takeInt(u32, .little) catch return error.InvalidLeannState;
        for (0..nd) |_| {
            const key = try r.readSized(alloc);
            errdefer alloc.free(key);
            if (self.dirty.contains(key)) return error.InvalidLeannState;
            self.dirty_seq += 1;
            const digest = try r.takeInt(u64, .little);
            const removed = if (version >= 4) switch (try r.takeInt(u8, .little)) {
                0 => false,
                1 => true,
                else => return error.InvalidLeannState,
            } else false;
            if (removed and (applied == 0 or digest & 1 == 0 or !self.bindings.contains(key) or
                self.replica.liveDigest(key) != null)) return error.InvalidLeannState;
            try self.dirty.put(alloc, key, .{ .digest = digest, .seq = self.dirty_seq, .removed_before_replay = removed });
            if (digest == awaiting_binding) self.awaiting_bindings += 1;
        }
        if (version >= 2) {
            const nc = r.takeInt(u32, .little) catch return error.InvalidLeannState;
            for (0..nc) |_| {
                const key = try r.readSized(alloc);
                errdefer alloc.free(key);
                if (self.covered.contains(key)) return error.InvalidLeannState;
                try self.covered.put(alloc, key, try r.takeInt(u64, .little));
            }
        }
        if (r.remaining != 0) return error.InvalidLeannState;
        return self;
    }
};

fn writeBytes(wr: *std.Io.Writer, b: []const u8) !void {
    try wr.writeInt(u32, @intCast(b.len), .little);
    try wr.writeAll(b);
}

fn readBytes(r: *std.Io.Reader) ![]const u8 {
    const len = r.takeInt(u32, .little) catch return error.InvalidLeannState;
    return r.take(len) catch error.InvalidLeannState;
}

// -------------------------------------------------------------------------
// Tests
// -------------------------------------------------------------------------

const testing = std.testing;

/// Primary store stand-in: stored vectors by local vector id, which differ
/// per replica.
const TestPrimary = struct {
    vectors: std.AutoHashMapUnmanaged(u64, []f32) = .empty,
    alloc: Allocator,

    fn deinit(self: *TestPrimary) void {
        var it = self.vectors.valueIterator();
        while (it.next()) |v| self.alloc.free(v.*);
        self.vectors.deinit(self.alloc);
    }

    fn put(self: *TestPrimary, id: u64, v: []const f32) !void {
        const gop = try self.vectors.getOrPut(self.alloc, id);
        if (gop.found_existing) self.alloc.free(gop.value_ptr.*);
        gop.value_ptr.* = try self.alloc.dupe(f32, v);
    }

    fn loader(self: *TestPrimary) VectorLoader {
        return .{ .ctx = self, .load = load };
    }

    fn load(raw: *anyopaque, alloc: Allocator, vector_id: u64, _: []const u8) anyerror![]f32 {
        const self: *TestPrimary = @ptrCast(@alignCast(raw));
        const v = self.vectors.get(vector_id) orelse return error.NotFound;
        return try alloc.dupe(f32, v);
    }
};

const TestItem = struct { vector_id: u64, vector: []const f32, metadata: []const u8 };

test "leann replicated state: derived replay plus committed records converge" {
    const alloc = testing.allocator;
    const dims = 12;
    const opts = Options{ .replica = .{ .config = .{ .dims = dims, .metric = .cosine, .max_degree = 10 }, .build_threshold = 40 }, .max_record_keys = 25 };
    var leader = try ReplicatedState.init(alloc, opts);
    defer leader.deinit();
    var follower = try ReplicatedState.init(alloc, opts);
    defer follower.deinit();
    var leader_primary = TestPrimary{ .alloc = alloc };
    defer leader_primary.deinit();
    var follower_primary = TestPrimary{ .alloc = alloc };
    defer follower_primary.deinit();
    leader.loader = leader_primary.loader();
    follower.loader = follower_primary.loader();

    var prng = std.Random.DefaultPrng.init(71);
    const rand = prng.random();
    var keys: [120][16]u8 = undefined;
    var vecs: [120][dims]f32 = undefined;
    for (&vecs, 0..) |*v, i| for (v, 0..) |*x, j| {
        x.* = @as(f32, @floatFromInt((i % 5 + j) % 4)) + rand.floatNorm(f32) * 0.3;
    };

    var raft_index: u64 = 0;
    var log = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (log.items) |e| alloc.free(e);
        log.deinit(alloc);
    }
    var follower_applied: usize = 0;

    for (0..120) |i| {
        const key = try std.fmt.bufPrint(&keys[i], "doc:{d:0>4}", .{i});
        // Vector ids differ per replica.
        try leader_primary.put(i + 1, &vecs[i]);
        try follower_primary.put(1000 + i, &vecs[i]);
        try leader.noteWrites(&[_]TestItem{.{ .vector_id = i + 1, .vector = &vecs[i], .metadata = key }}, &.{});
        // The follower's derived replay runs ahead of the log here.
        try follower.noteWrites(&[_]TestItem{.{ .vector_id = 1000 + i, .vector = &vecs[i], .metadata = key }}, &.{});

        if (i % 10 == 9) {
            while (try leader.plan(alloc)) |planned_value| {
                var planned = planned_value;
                defer planned.deinit(alloc);
                raft_index += 1;
                try log.append(alloc, try alloc.dupe(u8, planned.record));
                _ = try leader.applyRecord(planned.record, raft_index);
            }
        }
    }
    // Overwrite one doc on both replicas after the leader planned but
    // before the follower applies: the follower must keep it dirty.
    var newer = vecs[5];
    newer[0] += 5;
    try follower_primary.put(1005, &newer);
    try follower.noteWrites(&[_]TestItem{.{ .vector_id = 1005, .vector = &newer, .metadata = keys[5][0..8] }}, &.{});

    while (follower_applied < log.items.len) : (follower_applied += 1) {
        _ = try follower.applyRecord(log.items[follower_applied], follower_applied + 1);
    }
    // Replaying the same records is a no-op.
    try testing.expectEqual(replica_mod.Outcome.stale, try follower.applyRecord(log.items[0], 1));

    const a = try leader.replica.encodeState(alloc);
    defer alloc.free(a);
    const b = try follower.replica.encodeState(alloc);
    defer alloc.free(b);
    try testing.expectEqualSlices(u8, a, b);
    try testing.expectEqual(@as(u64, 0), leader.stats().dirty);
    try testing.expectEqual(@as(u64, 1), follower.stats().dirty); // the newer doc:0005

    // Search maps keys to each replica's own vector ids.
    var res = try follower.search(alloc, .{ .query = &vecs[77], .k = 1 });
    defer res.deinit();
    try testing.expectEqual(@as(u64, 1077), res.items.items[0].vector_id);
    try testing.expectEqualStrings(keys[77][0..8], res.items.items[0].metadata.?);
    var res2 = try leader.search(alloc, .{ .query = &vecs[77], .k = 3, .exclude_ids = &.{78} });
    defer res2.deinit();
    for (res2.items.items) |item| try testing.expect(item.vector_id != 78);
    var filtered = try leader.search(alloc, .{ .query = &vecs[77], .k = 3, .filter_ids = &.{ 78, 79, 80, 80 }, .exclude_ids = &.{ 78, 78 } });
    defer filtered.deinit();
    try testing.expectEqual(@as(usize, 2), filtered.items.items.len);
    for (filtered.items.items) |item| try testing.expect(item.vector_id == 79 or item.vector_id == 80);

    // A locally removed binding must not consume a graph result slot while
    // its replicated delete is still pending.
    try follower.noteWrites(&[_]TestItem{}, &.{1077});
    var after_unbind = try follower.search(alloc, .{ .query = &vecs[77], .k = 3 });
    defer after_unbind.deinit();
    try testing.expectEqual(@as(usize, 3), after_unbind.items.items.len);
    for (after_unbind.items.items) |item| try testing.expect(item.vector_id != 1077);

    // Deletes replicate too; persistence round-trips.
    try leader.noteWrites(&[_]TestItem{}, &.{ 10, 11 });
    var planned = (try leader.plan(alloc)).?;
    defer planned.deinit(alloc);
    raft_index += 1;
    _ = try leader.applyRecord(planned.record, raft_index);
    try testing.expectEqual(@as(u64, 118), leader.stats().live);
    const saved = try leader.encode(alloc);
    defer alloc.free(saved);
    var restored = try ReplicatedState.decode(alloc, opts, saved);
    defer restored.deinit();
    const saved2 = try restored.encode(alloc);
    defer alloc.free(saved2);
    try testing.expectEqual(leader.stats().live, restored.stats().live);
    try testing.expectEqual(raft_index, restored.applied_raft_index);
}

test "leann replicated state: a lost proposal is re-planned by the next leader" {
    const alloc = testing.allocator;
    const dims = 8;
    const opts = Options{ .replica = .{ .config = .{ .dims = dims, .max_degree = 8 }, .build_threshold = 10 } };
    var a = try ReplicatedState.init(alloc, opts);
    defer a.deinit();
    var b = try ReplicatedState.init(alloc, opts);
    defer b.deinit();
    var primary = TestPrimary{ .alloc = alloc };
    defer primary.deinit();
    a.loader = primary.loader();
    b.loader = primary.loader();
    var keys: [6][8]u8 = undefined;
    for (0..6) |i| {
        var v: [dims]f32 = @splat(@floatFromInt(i));
        v[0] += 1;
        try primary.put(i, &v);
        const key = try std.fmt.bufPrint(&keys[i], "k{d}", .{i});
        try a.noteWrites(&[_]TestItem{.{ .vector_id = i, .vector = &v, .metadata = key }}, &.{});
        try b.noteWrites(&[_]TestItem{.{ .vector_id = i, .vector = &v, .metadata = key }}, &.{});
    }
    // Leader a plans, but its proposal is never committed (it lost leadership).
    var lost = (try a.plan(alloc)).?;
    lost.deinit(alloc);
    try testing.expect(a.inflight);
    // New leader b plans the same keys and commits; both apply.
    var p = (try b.plan(alloc)).?;
    defer p.deinit(alloc);
    try testing.expectEqual(replica_mod.Outcome.applied, try b.applyRecord(p.record, 1));
    try testing.expectEqual(replica_mod.Outcome.applied, try a.applyRecord(p.record, 1));
    try testing.expect(!a.inflight);
    try testing.expectEqual(@as(u64, 0), a.stats().dirty);
    try testing.expectEqual(@as(u64, 6), a.stats().live);
}

test "leann replicated state: generation chunks round-trip" {
    const alloc = testing.allocator;
    const bytes = try alloc.alloc(u8, chunk_bytes * 2 + 17);
    defer alloc.free(bytes);
    for (bytes, 0..) |*b, i| b.* = @truncate(i *% 31);
    const records = try encodeChunkRecords(alloc, .{ .generation = 3, .digest = 99, .bytes = bytes });
    defer {
        for (records) |r| alloc.free(r);
        alloc.free(records);
    }
    try testing.expectEqual(@as(usize, 3), records.len);
    var joined = std.ArrayListUnmanaged(u8).empty;
    defer joined.deinit(alloc);
    for (records, 0..) |r, i| {
        try testing.expect(isChunkRecord(r));
        const c = try decodeChunkRecord(r);
        try testing.expectEqual(@as(u32, @intCast(i)), c.seq);
        try testing.expectEqual(@as(u32, 3), c.total);
        try joined.appendSlice(alloc, c.data);
    }
    try testing.expectEqualSlices(u8, bytes, joined.items);
    const bad = try alloc.dupe(u8, records[1]);
    defer alloc.free(bad);
    bad[30] ^= 1;
    try testing.expectError(error.InvalidRecord, decodeChunkRecord(bad));
}

test "leann replicated state: a new replica catches up from the latest generation" {
    const alloc = testing.allocator;
    const dims = 8;
    const opts = Options{ .replica = .{ .config = .{ .dims = dims, .max_degree = 8 }, .build_threshold = 20 }, .checkpoint_records = 3 };
    var leader = try ReplicatedState.init(alloc, opts);
    defer leader.deinit();
    var primary = TestPrimary{ .alloc = alloc };
    defer primary.deinit();
    leader.loader = primary.loader();
    var log = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (log.items) |e| alloc.free(e);
        log.deinit(alloc);
    }
    var keys: [80][8]u8 = undefined;
    var prng = std.Random.DefaultPrng.init(5);
    var install_index: ?usize = null;
    for (0..80) |i| {
        var v: [dims]f32 = undefined;
        for (&v, 0..) |*x, j| x.* = @as(f32, @floatFromInt((i + j) % 3)) + prng.random().floatNorm(f32) * 0.3;
        try primary.put(i, &v);
        const key = try std.fmt.bufPrint(&keys[i], "k{d:0>3}", .{i});
        try leader.noteWrites(&[_]TestItem{.{ .vector_id = i, .vector = &v, .metadata = key }}, &.{});
        if (i % 8 == 7) while (try leader.plan(alloc)) |planned_value| {
            var planned = planned_value;
            defer planned.deinit(alloc);
            try testing.expect(planned.blob == null);
            try log.append(alloc, try alloc.dupe(u8, planned.record));
            _ = try leader.applyRecord(planned.record, log.items.len);
            if (leader.generation_floor == log.items.len) install_index = log.items.len;
        };
    }
    // Checkpoints were planned; the floor points at the latest install.
    try testing.expect(install_index != null);
    try testing.expect(leader.replica.generation >= 2);

    // A new replica sees only the log from the floor on (older records were
    // pruned), with its own vector ids from its own derived replay.
    var fresh = try ReplicatedState.init(alloc, opts);
    defer fresh.deinit();
    var fresh_primary = TestPrimary{ .alloc = alloc };
    defer fresh_primary.deinit();
    fresh.loader = fresh_primary.loader();
    for (0..80) |i| {
        const v = primary.vectors.get(i).?;
        try fresh_primary.put(500 + i, v);
        try fresh.noteWrites(&[_]TestItem{.{ .vector_id = 500 + i, .vector = v, .metadata = keys[i][0..4] }}, &.{});
    }
    for (log.items[leader.generation_floor - 1 ..], leader.generation_floor..) |rec, raft| _ = try fresh.applyRecord(rec, raft);

    const a = try leader.replica.encodeState(alloc);
    defer alloc.free(a);
    const b = try fresh.replica.encodeState(alloc);
    defer alloc.free(b);
    try testing.expectEqualSlices(u8, a, b);
    // Everything indexed matches what the new replica saw: nothing pending.
    try testing.expectEqual(@as(u64, 0), fresh.stats().dirty);
}

test "leann replicated range drop releases keys on allocation failure" {
    const Case = struct {
        fn keep(_: *const u8, _: []const u8) bool {
            return false;
        }
        fn run(alloc: Allocator) !void {
            var state = try ReplicatedState.init(alloc, .{ .replica = .{ .config = .{ .dims = 8, .max_degree = 8 } } });
            defer state.deinit();
            try state.noteElided("doc:one", 1, 100);
            try state.noteElided("doc:two", 2, 200);
            const dummy: u8 = 0;
            _ = try state.dropKeysWhere(&dummy, keep);
        }
    };
    try testing.checkAllAllocationFailures(testing.allocator, Case.run, .{});
}

test "leann replicated state: a new replica bootstraps from the first build's record" {
    const alloc = testing.allocator;
    const dims = 8;
    const opts = Options{ .replica = .{ .config = .{ .dims = dims, .max_degree = 8 }, .build_threshold = 20 } };
    var leader = try ReplicatedState.init(alloc, opts);
    defer leader.deinit();
    var primary = TestPrimary{ .alloc = alloc };
    defer primary.deinit();
    leader.loader = primary.loader();
    var log = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (log.items) |e| alloc.free(e);
        log.deinit(alloc);
    }
    var keys: [30][8]u8 = undefined;
    var prng = std.Random.DefaultPrng.init(9);
    // Records of 8 buffered writes each: the third crosses the build
    // threshold, so its buffer ops share a record with the first install.
    for (0..30) |i| {
        var v: [dims]f32 = undefined;
        for (&v, 0..) |*x, j| x.* = @as(f32, @floatFromInt((i + j) % 3)) + prng.random().floatNorm(f32) * 0.3;
        try primary.put(i, &v);
        const key = try std.fmt.bufPrint(&keys[i], "k{d:0>3}", .{i});
        try leader.noteWrites(&[_]TestItem{.{ .vector_id = i, .vector = &v, .metadata = key }}, &.{});
        if (i % 8 == 7 or i == 29) while (try leader.plan(alloc)) |planned_value| {
            var planned = planned_value;
            defer planned.deinit(alloc);
            try log.append(alloc, try alloc.dupe(u8, planned.record));
            _ = try leader.applyRecord(planned.record, log.items.len);
        };
    }
    try testing.expectEqual(@as(u64, 1), leader.replica.generation);
    // The floor is the mixed record, not an install-only one.
    try testing.expectEqual(@as(u64, 3), leader.generation_floor);

    var fresh = try ReplicatedState.init(alloc, opts);
    defer fresh.deinit();
    var fresh_primary = TestPrimary{ .alloc = alloc };
    defer fresh_primary.deinit();
    fresh.loader = fresh_primary.loader();
    for (0..30) |i| {
        const v = primary.vectors.get(i).?;
        try fresh_primary.put(700 + i, v);
        try fresh.noteWrites(&[_]TestItem{.{ .vector_id = 700 + i, .vector = v, .metadata = keys[i][0..4] }}, &.{});
    }
    for (log.items[leader.generation_floor - 1 ..], leader.generation_floor..) |rec, raft| {
        try testing.expectEqual(replica_mod.Outcome.applied, try fresh.applyRecord(rec, raft));
    }
    const a = try leader.replica.encodeState(alloc);
    defer alloc.free(a);
    const b = try fresh.replica.encodeState(alloc);
    defer alloc.free(b);
    try testing.expectEqualSlices(u8, a, b);
    try testing.expectEqual(@as(u64, 0), fresh.stats().dirty);
}

test "leann replicated state: a recovering owner never deletes a 256 plus 44 baseline before binding replay" {
    const alloc = testing.allocator;
    const opts = Options{ .replica = .{ .config = .{ .dims = 8, .max_degree = 8 } } };
    var primary = TestPrimary{ .alloc = alloc };
    defer primary.deinit();
    var leader = try ReplicatedState.init(alloc, opts);
    defer leader.deinit();
    leader.loader = primary.loader();
    var receiver = try ReplicatedState.init(alloc, opts);
    defer receiver.deinit();
    receiver.loader = primary.loader();
    var prng = std.Random.DefaultPrng.init(73);
    var keys: [300][4]u8 = undefined;
    for (&keys, 0..) |*buf, i| {
        const key = try std.fmt.bufPrint(buf, "k{d:0>3}", .{i});
        var vector: [8]f32 = undefined;
        for (&vector) |*x| x.* = prng.random().floatNorm(f32);
        try primary.put(i, &vector);
        try leader.noteWrites(&[_]TestItem{.{ .vector_id = i, .vector = &vector, .metadata = key }}, &.{});
        if (i != 255 and i != 299) continue;
        var proposal = (try leader.plan(alloc)).?;
        defer proposal.deinit(alloc);
        const position: u64 = if (i == 255) 1 else 2;
        try testing.expectEqual(replica_mod.Outcome.applied, try leader.applyRecord(proposal.record, position));
        try testing.expectEqual(replica_mod.Outcome.applied, try receiver.applyRecord(proposal.record, position));
        try testing.expectEqual(@as(u64, i + 1), receiver.stats().live);
        try testing.expect(!receiver.needsPlan());
        try testing.expect(try receiver.plan(alloc) == null);
    }
    try testing.expectEqual(@as(u64, 1), receiver.replica.generation);
    const saved = try receiver.encode(alloc);
    defer alloc.free(saved);
    var reopened = try ReplicatedState.decode(alloc, opts, saved);
    defer reopened.deinit();
    reopened.loader = primary.loader();
    // Force ordinary checkpoint pressure while part of the graph is
    // unbound. Rebuilding from just the first page would lose the tail.
    reopened.opts.checkpoint_records = 1;
    const target = reopened.coverageTarget();
    try testing.expect(!reopened.covers(target));
    try testing.expectEqual(@as(usize, 300), reopened.awaiting_bindings);
    for (&keys, 0..) |*key, i| {
        const vector = primary.vectors.get(i).?;
        try primary.put(1000 + i, vector);
        try reopened.noteWrites(&[_]TestItem{.{ .vector_id = 1000 + i, .vector = vector, .metadata = key }}, &.{});
        if (i == 255) {
            try testing.expectEqual(@as(u64, 44), reopened.stats().dirty);
            try testing.expect(!reopened.covers(target));
            try testing.expect(!reopened.needsPlan());
            try testing.expect(try reopened.plan(alloc) == null);
        }
    }
    try testing.expect(reopened.covers(target));
    try testing.expectEqual(@as(u64, 0), reopened.stats().dirty);
    try testing.expectEqual(@as(u64, 300), reopened.stats().live);
    try testing.expect(reopened.needsPlan());
    reopened.opts.checkpoint_records = opts.checkpoint_records;
    try testing.expect(try reopened.plan(alloc) == null);
    const before = try leader.replica.encodeState(alloc);
    defer alloc.free(before);
    const after = try reopened.replica.encodeState(alloc);
    defer alloc.free(after);
    try testing.expectEqualSlices(u8, before, after);
}

test "leann replicated state: a recovering owner still plans tombstones range drops and changed vectors" {
    const alloc = testing.allocator;
    const opts = Options{ .replica = .{ .config = .{ .dims = 8, .max_degree = 8 }, .build_threshold = 20 } };
    var primary = TestPrimary{ .alloc = alloc };
    defer primary.deinit();
    var leader = try ReplicatedState.init(alloc, opts);
    defer leader.deinit();
    leader.loader = primary.loader();
    var receiver = try ReplicatedState.init(alloc, opts);
    defer receiver.deinit();
    receiver.loader = primary.loader();
    var prng = std.Random.DefaultPrng.init(55);
    for (0..20) |i| {
        var buf: [4]u8 = undefined;
        const key = try std.fmt.bufPrint(&buf, "k{d:0>3}", .{i});
        var vector: [8]f32 = undefined;
        for (&vector) |*x| x.* = prng.random().floatNorm(f32);
        try primary.put(i, &vector);
        const items = [_]TestItem{.{ .vector_id = i, .vector = &vector, .metadata = key }};
        try leader.noteWrites(&items, &.{});
        if (i == 0) try receiver.noteWrites(&items, &.{});
    }
    try receiver.noteWrites(&[_]TestItem{}, &.{0});
    var install = (try leader.plan(alloc)).?;
    defer install.deinit(alloc);
    try testing.expectEqual(replica_mod.Outcome.applied, try leader.applyRecord(install.record, 1));
    try testing.expectEqual(replica_mod.Outcome.applied, try receiver.applyRecord(install.record, 1));
    // A rewrite from the previous owner includes an intermediate delete.
    // Only a committed absence can discharge the receiver's tombstone.
    const newer: [8]f32 = @splat(1);
    try primary.put(0, &newer);
    try leader.noteWrites(&[_]TestItem{.{ .vector_id = 0, .vector = &newer, .metadata = "k000" }}, &.{});
    var rewrite = (try leader.plan(alloc)).?;
    defer rewrite.deinit(alloc);
    try testing.expectEqual(replica_mod.Outcome.applied, try receiver.applyRecord(rewrite.record, 2));
    const Range = struct {
        fn keep(end: []const u8, key: []const u8) bool {
            return std.mem.lessThan(u8, key, end);
        }
    };
    try testing.expectEqual(@as(usize, 1), try receiver.dropKeysWhere(@as([]const u8, "k019"), Range.keep));
    try primary.put(101, &newer);
    try receiver.noteWrites(&[_]TestItem{.{ .vector_id = 101, .vector = &newer, .metadata = "k001" }}, &.{});
    try testing.expect(receiver.needsPlan());
    var update = (try receiver.plan(alloc)).?;
    defer update.deinit(alloc);
    try testing.expectEqual(replica_mod.Outcome.applied, try receiver.applyRecord(update.record, 3));
    try testing.expect(!receiver.replica.contains("k000"));
    try testing.expect(!receiver.replica.contains("k019"));
    try testing.expectEqual(replica_mod.vectorDigest(&newer), receiver.replica.liveDigest("k001").?);
    try testing.expectEqual(@as(u64, 18), receiver.stats().live);
    try testing.expectEqual(@as(u64, 17), receiver.stats().dirty);
    try testing.expect(!receiver.needsPlan());
}

test "leann replicated state: vector id reassignment fences the displaced key across restart" {
    const alloc = testing.allocator;
    const opts = Options{ .replica = .{ .config = .{ .dims = 4, .max_degree = 8 }, .build_threshold = 20 } };
    for ([_]bool{ false, true }) |already_bound| {
        var primary = TestPrimary{ .alloc = alloc };
        defer primary.deinit();
        var state = try ReplicatedState.init(alloc, opts);
        defer state.deinit();
        state.loader = primary.loader();
        const old = [_]f32{ 1, 0, 0, 0 };
        const next = [_]f32{ 0, 1, 0, 0 };
        try primary.put(1, &old);
        try state.noteWrites(&[_]TestItem{.{ .vector_id = 1, .vector = &old, .metadata = "old" }}, &.{});
        if (already_bound) {
            try primary.put(2, &next);
            try state.noteWrites(&[_]TestItem{.{ .vector_id = 2, .vector = &next, .metadata = "next" }}, &.{});
        }
        var initial = (try state.plan(alloc)).?;
        defer initial.deinit(alloc);
        try testing.expectEqual(replica_mod.Outcome.applied, try state.applyRecord(initial.record, 1));
        try primary.put(1, &next);
        try state.noteWrites(&[_]TestItem{.{ .vector_id = 1, .vector = &next, .metadata = "next" }}, &.{});
        try testing.expect(!state.covers(state.coverageTarget()));
        const saved = try state.encode(alloc);
        defer alloc.free(saved);
        var reopened = try ReplicatedState.decode(alloc, opts, saved);
        defer reopened.deinit();
        reopened.loader = primary.loader();
        try testing.expectEqualStrings("next", reopened.key_of.get(1).?);
        try testing.expect(!reopened.key_of.contains(2));
        try testing.expect(!reopened.bindings.contains("old"));
        const fence = reopened.coverageTarget();
        try testing.expect(!reopened.covers(fence));
        var changes = (try reopened.plan(alloc)).?;
        defer changes.deinit(alloc);
        try testing.expectEqual(replica_mod.Outcome.applied, try reopened.applyRecord(changes.record, 2));
        try testing.expect(reopened.covers(fence));
        try testing.expect(!reopened.replica.contains("old"));
        try testing.expectEqual(replica_mod.vectorDigest(&next), reopened.replica.liveDigest("next").?);
        try testing.expectEqual(@as(u64, 1), reopened.stats().live);
    }
}

test "leann replicated state: a committed removal can precede the returning voter binding replay" {
    const alloc = testing.allocator;
    const opts = Options{ .replica = .{ .config = .{ .dims = 4, .max_degree = 8 }, .build_threshold = 20 } };
    var primary = TestPrimary{ .alloc = alloc };
    defer primary.deinit();
    var owner = try ReplicatedState.init(alloc, opts);
    defer owner.deinit();
    var follower = try ReplicatedState.init(alloc, opts);
    defer follower.deinit();
    owner.loader = primary.loader();
    follower.loader = primary.loader();
    const vector = [_]f32{ 1, 0, 0, 0 };
    try primary.put(17, &vector);
    const first = [_]TestItem{.{ .metadata = "old", .vector_id = 17, .vector = &vector }};
    for ([_]*ReplicatedState{ &owner, &follower }) |state| try state.noteWrites(&first, &.{});
    var initial = (try owner.plan(alloc)).?;
    defer initial.deinit(alloc);
    for ([_]*ReplicatedState{ &owner, &follower }) |state|
        try testing.expectEqual(replica_mod.Outcome.applied, try state.applyRecord(initial.record, 1));

    // A lagging voter replays the committed replacement before the local
    // vector worker observes the removal. The worker can reuse its old ID.
    try primary.put(18, &vector);
    try owner.noteWrites(&[_]TestItem{.{ .metadata = "new", .vector_id = 18, .vector = &vector }}, &.{17});
    var change = (try owner.plan(alloc)).?;
    defer change.deinit(alloc);
    for ([_]*ReplicatedState{ &owner, &follower }) |state|
        try testing.expectEqual(replica_mod.Outcome.applied, try state.applyRecord(change.record, 2));
    try testing.expect(!owner.needsPlan());
    try testing.expect(!follower.covers(follower.coverageTarget()));
    const image = try follower.encode(alloc);
    defer alloc.free(image);
    var reopened = try ReplicatedState.decode(alloc, opts, image);
    defer reopened.deinit();
    const replacement = [_]TestItem{.{ .metadata = "new", .vector_id = 17, .vector = &vector }};
    for ([_]*ReplicatedState{ &follower, &reopened }) |state| {
        const fence = state.coverageTarget();
        try testing.expect(!state.covers(fence));
        // A replacement can carry a deletion or just reuse a local ID.
        const deletes: []const u64 = if (state == &follower) &.{17} else &.{};
        try state.noteWrites(&replacement, deletes);
        try testing.expect(state.covers(fence));
        try testing.expect(state.covers(state.coverageTarget()));
        try testing.expect(!state.needsPlan());
        try testing.expectEqualStrings("new", state.key_of.get(17).?);
        try testing.expect(!state.replica.contains("old"));
        try testing.expect(state.replica.contains("new"));
    }

    // Replaying another write of the same bytes crosses the old removal.
    // An unrelated key that never entered the graph also needs a forget.
    var rewritten = try ReplicatedState.decode(alloc, opts, image);
    defer rewritten.deinit();
    try rewritten.noteWrites(&first, &.{});
    try rewritten.noteWrites(&[_]TestItem{.{ .metadata = "other", .vector_id = 99, .vector = &vector }}, &.{17});
    try rewritten.noteWrites(&[_]TestItem{}, &.{99});
    try testing.expectEqual(delete_digest, rewritten.dirty.get("old").?.digest);
    try testing.expectEqual(delete_digest, rewritten.dirty.get("other").?.digest);

    // The returning voter may have become owner and planned a restoration
    // before replay catches up. Its late insert must remain fenced.
    var promoted = try ReplicatedState.decode(alloc, opts, image);
    defer promoted.deinit();
    promoted.loader = primary.loader();
    var late = (try promoted.plan(alloc)).?;
    defer late.deinit(alloc);
    try testing.expect(late.invalidated_removal);
    try promoted.noteWrites(&replacement, &.{17});
    const fence = promoted.coverageTarget();
    try testing.expect(!promoted.covers(fence));
    try testing.expectEqual(replica_mod.Outcome.applied, try promoted.applyRecord(late.record, 3));
    try testing.expect(!promoted.covers(fence));
    var repair = (try promoted.plan(alloc)).?;
    defer repair.deinit(alloc);
    try testing.expectEqual(replica_mod.Outcome.applied, try promoted.applyRecord(repair.record, 4));
    try testing.expect(promoted.covers(fence));
    try testing.expect(!promoted.replica.contains("old"));
}

test "leann replicated state: a late insert after forget needs independent proof of absence" {
    const alloc = testing.allocator;
    const opts = Options{ .replica = .{ .config = .{ .dims = 4, .max_degree = 8 }, .build_threshold = 20 } };
    var primary = TestPrimary{ .alloc = alloc };
    defer primary.deinit();
    var a = try ReplicatedState.init(alloc, opts);
    defer a.deinit();
    var b = try ReplicatedState.init(alloc, opts);
    defer b.deinit();
    a.loader = primary.loader();
    b.loader = primary.loader();
    const vector = [_]f32{ 1, 0, 0, 0 };
    try primary.put(17, &vector);
    const row = [_]TestItem{.{ .metadata = "key", .vector_id = 17, .vector = &vector }};
    try a.noteWrites(&row, &.{});
    try b.noteWrites(&row, &.{});
    try a.noteWrites(&[_]TestItem{}, &.{17});
    var forget = (try a.plan(alloc)).?;
    defer forget.deinit(alloc);
    for ([_]*ReplicatedState{ &a, &b }) |state| _ = try state.applyRecord(forget.record, 1);
    try testing.expectEqual(@as(u64, 0), a.stats().dirty);
    var late = (try b.plan(alloc)).?;
    defer late.deinit(alloc);
    for ([_]*ReplicatedState{ &a, &b }) |state| _ = try state.applyRecord(late.record, 2);
    const fence = a.coverageTarget();
    const Source = enum {
        present,
        missing,
        unavailable,
        pub fn absent(self: @This(), key: []const u8) !bool {
            try testing.expectEqualStrings("key", key);
            if (self == .unavailable) return error.ReadUnavailable;
            return self == .missing;
        }
    };
    try testing.expectError(error.ReadUnavailable, a.resolveUnbound(Source.unavailable));
    try a.resolveUnbound(Source.present);
    try testing.expect(try a.plan(alloc) == null);
    try testing.expect(!a.covers(fence));
    try a.resolveUnbound(Source.missing);
    try testing.expect(!a.covers(fence));
    var remove = (try a.plan(alloc)).?;
    defer remove.deinit(alloc);
    for ([_]*ReplicatedState{ &a, &b }) |state| _ = try state.applyRecord(remove.record, 3);
    try testing.expect(a.covers(fence));
    try testing.expect(!a.replica.contains("key"));
    // On B the same delete raced an already bound value. Its own
    // source decides whether that value must be restored.
    try testing.expect(!b.covers(b.coverageTarget()));
    var restore = (try b.plan(alloc)).?;
    defer restore.deinit(alloc);
    _ = try b.applyRecord(restore.record, 4);
    try testing.expect(b.covers(b.coverageTarget()));
    try testing.expect(b.replica.contains("key"));
}

test "leann replicated state: unbound probes visit at most one page and reach the last key" {
    const alloc = testing.allocator;
    const opts = Options{ .replica = .{ .config = .{ .dims = 4, .max_degree = 8 } }, .max_record_keys = 2 };
    var state = try ReplicatedState.init(alloc, opts);
    defer state.deinit();
    for ([_][]const u8{ "a", "b", "c", "d", "e" }) |key| try state.markDirty(key, awaiting_binding);
    const fence = state.coverageTarget();
    var keys = state.dirty.keyIterator();
    var probe = struct {
        missing: []const u8 = "",
        calls: usize = 0,
        pub fn absent(self: *@This(), key: []const u8) !bool {
            self.calls += 1;
            return std.mem.eql(u8, key, self.missing);
        }
    }{};
    while (keys.next()) |key| probe.missing = key.*;
    for (0..3) |i| {
        probe.calls = 0;
        try state.resolveUnbound(&probe);
        try testing.expect(probe.calls <= 2);
        try testing.expectEqual(@as(usize, if (i < 2) 5 else 4), state.awaiting_bindings);
    }
    try testing.expectEqual(delete_digest, state.dirty.get(probe.missing).?.digest);
    try testing.expect(!state.covers(fence));
}

test "leann replicated state: repeated elided replay cannot settle a delayed delete" {
    const alloc = testing.allocator;
    var primary = TestPrimary{ .alloc = alloc };
    defer primary.deinit();
    var state = try ReplicatedState.init(alloc, .{ .replica = .{ .config = .{ .dims = 4, .max_degree = 8, .quantizer = .rabitq } }, .transient = true });
    defer state.deinit();
    state.loader = primary.loader();
    const vector = [_]f32{ 1, 0, 0, 0 };
    try primary.put(1, &vector);
    try state.noteWrites(&[_]TestItem{.{ .metadata = "doc", .vector_id = 1, .vector = &vector }}, &.{});
    var add = (try state.plan(alloc)).?;
    defer add.deinit(alloc);
    _ = try state.applyRecord(add.record, 1);
    try state.noteWrites(&[_]TestItem{}, &.{1});
    var remove = (try state.plan(alloc)).?;
    defer remove.deinit(alloc);
    const target = state.coverageTarget();
    for (0..3) |_| {
        try state.noteElided("doc", 1, replica_mod.vectorDigest(&vector));
        try testing.expect(!state.covers(target));
    }
    _ = try state.applyRecord(remove.record, 2);
    try testing.expect(!state.covers(target));
    var replay = (try state.plan(alloc)).?;
    defer replay.deinit(alloc);
    _ = try state.applyRecord(replay.record, 3);
    try testing.expect(state.covers(target));
    try testing.expectEqual(replica_mod.vectorDigest(&vector), state.replica.liveDigest("doc").?);
}

test "leann replicated state: late owner rewrite preserves a bound receiver value" {
    const alloc = testing.allocator;
    const opts = Options{ .replica = .{ .config = .{ .dims = 4, .max_degree = 8 } } };
    var delayed = try ReplicatedState.init(alloc, opts);
    defer delayed.deinit();
    var receiver = try ReplicatedState.init(alloc, opts);
    defer receiver.deinit();
    var primary = TestPrimary{ .alloc = alloc };
    defer primary.deinit();
    delayed.loader = primary.loader();
    receiver.loader = primary.loader();
    const a = [_]f32{ 1, 0, 0, 0 };
    const b = [_]f32{ 0, 1, 0, 0 };
    try primary.put(1, &a);
    try primary.put(2, &b);
    const first = [_]TestItem{.{ .metadata = "doc", .vector_id = 1, .vector = &a }};
    try delayed.noteWrites(&first, &.{});
    var initial = (try delayed.plan(alloc)).?;
    defer initial.deinit(alloc);
    for ([_]*ReplicatedState{ &delayed, &receiver }) |s| _ = try s.applyRecord(initial.record, 1);
    try receiver.noteWrites(&first, &.{});
    try testing.expect(receiver.covers(receiver.coverageTarget()));
    try delayed.noteWrites(&[_]TestItem{.{ .metadata = "doc", .vector_id = 2, .vector = &b }}, &.{});
    var stale = (try delayed.plan(alloc)).?;
    defer stale.deinit(alloc);
    _ = try receiver.applyRecord(stale.record, 2);
    const fence = receiver.coverageTarget();
    try testing.expect(!receiver.covers(fence));
    var repair = (try receiver.plan(alloc)).?;
    defer repair.deinit(alloc);
    _ = try receiver.applyRecord(repair.record, 3);
    try testing.expect(receiver.covers(fence));
    try testing.expectEqual(replica_mod.vectorDigest(&a), receiver.replica.liveDigest("doc").?);
    try testing.expect(try receiver.plan(alloc) == null);
}

test "leann replicated state: replaying stubs after a recovery install keeps live keys" {
    const alloc = testing.allocator;
    const dims = 8;
    const opts = Options{ .replica = .{ .config = .{ .dims = dims, .max_degree = 8, .quantizer = .rabitq }, .build_threshold = 20 }, .transient = true };
    var leader = try ReplicatedState.init(alloc, opts);
    defer leader.deinit();
    var primary = TestPrimary{ .alloc = alloc };
    defer primary.deinit();
    leader.loader = primary.loader();
    var log = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (log.items) |e| alloc.free(e);
        log.deinit(alloc);
    }
    var keys: [24][8]u8 = undefined;
    var prng = std.Random.DefaultPrng.init(4);
    for (0..24) |i| {
        var v: [dims]f32 = undefined;
        for (&v) |*x| x.* = prng.random().floatNorm(f32);
        try primary.put(i, &v);
        const key = try std.fmt.bufPrint(&keys[i], "k{d:0>3}", .{i});
        try leader.noteWrites(&[_]TestItem{.{ .vector_id = i, .vector = &v, .metadata = key }}, &.{});
    }
    while (try leader.plan(alloc)) |planned_value| {
        var planned = planned_value;
        defer planned.deinit(alloc);
        try log.append(alloc, try alloc.dupe(u8, planned.record));
        _ = try leader.applyRecord(planned.record, log.items.len);
    }
    try testing.expectEqual(@as(u64, 1), leader.replica.generation);

    // Recovery: the install applies before derived replay rebinds any key.
    var replica = try ReplicatedState.init(alloc, opts);
    defer replica.deinit();
    replica.loader = primary.loader();
    for (log.items, 1..) |rec, raft| _ = try replica.applyRecord(rec, raft);
    try testing.expect(replica.stats().dirty > 0);
    try testing.expect(!replica.needsPlan());
    try testing.expect(try replica.plan(alloc) == null);
    // Replay then finds each stored vector elided to a stub of the very
    // vector the graph holds: nothing is pending, nothing gets deleted.
    for (0..24) |i| try replica.noteElided(keys[i][0..4], 500 + i, replica_mod.vectorDigest(primary.vectors.get(i).?));
    try testing.expectEqual(@as(u64, 0), replica.stats().dirty);
    try testing.expectEqual(@as(u64, 24), replica.stats().live);
    try testing.expect(try replica.plan(alloc) == null);
}

test "leann replicated state: records stay under the byte budget with large vectors" {
    const alloc = testing.allocator;
    const dims = 256; // 1 KiB per raw vector
    const opts = Options{
        .replica = .{ .config = .{ .dims = dims, .max_degree = 8 }, .build_threshold = 40, .inline_generation_limit = 2048 },
        .max_record_bytes = 8 << 10,
    };
    var state = try ReplicatedState.init(alloc, opts);
    defer state.deinit();
    var primary = TestPrimary{ .alloc = alloc };
    defer primary.deinit();
    state.loader = primary.loader();
    var keys: [60][8]u8 = undefined;
    var prng = std.Random.DefaultPrng.init(8);
    for (0..60) |i| {
        var v: [dims]f32 = undefined;
        for (&v) |*x| x.* = prng.random().floatNorm(f32);
        try primary.put(i, &v);
        const key = try std.fmt.bufPrint(&keys[i], "k{d:0>3}", .{i});
        try state.noteWrites(&[_]TestItem{.{ .vector_id = i, .vector = &v, .metadata = key }}, &.{});
    }
    const Blob = struct {
        bytes: ?[]u8 = null,
        fn fetcher(self: *@This()) replica_mod.GenerationFetcher {
            return .{ .ctx = self, .fetch = fetch };
        }
        fn fetch(raw: *anyopaque, a: Allocator, _: u64, _: u64) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return a.dupe(u8, self.bytes orelse return error.GenerationUnavailable);
        }
    };
    var blob = Blob{};
    defer if (blob.bytes) |b| alloc.free(b);
    state.fetcher = blob.fetcher();
    var raft_index: u64 = 0;
    var out_of_band = false;
    while (try state.plan(alloc)) |planned_value| {
        var planned = planned_value;
        defer planned.deinit(alloc);
        try testing.expect(planned.record.len <= opts.max_record_bytes);
        if (planned.blob) |b| {
            out_of_band = true;
            if (blob.bytes) |old| alloc.free(old);
            blob.bytes = try alloc.dupe(u8, b.bytes);
        }
        raft_index += 1;
        try testing.expectEqual(replica_mod.Outcome.applied, try state.applyRecord(planned.record, raft_index));
    }
    // Sixty 1 KiB vectors could not share one 8 KiB record, and the first
    // build was too large to inline.
    try testing.expect(raft_index > 7);
    try testing.expect(out_of_band);
    try testing.expectEqual(@as(u64, 0), state.stats().dirty);
    try testing.expectEqual(@as(u64, 60), state.stats().live);
}

test "leann replicated state: a rewrite keeps an earlier coverage wait blocked" {
    const alloc = testing.allocator;
    const dims = 4;
    const opts = Options{ .replica = .{ .config = .{ .dims = dims, .max_degree = 8 }, .build_threshold = 100 } };
    var state = try ReplicatedState.init(alloc, opts);
    defer state.deinit();
    var primary = TestPrimary{ .alloc = alloc };
    defer primary.deinit();
    state.loader = primary.loader();

    // Write A, then a waiter captures its target.
    const a: [dims]f32 = .{ 1, 0, 0, 0 };
    try primary.put(1, &a);
    try state.noteWrites(&[_]TestItem{.{ .vector_id = 1, .vector = &a, .metadata = "k" }}, &.{});
    const target = state.coverageTarget();
    try testing.expect(!state.covers(target));
    // Write B rewrites the key before any record commits.
    const b: [dims]f32 = .{ 0, 1, 0, 0 };
    try primary.put(1, &b);
    try state.noteWrites(&[_]TestItem{.{ .vector_id = 1, .vector = &b, .metadata = "k" }}, &.{});
    try testing.expect(!state.covers(target));
    // A committed record covering the key releases both waits.
    var planned = (try state.plan(alloc)).?;
    defer planned.deinit(alloc);
    _ = try state.applyRecord(planned.record, 1);
    try testing.expect(state.covers(target));
    try testing.expect(state.covers(state.coverageTarget()));

    // Returning to the committed value cannot settle an in-flight rewrite.
    try primary.put(1, &a);
    try state.noteWrites(&[_]TestItem{.{ .vector_id = 1, .vector = &a, .metadata = "k" }}, &.{});
    var delayed = (try state.plan(alloc)).?;
    defer delayed.deinit(alloc);
    const fence = state.coverageTarget();
    try primary.put(1, &b);
    try state.noteWrites(&[_]TestItem{.{ .vector_id = 1, .vector = &b, .metadata = "k" }}, &.{});
    try testing.expect(!state.covers(fence));
    _ = try state.applyRecord(delayed.record, 2);
    try testing.expect(!state.covers(fence));
    var correction = (try state.plan(alloc)).?;
    defer correction.deinit(alloc);
    _ = try state.applyRecord(correction.record, 3);
    try testing.expect(state.covers(fence));
    try testing.expectEqual(replica_mod.vectorDigest(&b), state.replica.liveDigest("k").?);
}

test "leann replicated state: search honors the index's tuning settings" {
    const alloc = testing.allocator;
    const dims = 16;
    // bound_scale only affects RaBitQ's bound-driven rerank; the library
    // default quantizer (PQ) reranks a fixed ratio and ignores it.
    const opts = Options{ .replica = .{ .config = .{ .dims = dims, .max_degree = 12, .quantizer = .rabitq }, .build_threshold = 50 } };
    var state = try ReplicatedState.init(alloc, opts);
    defer state.deinit();
    const Counting = struct {
        primary: TestPrimary,
        loads: usize = 0,
        batches: usize = 0,
        fn loader(self: *@This()) VectorLoader {
            return .{ .ctx = self, .load = load, .load_batch = loadBatch };
        }
        fn load(raw: *anyopaque, a: Allocator, vector_id: u64, key: []const u8) anyerror![]f32 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.loads += 1;
            return TestPrimary.load(&self.primary, a, vector_id, key);
        }
        fn loadBatch(raw: *anyopaque, _: Allocator, ids: []const u64, metadata: []const []const u8, out: []f32, found: []bool) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.batches += 1;
            for (ids, metadata, found, 0..) |id, key, *present, slot| {
                present.* = false;
                if (key.len == 0) continue;
                self.loads += 1;
                const vector = self.primary.vectors.get(id) orelse continue;
                @memcpy(out[slot * dims ..][0..dims], vector);
                present.* = true;
            }
        }
    };
    var counting = Counting{ .primary = .{ .alloc = alloc } };
    defer counting.primary.deinit();
    state.loader = counting.loader();
    {
        var buffered = try ReplicatedState.init(alloc, opts);
        defer buffered.deinit();
        buffered.loader = counting.loader();
        const old: [dims]f32 = @splat(1);
        const current: [dims]f32 = @splat(0);
        const ids = [_]u64{ 601, 602 };
        const keys = [_][]const u8{ "a", "z" };
        for (ids, keys) |id, key| {
            try counting.primary.put(id, &old);
            try buffered.noteWrites(&[_]TestItem{.{ .vector_id = id, .vector = &old, .metadata = key }}, &.{});
        }
        var planned = (try buffered.plan(alloc)).?;
        defer planned.deinit(alloc);
        _ = try buffered.applyRecord(planned.record, 1);
        try testing.expect(buffered.replica.index == null);
        for (ids, keys) |id, key| {
            // Swap key order relative to the public result order.
            const public_id = if (id == 601) @as(u64, 604) else 603;
            try counting.primary.put(public_id, &current);
            try buffered.noteWrites(&[_]TestItem{.{ .vector_id = public_id, .vector = &current, .metadata = key }}, &.{});
        }
        counting.loads = 0;
        counting.batches = 0;
        var buffer_stats: leann.SearchStats = .{};
        var result = try buffered.searchWithStats(alloc, .{
            .query = &current,
            .k = 1,
            .filter_ids = &.{ 603, 604 },
        }, &buffer_stats);
        defer result.deinit();
        try testing.expectEqual(@as(u64, 603), result.getHits()[0].vector_id);
        try testing.expectEqual(@as(f32, 0), result.getHits()[0].distance);
        try testing.expectEqual(.more, result.candidate_coverage);
        try testing.expectEqual(@as(usize, 2), counting.loads);
        try testing.expectEqual(@as(usize, 1), counting.batches);
        try testing.expectEqual(@as(u32, 2), buffer_stats.recomputed);
        try testing.expectEqual(@as(u32, 1), buffer_stats.batches);
    }
    var keys: [600][8]u8 = undefined;
    var vecs: [600][dims]f32 = undefined;
    var prng = std.Random.DefaultPrng.init(13);
    for (&vecs, 0..) |*v, i| {
        for (v) |*x| x.* = prng.random().floatNorm(f32);
        try counting.primary.put(i, v);
        const key = try std.fmt.bufPrint(&keys[i], "k{d:0>3}", .{i});
        try state.noteWrites(&[_]TestItem{.{ .vector_id = i, .vector = v, .metadata = key }}, &.{});
    }
    var raft_index: u64 = 0;
    while (try state.plan(alloc)) |planned_value| {
        var planned = planned_value;
        defer planned.deinit(alloc);
        raft_index += 1;
        _ = try state.applyRecord(planned.record, raft_index);
    }
    try testing.expect(state.replica.index != null);

    // A wider error bound recomputes more candidates.
    var loads: [2]usize = undefined;
    for ([_]f32{ 0.0, 8.0 }, &loads) |scale, *out| {
        state.opts.bound_scale = scale;
        counting.loads = 0;
        var res = try state.search(alloc, .{ .query = &vecs[7], .k = 5 });
        res.deinit();
        out.* = counting.loads;
    }
    try testing.expect(loads[1] > loads[0]);

    counting.loads = 0;
    var stats: leann.SearchStats = .{};
    var direct = try state.searchWithStats(alloc, .{
        .query = &vecs[7],
        .k = 3,
        .filter_ids = &.{ 7, 7, 11, 13, 999 },
        .exclude_ids = &.{11},
    }, &stats);
    defer direct.deinit();
    try testing.expectEqual(.exhausted, direct.candidate_coverage);
    const direct_hits = direct.getHits();
    try testing.expectEqual(@as(usize, 2), direct_hits.len);
    try testing.expectEqual(@as(u64, 7), direct_hits[0].vector_id);
    try testing.expectEqual(@as(u64, 13), direct_hits[1].vector_id);
    try testing.expectEqual(@as(u32, 0), stats.approx_evaluated);
    try testing.expect(counting.loads <= 2);

    var allowed: [100]u64 = undefined;
    for (&allowed, 0..) |*id, i| id.* = i * 3 + 1;
    state.opts.search_ef = 2;
    counting.loads = 0;
    var filtered = try state.searchWithStats(alloc, .{
        .query = &vecs[7],
        .k = 3,
        .filter_ids = &allowed,
        .distance_under = 0.001,
    }, &stats);
    defer filtered.deinit();
    const filtered_hits = filtered.getHits();
    try testing.expectEqual(@as(usize, 1), filtered_hits.len);
    try testing.expectEqual(@as(u64, 7), filtered_hits[0].vector_id);
    try testing.expect(stats.expanded > 2);
    try testing.expect(counting.loads <= allowed.len);

    // The transient route should verify the selected codes without walking
    // the graph when the allowlist just exceeds the exact budget.
    state.opts.transient = true;
    var transient_ids: [17]u64 = undefined;
    for (&transient_ids, 0..) |*id, i| id.* = i * 3 + 1;
    counting.loads = 0;
    var bounded = try state.searchWithStats(alloc, .{
        .query = &vecs[7],
        .k = 3,
        .filter_ids = &transient_ids,
        .distance_under = 0.001,
    }, &stats);
    defer bounded.deinit();
    try testing.expectEqual(.exhausted, bounded.candidate_coverage);
    try testing.expectEqual(@as(usize, 1), bounded.getHits().len);
    try testing.expectEqual(@as(u64, 7), bounded.getHits()[0].vector_id);
    try testing.expectEqual(@as(u32, 0), stats.expanded);
    try testing.expectEqual(@as(u32, 17), stats.approx_evaluated);
    try testing.expect(counting.loads <= transient_ids.len);

    // The primary has the rewrite while the graph still has the old code.
    const updated: [dims]f32 = @splat(100);
    try counting.primary.put(7, &updated);
    try state.noteWrites(&[_]TestItem{.{ .vector_id = 7, .vector = &updated, .metadata = "k007" }}, &.{});
    try testing.expect(state.dirty.contains("k007"));
    counting.loads = 0;
    counting.batches = 0;
    var rewritten = try state.searchWithStats(alloc, .{
        .query = &updated,
        .k = 3,
        .filter_ids = &transient_ids,
        .distance_under = 0.001,
    }, &stats);
    defer rewritten.deinit();
    try testing.expectEqual(@as(usize, 1), rewritten.getHits().len);
    try testing.expectEqual(@as(u64, 7), rewritten.getHits()[0].vector_id);
    try testing.expectEqual(@as(f32, 0), rewritten.getHits()[0].distance);
    try testing.expectEqual(@as(u32, 0), stats.expanded);
    try testing.expectEqual(@as(usize, 1), counting.loads);
    try testing.expectEqual(@as(usize, 1), counting.batches);
    // A full-effort query whose distance bounds admit no neighbors must still
    // score each surviving vector exactly once, including after graph deletes.
    try state.noteWrites(@as([]const TestItem, &.{}), &.{290});
    while (try state.plan(alloc)) |planned_value| {
        var planned = planned_value;
        defer planned.deinit(alloc);
        raft_index += 1;
        _ = try state.applyRecord(planned.record, raft_index);
    }
    counting.loads = 0;
    var exhaustive = try state.search(alloc, .{ .query = &vecs[7], .k = 3, .search_effort = 1, .distance_over = 1e6 });
    defer exhaustive.deinit();
    try testing.expectEqual(@as(usize, 0), exhaustive.items.items.len);
    try testing.expectEqual(@as(usize, vecs.len - 1), counting.loads);
}

test "leann replicated state: randomized replication simulation" {
    const alloc = testing.allocator;
    const dims = 6;
    const replicas_n = 3;
    const keys_n = 60;

    var seed: u64 = 1;
    while (seed <= 12) : (seed += 1) {
        var prng = std.Random.DefaultPrng.init(seed);
        const rand = prng.random();
        const opts = Options{
            .replica = .{ .config = .{ .dims = dims, .max_degree = 8 }, .build_threshold = 16, .inline_generation_limit = 512 },
            .max_record_keys = 7,
            .checkpoint_records = 9,
            .rebuild_deleted_fraction = 0.25,
        };

        // Truth: current vector per key (null = deleted / never written).
        var truth: [keys_n]?[dims]f32 = @splat(null);
        var key_bufs: [keys_n][8]u8 = undefined;
        var key_names: [keys_n][]const u8 = undefined;
        for (&key_names, 0..) |*k, i| k.* = try std.fmt.bufPrint(&key_bufs[i], "k{d:0>3}", .{i});

        var states: [replicas_n]ReplicatedState = undefined;
        for (&states) |*st| st.* = try ReplicatedState.init(alloc, opts);
        defer for (&states) |*st| st.deinit();
        var primaries: [replicas_n]TestPrimary = undefined;
        for (&primaries) |*p| p.* = .{ .alloc = alloc };
        defer for (&primaries) |*p| p.deinit();
        for (&states, &primaries) |*st, *p| st.loader = p.loader();

        // Per-replica derived replay backlog: (key index, vector or delete).
        const Pending = struct { key: usize, vector: ?[dims]f32 };
        var backlog: [replicas_n]std.ArrayListUnmanaged(Pending) = @splat(.empty);
        defer for (&backlog) |*b| b.deinit(alloc);

        var log = std.ArrayListUnmanaged([]u8).empty;
        defer {
            for (log.items) |e| alloc.free(e);
            log.deinit(alloc);
        }
        var applied: [replicas_n]usize = @splat(0);
        var leader: usize = 0;

        const Fetch = struct {
            log: *std.ArrayListUnmanaged([]u8),
            state: *ReplicatedState,
            fn fetcher(self: *@This()) replica_mod.GenerationFetcher {
                return .{ .ctx = self, .fetch = fetch };
            }
            fn fetch(raw: *anyopaque, a: Allocator, generation: u64, digest: u64) anyerror![]u8 {
                const self: *@This() = @ptrCast(@alignCast(raw));
                var parts = std.ArrayListUnmanaged(?[]const u8).empty;
                defer parts.deinit(a);
                for (self.log.items, 1..) |rec, raft| {
                    if (!isChunkRecord(rec)) continue;
                    const c = decodeChunkRecord(rec) catch continue;
                    if (c.generation != generation or c.digest != digest) continue;
                    if (parts.items.len == 0) try parts.appendNTimes(a, null, c.total);
                    parts.items[c.seq] = c.data;
                    self.state.last_fetch_floor = if (self.state.last_fetch_floor) |f| @min(f, raft) else raft;
                }
                if (parts.items.len == 0) return error.GenerationUnavailable;
                var out = std.ArrayListUnmanaged(u8).empty;
                errdefer out.deinit(a);
                for (parts.items) |p| try out.appendSlice(a, p orelse return error.GenerationUnavailable);
                return out.toOwnedSlice(a);
            }
        };

        const Sim = struct {
            fn deliver(st: *ReplicatedState, primary: *TestPrimary, r: usize, p: Pending, names: []const []const u8) !void {
                const id: u64 = @as(u64, p.key) * 10 + r; // replica-local ids
                if (p.vector) |v| {
                    try primary.put(id, &v);
                    try st.noteWrites(&[_]TestItem{.{ .vector_id = id, .vector = &v, .metadata = names[p.key] }}, &.{});
                } else {
                    if (primary.vectors.fetchRemove(id)) |row| primary.alloc.free(row.value);
                    try st.noteWrites(&[_]TestItem{}, &.{id});
                }
            }
            fn applyAll(st: *ReplicatedState, log_items: [][]u8, done: *usize, f: *Fetch) !void {
                while (done.* < log_items.len) : (done.* += 1) {
                    st.fetcher = f.fetcher();
                    _ = try st.applyRecord(log_items[done.*], done.* + 1);
                }
            }
            fn proposeFrom(a: Allocator, st: *ReplicatedState, log_list: *std.ArrayListUnmanaged([]u8), lose: bool) !bool {
                var planned = (try st.plan(a)) orelse return false;
                defer planned.deinit(a);
                if (lose) return true; // never committed; the next plan retries
                if (planned.blob) |blob| {
                    const chunks = try encodeChunkRecords(a, blob);
                    defer a.free(chunks);
                    for (chunks) |c| try log_list.append(a, c);
                }
                try log_list.append(a, try a.dupe(u8, planned.record));
                return true;
            }
        };

        var step: usize = 0;
        while (step < 400) : (step += 1) {
            switch (rand.uintLessThan(u8, 10)) {
                0...3 => { // write or delete in the primary
                    const k = rand.uintLessThan(usize, keys_n);
                    const p: Pending = if (truth[k] != null and rand.uintLessThan(u8, 4) == 0) .{ .key = k, .vector = null } else blk: {
                        var v: [dims]f32 = undefined;
                        for (&v, 0..) |*x, j| x.* = @as(f32, @floatFromInt((k + j) % 4)) + rand.floatNorm(f32) * 0.3;
                        break :blk .{ .key = k, .vector = v };
                    };
                    truth[k] = p.vector;
                    for (&backlog) |*b| try b.append(alloc, p);
                },
                4, 5 => { // some derived replay catches up
                    const r = rand.uintLessThan(usize, replicas_n);
                    const n = @min(backlog[r].items.len, rand.uintLessThan(usize, 5));
                    for (backlog[r].items[0..n]) |p| try Sim.deliver(&states[r], &primaries[r], r, p, &key_names);
                    backlog[r].replaceRangeAssumeCapacity(0, n, &.{});
                },
                6 => { // the leader plans; 1 in 6 proposals are lost
                    var f = Fetch{ .log = &log, .state = &states[leader] };
                    try Sim.applyAll(&states[leader], log.items, &applied[leader], &f);
                    _ = try Sim.proposeFrom(alloc, &states[leader], &log, rand.uintLessThan(u8, 6) == 0);
                },
                7 => { // a replica applies some of the log
                    const r = rand.uintLessThan(usize, replicas_n);
                    var f = Fetch{ .log = &log, .state = &states[r] };
                    const until = @min(log.items.len, applied[r] + rand.uintLessThan(usize, 4));
                    while (applied[r] < until) : (applied[r] += 1) {
                        states[r].fetcher = f.fetcher();
                        _ = try states[r].applyRecord(log.items[applied[r]], applied[r] + 1);
                    }
                },
                8 => leader = rand.uintLessThan(usize, replicas_n),
                else => { // restart a replica from its saved state
                    const r = rand.uintLessThan(usize, replicas_n);
                    const saved = try states[r].encode(alloc);
                    defer alloc.free(saved);
                    states[r].deinit();
                    states[r] = try ReplicatedState.decode(alloc, opts, saved);
                    states[r].loader = primaries[r].loader();
                },
            }
        }

        // Quiesce: all derived replay lands, the leader drains its queue, and
        // every replica applies the whole log.
        for (&backlog, 0..) |*b, r| {
            for (b.items) |p| try Sim.deliver(&states[r], &primaries[r], r, p, &key_names);
            b.clearRetainingCapacity();
        }
        var rounds: usize = 0;
        var idle: usize = 0;
        const Source = struct {
            primary: *const TestPrimary,
            owner: usize,
            pub fn absent(self: @This(), key: []const u8) !bool {
                const id = try std.fmt.parseInt(u64, key[1..], 10) * 10 + self.owner;
                return !self.primary.vectors.contains(id);
            }
        };
        while (rounds < 400 and idle < 16) : (rounds += 1) {
            var f = Fetch{ .log = &log, .state = &states[leader] };
            try Sim.applyAll(&states[leader], log.items, &applied[leader], &f);
            try states[leader].resolveUnbound(Source{ .primary = &primaries[leader], .owner = leader });
            if (try Sim.proposeFrom(alloc, &states[leader], &log, false)) idle = 0 else idle += 1;
        }
        for (&states, 0..) |*st, r| {
            var f = Fetch{ .log = &log, .state = st };
            try Sim.applyAll(st, log.items, &applied[r], &f);
        }

        const s0 = try states[0].replica.encodeState(alloc);
        defer alloc.free(s0);
        for (states[1..]) |*st| {
            const s = try st.replica.encodeState(alloc);
            defer alloc.free(s);
            testing.expectEqualSlices(u8, s0, s) catch |err| {
                std.debug.print("seed {d}: replicas diverged\n", .{seed});
                return err;
            };
        }
        var live: usize = 0;
        for (truth, key_names) |t, name| {
            if (t != null) live += 1;
            testing.expectEqual(t != null, states[0].replica.contains(name)) catch |err| {
                std.debug.print("seed {d}: key {s} live={} indexed={}\n", .{ seed, name, t != null, states[0].replica.contains(name) });
                return err;
            };
        }
        try testing.expectEqual(live, states[0].replica.liveCount());
        for (&states) |*st| try testing.expectEqual(@as(u64, 0), st.stats().dirty);
    }
}

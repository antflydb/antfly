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

//! Replicated context-dependency mutations for Raft-owned tables.
//!
//! Embedded tables plan dependency-store changes against a local reader and
//! commit them directly. A replicated table cannot: every replica must hold
//! byte-identical subscriptions, states, manifests, and queues, and only the
//! group leader may plan. So the leader plans exactly as before, through a
//! `Recorder` that captures the read set (every key read and every key range
//! scanned, as digests), and proposes a `Command` carrying the read set and
//! the exact puts and deletes. Every replica applies the command at the same
//! log position: if the read set still matches, the effects are written and
//! the command digest is recorded as the last applied command; otherwise the
//! command is a deterministic no-op and the leader re-plans. Replicas never
//! re-plan, so planning code may stay non-deterministic in allocation and
//! iteration details without risking divergence.
//!
//! The second form, `inbox`, appends change notices delivered by source
//! tables (proposed by any group's leader to every group of the dependent
//! table). The dependent leader later applies inbox notices through a plan
//! command that deletes them in the same commit.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const Allocator = std.mem.Allocator;
const Sha256 = std.crypto.hash.sha2.Sha256;
const store = @import("context_dependency_store.zig");

pub const Digest = [Sha256.digest_length]u8;

/// Source-side notice outbox (see context_notices.zig).
const outbox_family: u8 = 0x04;
/// Inbox of delivered notices (dependent side), keyed by notice digest.
pub const inbox_family: u8 = 0x07;
/// Rebuilds a plan decided on, written in the same transaction as the plan
/// and its apply receipt. Each replica journals and then deletes them, so a
/// crash between commit and journaling cannot lose a rebuild.
pub const rebuild_family: u8 = 0x0a;
/// Digest of the last applied plan command (identical on every replica).
pub const last_applied_key = store.familyPrefix(0x08);

pub const max_effects: usize = 4096;
pub const max_reads: usize = 4096;
pub const max_inbox_notices: usize = 256;

pub const Command = struct {
    /// Hex-encoded binary keys/values (JSON-safe on the batch wire).
    puts: []const Put = &.{},
    deletes: []const []const u8 = &.{},
    reads: []const Read = &.{},
    scans: []const Scan = &.{},
    /// Delivered notices to append to this group's inbox.
    inbox: []const []const u8 = &.{},
    /// Outbox entries delivered by the leader, as hex SHA-256 of the notice
    /// bytes. Outbox keys embed each replica's local sequence, so replicas
    /// delete matching entries by content, not by key.
    acks: []const []const u8 = &.{},
    /// Dependents this plan invalidates. Every replica journals their
    /// rebuilds only once the plan applies, so a rebuild never runs against
    /// dependency state the plan has not yet written.
    rebuilds: []const Rebuild = &.{},
    carries_inherited_audience: bool = false,
    carries_row_digests: bool = false,
    carries_inherited_rows: bool = false,
    carries_statement_audience: bool = false,

    pub fn requiresExactReplay(self: Command) bool {
        return self.carries_inherited_audience or self.carries_row_digests or self.carries_statement_audience;
    }

    pub const Put = struct { key: []const u8, value: []const u8 };
    /// Hex-encoded artifact name and document key.
    pub const Rebuild = struct { artifact: []const u8, doc_key: []const u8 };
    /// `digest` is empty when the key was absent.
    pub const Read = struct { key: []const u8, digest: []const u8 = "" };
    /// Every entry in `[lower, upper)`, in key order.
    pub const Scan = struct { lower: []const u8, upper: []const u8, digest: []const u8 };

    pub fn isInbox(self: Command) bool {
        return self.inbox.len != 0;
    }

    pub fn jsonStringify(self: Command, writer: *std.json.Stringify) std.json.Stringify.Error!void {
        try writer.beginObject();
        inline for (comptime std.meta.fieldNames(Command)) |name| {
            const emit = if (comptime std.mem.startsWith(u8, name, "carries_")) @field(self, name) else true;
            if (emit) {
                try writer.objectField(name);
                try writer.write(@field(self, name));
            }
        }
        try writer.endObject();
    }

    pub fn validate(self: Command) !void {
        const plan = self.puts.len != 0 or self.deletes.len != 0 or self.reads.len != 0 or self.scans.len != 0 or self.acks.len != 0;
        if (plan == self.isInbox()) return error.InvalidContextDependencyCommand;
        if (self.carries_inherited_rows and !self.carries_inherited_audience) return error.InvalidContextDependencyCommand;
        if (self.requiresExactReplay() and self.puts.len == 0) return error.InvalidContextDependencyCommand;
        if (self.puts.len + self.deletes.len > max_effects or self.reads.len + self.scans.len > max_reads or self.inbox.len > max_inbox_notices)
            return error.InvalidContextDependencyCommand;
        for (self.puts) |p| if (!isHex(p.key) or !isHex(p.value) or p.key.len == 0) return error.InvalidContextDependencyCommand;
        for (self.deletes) |k| if (!isHex(k) or k.len == 0) return error.InvalidContextDependencyCommand;
        for (self.reads) |r| if (!isHex(r.key) or (r.digest.len != 0 and r.digest.len != 64) or !isHex(r.digest)) return error.InvalidContextDependencyCommand;
        for (self.scans) |s| if (!isHex(s.lower) or !isHex(s.upper) or s.digest.len != 64 or !isHex(s.digest)) return error.InvalidContextDependencyCommand;
        if (self.acks.len > max_effects) return error.InvalidContextDependencyCommand;
        for (self.acks) |d| _ = parseAck(d) catch return error.InvalidContextDependencyCommand;
        if (self.rebuilds.len > max_effects or (self.rebuilds.len != 0 and self.isInbox())) return error.InvalidContextDependencyCommand;
        for (self.rebuilds) |r| if (!isHex(r.artifact) or !isHex(r.doc_key) or r.artifact.len == 0 or r.doc_key.len == 0) return error.InvalidContextDependencyCommand;
    }

    /// Stamped plans may compare arbitrary inputs, but their effects must
    /// use the same dependency key space as captured standby effects.
    /// Notices, acknowledgements and rebuilds derive their own keys.
    pub fn validateStampedEffects(self: Command, alloc: Allocator) !void {
        for (self.puts) |put| try validateHexEffectKey(alloc, put.key);
        for (self.deletes) |key| try validateHexEffectKey(alloc, key);
    }

    /// Identity recorded after a successful apply.
    pub fn digest(self: Command) Digest {
        var h = Sha256.init(.{});
        h.update("antfly.context_dependency.command.v1");
        for (self.puts) |p| {
            field(&h, p.key);
            field(&h, p.value);
        }
        field(&h, "|");
        for (self.deletes) |k| field(&h, k);
        field(&h, "|");
        for (self.reads) |r| {
            field(&h, r.key);
            field(&h, r.digest);
        }
        field(&h, "|");
        for (self.scans) |s| {
            field(&h, s.lower);
            field(&h, s.upper);
            field(&h, s.digest);
        }
        field(&h, "|");
        for (self.inbox) |n| field(&h, n);
        field(&h, "|");
        for (self.acks) |d| field(&h, d);
        field(&h, "|");
        for (self.rebuilds) |r| {
            field(&h, r.artifact);
            field(&h, r.doc_key);
        }
        if (self.carries_inherited_audience) field(&h, "inherited_audience");
        if (self.carries_row_digests) field(&h, "row_digests");
        if (self.carries_inherited_rows) field(&h, "inherited_rows");
        if (self.carries_statement_audience) field(&h, "statement_audience");
        var out: Digest = undefined;
        h.final(&out);
        return out;
    }
};

fn field(h: *Sha256, bytes: []const u8) void {
    var len: [8]u8 = undefined;
    std.mem.writeInt(u64, &len, bytes.len, .little);
    h.update(&len);
    h.update(bytes);
}

fn isHex(s: []const u8) bool {
    if (s.len % 2 != 0) return false;
    for (s) |c| if (!std.ascii.isHex(c)) return false;
    return true;
}

fn hexAlloc(a: Allocator, bytes: []const u8) ![]u8 {
    return std.fmt.allocPrint(a, "{x}", .{bytes});
}

/// `refs` (any slice whose items have `artifact_name` and `doc_key`) as
/// command rebuilds, allocated in `a`.
pub fn rebuildsAlloc(a: Allocator, refs: anytype) ![]const Command.Rebuild {
    if (refs.len > max_effects) return error.ContextBudgetExceeded;
    const out = try a.alloc(Command.Rebuild, refs.len);
    for (refs, out) |r, *o| o.* = .{ .artifact = try hexAlloc(a, r.artifact_name), .doc_key = try hexAlloc(a, r.doc_key) };
    return out;
}

/// The decoded artifact name and document key of `rebuild`, in `a`.
pub fn decodeRebuildAlloc(a: Allocator, rebuild: Command.Rebuild) !struct { artifact: []u8, doc_key: []u8 } {
    return .{ .artifact = try unhexAlloc(a, rebuild.artifact), .doc_key = try unhexAlloc(a, rebuild.doc_key) };
}

fn unhexAlloc(a: Allocator, hex: []const u8) ![]u8 {
    const out = try a.alloc(u8, hex.len / 2);
    _ = std.fmt.hexToBytes(out, hex) catch return error.InvalidContextDependencyCommand;
    return out;
}

/// Acknowledgement for a delivered notice: its replicated identity, not its
/// bytes (which carry a replica-local sequence).
pub fn ackDigestHexAlloc(a: Allocator, notice: []const u8) ![]u8 {
    return hexAlloc(a, &(try @import("context_notices.zig").stableIdentity(a, notice)));
}

/// An outbox acknowledgement: the notice's replicated identity and how many
/// entries with that identity were pending when it was delivered. It retires
/// the earliest such entry only while exactly that many remain, so a
/// duplicate (a retried proposal, or a redelivery planned before the first
/// acknowledgement applied) finds one fewer and changes nothing.
pub const Ack = struct { identity_hex: []const u8, pending: u64 };

pub fn ackAlloc(a: Allocator, notice: []const u8, pending: u64) ![]u8 {
    const identity = try ackDigestHexAlloc(a, notice);
    defer a.free(identity);
    return std.fmt.allocPrint(a, "{s}:{d}", .{ identity, pending });
}

pub fn parseAck(raw: []const u8) !Ack {
    if (raw.len < 66 or raw[64] != ':' or !isHex(raw[0..64])) return error.InvalidContextDependencyCommand;
    const digits = raw[65..];
    if (digits.len > 19) return error.InvalidContextDependencyCommand;
    for (digits) |c| if (c < '0' or c > '9') return error.InvalidContextDependencyCommand;
    const pending = std.fmt.parseInt(u64, digits, 10) catch return error.InvalidContextDependencyCommand;
    if (pending == 0) return error.InvalidContextDependencyCommand;
    return .{ .identity_hex = raw[0..64], .pending = pending };
}

fn valueDigest(value: []const u8) Digest {
    var out: Digest = undefined;
    Sha256.hash(value, &out, .{});
    return out;
}

/// Wraps a planning reader and records its read set.
pub const Recorder = struct {
    arena: std.heap.ArenaAllocator,
    inner: store.Reader,
    reads: std.ArrayListUnmanaged(Command.Read) = .empty,
    scans: std.ArrayListUnmanaged(Command.Scan) = .empty,
    /// A current-tip probe may observe a newer value than an earlier
    /// point or page. Coalesce only identical observations of a key.
    seen: std.StringHashMapUnmanaged(usize) = .empty,

    pub fn init(alloc: Allocator, inner: store.Reader) Recorder {
        return .{ .arena = std.heap.ArenaAllocator.init(alloc), .inner = inner };
    }

    pub fn deinit(self: *Recorder) void {
        self.arena.deinit();
        self.* = undefined;
    }

    pub fn reader(self: *Recorder) store.Reader {
        return .{ .ptr = self, .view_fn = viewImpl, .scan_fn = scanImpl, .reads_fn = readCountImpl };
    }

    /// Entries in the read set so far (reads plus scans); a command carries
    /// at most `max_reads`.
    pub fn readCount(self: *const Recorder) usize {
        return self.reads.items.len + self.scans.items.len;
    }

    fn readCountImpl(p: *anyopaque) usize {
        const self: *Recorder = @ptrCast(@alignCast(p));
        return self.readCount();
    }

    fn viewImpl(p: *anyopaque, key: []const u8) anyerror!?[]const u8 {
        const self: *Recorder = @ptrCast(@alignCast(p));
        const value = try self.inner.view(key);
        try self.recordRead(key, value);
        return value;
    }

    /// An existing scan snapshot can supply the same precondition as a
    /// point read without copying or re-reading its bytes from a newer view.
    pub fn recordRead(self: *Recorder, key: []const u8, value: ?[]const u8) !void {
        const a = self.arena.allocator();
        const seen = try self.seen.getOrPut(a, key);
        if (seen.found_existing) {
            const digest = self.reads.items[seen.value_ptr.*].digest;
            if (value) |v| {
                if (!std.mem.eql(u8, digest, &std.fmt.bytesToHex(valueDigest(v), .lower))) return error.ContextDependencyConflict;
            } else if (digest.len != 0) return error.ContextDependencyConflict;
            return;
        }
        errdefer _ = self.seen.remove(key);
        seen.key_ptr.* = try a.dupe(u8, key);
        seen.value_ptr.* = self.reads.items.len;
        try self.reads.append(a, .{
            .key = try hexAlloc(a, key),
            .digest = if (value) |v| try hexAlloc(a, &valueDigest(v)) else "",
        });
    }

    const ScanState = struct {
        visitor: store.Reader.Visitor,
        hash: Sha256,
        stop: ?[]const u8 = null,
        alloc: Allocator,

        fn visit(p: *anyopaque, key: []const u8, value: []const u8) anyerror!bool {
            const state: *ScanState = @ptrCast(@alignCast(p));
            field(&state.hash, key);
            field(&state.hash, value);
            const more = try state.visitor.visit_fn(state.visitor.ptr, key, value);
            if (!more) state.stop = try std.mem.concat(state.alloc, u8, &.{ key, &.{0} });
            return more;
        }
    };

    fn scanImpl(p: *anyopaque, lower: []const u8, upper: []const u8, visitor: store.Reader.Visitor) anyerror!void {
        const self: *Recorder = @ptrCast(@alignCast(p));
        const a = self.arena.allocator();
        var state = ScanState{ .visitor = visitor, .hash = Sha256.init(.{}), .alloc = a };
        try self.inner.scan(lower, upper, .{ .ptr = &state, .visit_fn = ScanState.visit });
        // A visitor that stopped early depends only on the entries it saw:
        // the validated range ends just after the last of them.
        const effective_upper = state.stop orelse upper;
        var d: Digest = undefined;
        state.hash.final(&d);
        try self.scans.append(a, .{ .lower = try hexAlloc(a, lower), .upper = try hexAlloc(a, effective_upper), .digest = try hexAlloc(a, &d) });
    }

    /// The proposal for `plan` against the recorded read set (borrows the
    /// recorder's arena; encode before deinit).
    pub fn commandAlloc(self: *Recorder, plan: *const store.Plan) !Command {
        const a = self.arena.allocator();
        if (plan.puts.count() + plan.deletes.count() > max_effects or self.readCount() > max_reads) return error.ContextBudgetExceeded;
        const puts = try a.alloc(Command.Put, plan.puts.count());
        var evidence: store.IntentEvidence = .{};
        for (plan.puts.keys(), plan.puts.values(), puts) |key, value, *o| {
            evidence.include(try effectEvidence(a, key, value));
            o.* = .{ .key = try hexAlloc(a, key), .value = try hexAlloc(a, value) };
        }
        const deletes = try a.alloc([]const u8, plan.deletes.count());
        for (plan.deletes.keys(), deletes) |key, *o| {
            evidence.include(try effectEvidence(a, key, null));
            o.* = try hexAlloc(a, key);
        }
        return .{
            .puts = puts,
            .deletes = deletes,
            .reads = self.reads.items,
            .scans = self.scans.items,
            .carries_inherited_audience = evidence.inherited_audience,
            .carries_row_digests = evidence.row_digests,
            .carries_inherited_rows = evidence.inherited_rows,
            .carries_statement_audience = evidence.statement_audience,
        };
    }
};

pub fn inboxKeyAlloc(alloc: Allocator, notice: []const u8) ![]u8 {
    const prefix = store.familyPrefix(inbox_family);
    const d = valueDigest(notice);
    return std.mem.concat(alloc, u8, &.{ &prefix, &d });
}

pub const Outcome = enum { applied, conflict };

/// A physical effect selected by the primary after evaluating a command.
/// Keys and values use base64 on the standby wire.
pub const CommittedEffect = struct {
    key: []const u8,
    value: ?[]const u8 = null,
};

fn effectEvidence(a: Allocator, key: []const u8, value: ?[]const u8) !store.IntentEvidence {
    if (value) |bytes| if (std.mem.startsWith(u8, key, &store.familyPrefix(store.intent_family))) {
        return store.intentEvidence(a, key, bytes);
    };
    const statement = store.statementPublicationEffect(a, key, value) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidContextDependencyCommand,
    };
    return .{ .statement_audience = statement };
}

/// Decode once and check the complete reader requirement before publishing
/// any prefix of the plan, including deletions of cumulative audience keys.
const DecodedEffect = struct {
    key: []const u8,
    value: ?[]const u8 = null,

    fn apply(self: @This(), txn: anytype) !void {
        if (self.value) |value| return txn.put(self.key, value);
        txn.delete(self.key) catch |err| switch (@as(anyerror, err)) {
            error.NotFound => {},
            else => return err,
        };
    }
};

fn validateHexEffectKey(alloc: Allocator, hex: []const u8) !void {
    var local: [256]u8 = undefined;
    const len = hex.len / 2;
    const key = if (len <= local.len) local[0..len] else try alloc.alloc(u8, len);
    defer if (len > local.len) alloc.free(key);
    _ = std.fmt.hexToBytes(key, hex) catch return error.InvalidContextDependencyCommand;
    if (!contextEffectKey(key)) return error.InvalidContextDependencyCommand;
}

fn contextEffectKey(key: []const u8) bool {
    const kind = store.docScopedKind(key);
    return std.mem.startsWith(u8, key, &store.globalRootPrefix()) or
        std.mem.startsWith(u8, key, "\x00\x00__metadata__:context_dependency:") or
        kind == store.state_kind or kind == store.history_kind or
        kind == @import("context_notices.zig").shadow_kind;
}

fn base64Alloc(a: Allocator, raw: []const u8) ![]const u8 {
    const encoder = std.base64.standard.Encoder;
    return encoder.encode(try a.alloc(u8, encoder.calcSize(raw.len)), raw);
}

fn unbase64Alloc(a: Allocator, encoded: []const u8) ![]const u8 {
    const decoder = std.base64.standard.Decoder;
    const size = decoder.calcSizeForSlice(encoded) catch return error.InvalidContextDependencyCommand;
    const bytes = try a.alloc(u8, size);
    errdefer a.free(bytes);
    decoder.decode(bytes, encoded) catch return error.InvalidContextDependencyCommand;
    return bytes;
}

/// Run the primary's read-set checks just once and capture exactly the writes
/// it selected, including the receipt ring and any content-based outbox ack.
/// Effects are borrowed from the caller's arena and must be committed with
/// the transaction that produced them.
pub fn captureCommittedEffects(a: Allocator, txn: anytype, command: Command, effects: *std.ArrayListUnmanaged(CommittedEffect)) !Outcome {
    const Txn = @TypeOf(txn.*);
    var recording = struct {
        a: Allocator,
        txn: *Txn,
        effects: *std.ArrayListUnmanaged(CommittedEffect),

        fn get(self: *@This(), key: []const u8) ![]const u8 {
            return self.txn.get(key);
        }

        fn openCursor(self: *@This()) @typeInfo(@TypeOf(Txn.openCursor)).@"fn".return_type.? {
            return self.txn.openCursor();
        }

        fn put(self: *@This(), key: []const u8, value: []const u8) !void {
            if (!contextEffectKey(key)) return error.InvalidContextDependencyCommand;
            try self.txn.put(key, value);
            try self.effects.append(self.a, .{ .key = try base64Alloc(self.a, key), .value = try base64Alloc(self.a, value) });
        }

        fn delete(self: *@This(), key: []const u8) !void {
            if (!contextEffectKey(key)) return error.InvalidContextDependencyCommand;
            self.txn.delete(key) catch |err| switch (@as(anyerror, err)) {
                error.NotFound => {},
                else => return err,
            };
            try self.effects.append(self.a, .{ .key = try base64Alloc(self.a, key) });
        }
    }{ .a = a, .txn = txn, .effects = effects };
    return applyTxn(a, &recording, command);
}

/// Apply the primary-selected effects without re-evaluating a read set or
/// discovering new outbox work on the standby.
pub fn applyCommittedEffects(alloc: Allocator, txn: anytype, effects: []const CommittedEffect, allowed: store.IntentEvidence) !void {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const decoded = try a.alloc(DecodedEffect, effects.len);
    for (effects, decoded) |effect, *item| {
        const key = try unbase64Alloc(a, effect.key);
        if (!contextEffectKey(key)) return error.InvalidContextDependencyCommand;
        item.* = .{ .key = key, .value = if (effect.value) |value| try unbase64Alloc(a, value) else null };
        const evidence = try effectEvidence(a, key, item.value);
        if ((!allowed.row_digests and evidence.row_digests) or
            (!allowed.inherited_rows and evidence.inherited_rows) or
            (!allowed.statement_audience and evidence.statement_audience)) return error.InvalidContextDependencyCommand;
    }
    for (decoded) |item| try item.apply(txn);
}

/// Validate and apply a command inside a write transaction (`get`, `put`,
/// `delete`, `openCursor`). Deterministic: a conflicting read set writes
/// nothing.
pub fn applyTxn(alloc: Allocator, txn: anytype, command: Command) !Outcome {
    try command.validate();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    if (command.isInbox()) {
        for (command.inbox) |notice| {
            const key = try inboxKeyAlloc(a, notice);
            try txn.put(key, notice);
        }
        return .applied;
    }
    for (command.reads) |r| {
        const key = try unhexAlloc(a, r.key);
        const current: ?[]const u8 = txn.get(key) catch |err| blk: {
            if (@as(anyerror, err) != error.NotFound) return err;
            break :blk null;
        };
        const expected_absent = r.digest.len == 0;
        if (current == null) {
            if (!expected_absent) return .conflict;
            continue;
        }
        if (expected_absent) return .conflict;
        const hex = try hexAlloc(a, &valueDigest(current.?));
        if (!std.mem.eql(u8, hex, r.digest)) return .conflict;
    }
    for (command.scans) |s| {
        const lower = try unhexAlloc(a, s.lower);
        const upper = try unhexAlloc(a, s.upper);
        var h = Sha256.init(.{});
        var cursor = try txn.openCursor();
        defer cursor.close();
        var entry = try cursor.seekAtOrAfter(lower);
        while (entry) |e| {
            if (!std.mem.lessThan(u8, e.key, upper)) break;
            field(&h, e.key);
            field(&h, e.value);
            entry = try cursor.next();
        }
        var d: Digest = undefined;
        h.final(&d);
        if (!std.mem.eql(u8, try hexAlloc(a, &d), s.digest)) return .conflict;
    }
    const effects = try a.alloc(DecodedEffect, command.deletes.len + command.puts.len);
    var evidence: store.IntentEvidence = .{};
    for (command.deletes, effects[0..command.deletes.len]) |hex, *effect| {
        effect.* = .{ .key = try unhexAlloc(a, hex) };
        evidence.include(try effectEvidence(a, effect.key, null));
    }
    for (command.puts, effects[command.deletes.len..]) |p, *effect| {
        effect.* = .{ .key = try unhexAlloc(a, p.key), .value = try unhexAlloc(a, p.value) };
        evidence.include(try effectEvidence(a, effect.key, effect.value));
    }
    if (evidence.inherited_audience != command.carries_inherited_audience or
        evidence.row_digests != command.carries_row_digests or
        evidence.inherited_rows != command.carries_inherited_rows or
        evidence.statement_audience != command.carries_statement_audience) return error.InvalidContextDependencyCommand;
    for (effects) |effect| try effect.apply(txn);
    if (command.acks.len != 0) {
        // Each acknowledgement retires the earliest pending outbox entry with
        // its identity (replicas stage identical notices in the same order),
        // found through the identity index, and only while the pending count
        // it observed still holds: duplicates are no-ops on every replica.
        const notices_mod = @import("context_notices.zig");
        const Pending = struct { keys: std.ArrayListUnmanaged([]u8) = .empty, retired: usize = 0 };
        var by_identity = std.StringArrayHashMapUnmanaged(Pending).empty;
        var doomed = std.ArrayListUnmanaged([]u8).empty;
        for (command.acks) |raw| {
            const ack = try parseAck(raw);
            const entry = try by_identity.getOrPut(a, ack.identity_hex);
            if (!entry.found_existing) {
                entry.value_ptr.* = .{};
                const identity_bytes = try unhexAlloc(a, ack.identity_hex);
                const prefix = try std.mem.concat(a, u8, &.{ &store.familyPrefix(notices_mod.outbox_index_family), identity_bytes });
                var cursor = try txn.openCursor();
                defer cursor.close();
                var row = try cursor.seekAtOrAfter(prefix);
                while (row) |r| {
                    if (!std.mem.startsWith(u8, r.key, prefix)) break;
                    if (r.key.len == notices_mod.outbox_index_key_len) try entry.value_ptr.keys.append(a, try a.dupe(u8, r.key));
                    row = try cursor.next();
                }
            }
            const pending = entry.value_ptr;
            const remaining = pending.keys.items.len - pending.retired;
            if (remaining != ack.pending) continue;
            const index_key = pending.keys.items[pending.retired];
            pending.retired += 1;
            try doomed.append(a, index_key);
            try doomed.append(a, try a.dupe(u8, index_key[4 + 32 ..]));
        }
        for (doomed.items) |key| txn.delete(key) catch |err| {
            if (@as(anyerror, err) != error.NotFound) return err;
        };
    }
    for (command.rebuilds) |rebuild| {
        const key = try rebuildIntentKeyAlloc(a, rebuild);
        const value = try std.json.Stringify.valueAlloc(a, rebuild, .{});
        try txn.put(key, value);
    }
    // A short ring of recent receipts: a proposer that lost the race to a
    // concurrent proposal (the deferred host and a worker interleave) still
    // finds its own receipt behind the other one.
    const d = command.digest();
    const previous: []const u8 = txn.get(&last_applied_key) catch |err| switch (@as(anyerror, err)) {
        error.NotFound => "",
        else => return err,
    };
    const kept = @min(previous.len - previous.len % 32, (applied_receipts - 1) * 32);
    const ring = try std.mem.concat(a, u8, &.{ &d, previous[0..kept] });
    try txn.put(&last_applied_key, ring);
    return .applied;
}

/// Durable rebuild intent key for one (artifact, document) rebuild.
pub fn rebuildIntentKeyAlloc(alloc: Allocator, rebuild: Command.Rebuild) ![]u8 {
    var h = Sha256.init(.{});
    field(&h, rebuild.artifact);
    field(&h, rebuild.doc_key);
    var d: Digest = undefined;
    h.final(&d);
    const prefix = store.familyPrefix(rebuild_family);
    return std.mem.concat(alloc, u8, &.{ &prefix, &d });
}

/// Decode a stored rebuild intent (JSON of `Command.Rebuild`, hex fields).
pub fn decodeRebuildIntentAlloc(alloc: Allocator, value: []const u8) !struct { artifact: []u8, doc_key: []u8 } {
    const parsed = try record_reader.parseFromSlice(Command.Rebuild, alloc, value, .{ .allocate = .alloc_always });
    defer parsed.deinit();
    const artifact = try unhexAlloc(alloc, parsed.value.artifact);
    errdefer alloc.free(artifact);
    return .{ .artifact = artifact, .doc_key = try unhexAlloc(alloc, parsed.value.doc_key) };
}

/// Whether `command` was the last plan applied (read after the proposal
/// committed on the leader).
/// Receipts retained in the applied ring.
pub const applied_receipts: usize = 64;

pub fn wasApplied(alloc: Allocator, reader: store.Reader, command: Command) !bool {
    const value = (try reader.get(alloc, &last_applied_key)) orelse return false;
    defer alloc.free(value);
    const d = command.digest();
    var i: usize = 0;
    while (i + 32 <= value.len) : (i += 32) if (std.mem.eql(u8, value[i..][0..32], &d)) return true;
    return false;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const testing = std.testing;

const MemTxn = struct {
    s: *store.MemoryStore,
    fn get(self: *MemTxn, key: []const u8) ![]const u8 {
        for (self.s.map.items) |e| if (std.mem.eql(u8, e.key, key)) return e.value;
        return error.NotFound;
    }
    fn put(self: *MemTxn, key: []const u8, value: []const u8) !void {
        var plan = store.Plan.init(self.s.alloc);
        defer plan.deinit();
        try plan.put(key, value);
        try self.s.apply(&plan);
    }
    fn delete(self: *MemTxn, key: []const u8) !void {
        var plan = store.Plan.init(self.s.alloc);
        defer plan.deinit();
        try plan.delete(key);
        try self.s.apply(&plan);
    }
    const Entry = struct { key: []const u8, value: []const u8 };
    const Cursor = struct {
        s: *store.MemoryStore,
        i: usize = 0,
        fn seekAtOrAfter(self: *Cursor, lower: []const u8) !?Entry {
            while (self.i < self.s.map.items.len and std.mem.lessThan(u8, self.s.map.items[self.i].key, lower)) self.i += 1;
            return self.current();
        }
        fn next(self: *Cursor) !?Entry {
            self.i += 1;
            return self.current();
        }
        fn current(self: *Cursor) ?Entry {
            if (self.i >= self.s.map.items.len) return null;
            const e = self.s.map.items[self.i];
            return .{ .key = e.key, .value = e.value };
        }
        fn close(_: *Cursor) void {}
    };
    fn openCursor(self: *MemTxn) !Cursor {
        return .{ .s = self.s };
    }
};

fn memGet(s: *store.MemoryStore, key: []const u8) ?[]const u8 {
    for (s.map.items) |e| if (std.mem.eql(u8, e.key, key)) return e.value;
    return null;
}

test "replicated read sets reject conflicting observations from a live probe" {
    const alloc = testing.allocator;
    var memory = store.MemoryStore{ .alloc = alloc };
    defer memory.deinit();
    var txn = MemTxn{ .s = &memory };
    var recorder = Recorder.init(alloc, memory.reader());
    defer recorder.deinit();
    const reader = recorder.reader();

    // A page captured the first value before the live probe ran. Accepting
    // the second value could validate a mixed plan if the first returns.
    try recorder.recordRead("row", "first");
    try txn.put("row", "first");
    try testing.expectEqualStrings("first", (try reader.view("row")).?);
    try testing.expectEqual(@as(usize, 1), reader.readCount());
    try txn.put("row", "second");
    try testing.expectError(error.ContextDependencyConflict, reader.view("row"));
    try txn.delete("row");
    try testing.expectError(error.ContextDependencyConflict, reader.view("row"));
    try testing.expect(try reader.view("absent") == null);
    try txn.put("absent", "");
    try testing.expectError(error.ContextDependencyConflict, reader.view("absent"));
}

test "replicas apply leader plans identically and reject stale read sets" {
    const alloc = testing.allocator;
    var leader = store.MemoryStore{ .alloc = alloc };
    defer leader.deinit();
    var follower = store.MemoryStore{ .alloc = alloc };
    defer follower.deinit();
    for ([_]*store.MemoryStore{ &leader, &follower }) |s| {
        var seed = store.Plan.init(alloc);
        defer seed.deinit();
        try seed.put("a", "1");
        try seed.put("b1", "x");
        try seed.put("b2", "y");
        try s.apply(&seed);
    }
    // Plan on the leader: read `a`, scan `b*` (stopping after one entry).
    var recorder = Recorder.init(alloc, leader.reader());
    defer recorder.deinit();
    const r = recorder.reader();
    const a_value = (try r.get(alloc, "a")).?;
    alloc.free(a_value);
    const First = struct {
        fn visit(_: *anyopaque, _: []const u8, _: []const u8) anyerror!bool {
            return false;
        }
    };
    var dummy: u8 = 0;
    try r.scan("b", "c", .{ .ptr = &dummy, .visit_fn = First.visit });
    var plan = store.Plan.init(alloc);
    defer plan.deinit();
    try plan.put("z", "planned");
    try plan.delete("b1");
    const command = try recorder.commandAlloc(&plan);
    try command.validate();
    // A later change outside the read set (b2, after the early stop) does
    // not conflict; both replicas apply identically.
    for ([_]*store.MemoryStore{ &leader, &follower }) |s| {
        var change = store.Plan.init(alloc);
        defer change.deinit();
        try change.put("b2", "changed");
        try s.apply(&change);
        var txn = MemTxn{ .s = s };
        try testing.expectEqual(Outcome.applied, try applyTxn(alloc, &txn, command));
        try testing.expect(try wasApplied(alloc, s.reader(), command));
        try testing.expectEqualStrings("planned", memGet(s, "z").?);
        try testing.expect(memGet(s, "b1") == null);
    }
    // Same plan again: `b1` is gone, so the scanned range no longer matches.
    var again = MemTxn{ .s = &follower };
    try testing.expectEqual(Outcome.conflict, try applyTxn(alloc, &again, command));
    // Inbox appends are keyed by notice digest (redelivery is idempotent).
    const inbox = Command{ .inbox = &.{ "n1", "n1", "n2" } };
    try inbox.validate();
    try testing.expectEqual(Outcome.applied, try applyTxn(alloc, &again, inbox));
    try testing.expectEqual(@as(usize, 2), follower.countPrefix(&store.familyPrefix(inbox_family)));
    try testing.expectError(error.InvalidContextDependencyCommand, (Command{}).validate());
}

test "context dependency commands carry hex rebuilds on plans only" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Ref = struct { artifact_name: []const u8, doc_key: []const u8 };
    const rebuilds = try rebuildsAlloc(a, @as([]const Ref, &.{.{ .artifact_name = "brief", .doc_key = "person:\x001" }}));
    const plan: Command = .{ .deletes = &.{"aa"}, .rebuilds = rebuilds };
    try plan.validate();
    const decoded = try decodeRebuildAlloc(a, plan.rebuilds[0]);
    try std.testing.expectEqualStrings("brief", decoded.artifact);
    try std.testing.expectEqualStrings("person:\x001", decoded.doc_key);
    // Survives the JSON wire the host proposes.
    const encoded = try std.json.Stringify.valueAlloc(a, plan, .{});
    const parsed = try std.json.parseFromSliceLeaky(Command, a, encoded, .{});
    try std.testing.expectEqualStrings(rebuilds[0].doc_key, parsed.rebuilds[0].doc_key);
    // Inbox appends never journal; rebuilds must be hex.
    try std.testing.expectError(error.InvalidContextDependencyCommand, (Command{ .inbox = &.{"n"}, .rebuilds = rebuilds }).validate());
    try std.testing.expectError(error.InvalidContextDependencyCommand, (Command{ .deletes = &.{"aa"}, .rebuilds = &.{.{ .artifact = "zz", .doc_key = "00" }} }).validate());
}

test "statement audience and empty coverage intents require exact replay at the owner and standby" {
    const alloc = testing.allocator;
    const key = try store.intentKeyAlloc(alloc, "doc", "summary");
    defer alloc.free(key);
    try testing.expectError(error.InvalidContextIntent, store.intentEvidence(alloc, key, "{\"statement_coverage\":false}"));
    const marker = try (store.StatementAudience{ .source_id = 10, .sql_table_id = 3 }).encode(alloc);
    defer alloc.free(marker);
    const membership = try std.json.Stringify.valueAlloc(alloc, .{ .inherited_source_table_ids = &[_][]const u8{marker} }, .{});
    defer alloc.free(membership);
    for ([_][]const u8{ "{\"statement_coverage\":true}", membership }, 0..) |intent, index| {
        var replica = store.MemoryStore{ .alloc = alloc };
        defer replica.deinit();
        var recorder = Recorder.init(alloc, replica.reader());
        defer recorder.deinit();
        var plan = store.Plan.init(alloc);
        defer plan.deinit();
        try plan.put(key, intent);
        const command = try recorder.commandAlloc(&plan);
        try command.validate();
        try testing.expect(command.requiresExactReplay() and command.carries_statement_audience);
        try testing.expectEqual(index == 1, command.carries_inherited_audience);
        var downgraded = command;
        downgraded.carries_statement_audience = false;
        try testing.expect(!std.mem.eql(u8, &command.digest(), &downgraded.digest()));
        var txn: MemTxn = .{ .s = &replica };
        try testing.expectError(error.InvalidContextDependencyCommand, applyTxn(alloc, &txn, downgraded));
        try testing.expect(memGet(&replica, key) == null);
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        var effects: std.ArrayListUnmanaged(CommittedEffect) = .empty;
        try testing.expectEqual(Outcome.applied, try captureCommittedEffects(arena.allocator(), &txn, command, &effects));
        var standby = store.MemoryStore{ .alloc = alloc };
        defer standby.deinit();
        var standby_txn: MemTxn = .{ .s = &standby };
        try testing.expectError(error.InvalidContextDependencyCommand, applyCommittedEffects(alloc, &standby_txn, effects.items, .{ .row_digests = true, .inherited_rows = true }));
        try testing.expect(memGet(&standby, key) == null);
        try applyCommittedEffects(alloc, &standby_txn, effects.items, .{ .statement_audience = true });
        try testing.expectEqualStrings(intent, memGet(&standby, key).?);
    }
}

test "statement audience history and cumulative effects require exact replay at the owner and standby" {
    const alloc = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const marker = try (store.StatementAudience{ .source_id = 10, .sql_table_id = 3 }).encode(a);
    const prefix = store.publication_audience_prefix ++ "summary\x00\x00";
    const membership = try std.mem.concat(a, u8, &.{ prefix, marker });
    const covered = prefix ++ "covered:v1:srv:10";
    const history = try store.historyKeyAlloc(a, "doc", "summary", 1);
    const state = try store.stateKeyAlloc(a, "doc", "summary");
    var manifest: store.Manifest = .{
        .version = 1,
        .generation = 1,
        .input_fingerprint = @splat(1),
        .config_digest = @splat(2),
        .output_digest = @splat(3),
        .frontier = "{\"srv:10\":\"\"}",
    };
    const ordinary = try store.encodeManifestAlloc(a, manifest);
    manifest.inherited_source_table_ids = &.{ "srv:10", marker };
    const selected = try store.encodeManifestAlloc(a, manifest);
    for ([_]DecodedEffect{
        .{ .key = history, .value = ordinary },
        .{ .key = prefix ++ "srv:10", .value = "" },
        .{ .key = history, .value = selected },
        .{ .key = membership, .value = "" },
        .{ .key = covered, .value = "" },
        .{ .key = membership },
        .{ .key = covered },
    }, 0..) |item, index| {
        const marked = index >= 2;
        var primary = store.MemoryStore{ .alloc = alloc };
        defer primary.deinit();
        var standby = store.MemoryStore{ .alloc = alloc };
        defer standby.deinit();
        var txn = MemTxn{ .s = &primary };
        var replay = MemTxn{ .s = &standby };
        var recorder = Recorder.init(alloc, primary.reader());
        defer recorder.deinit();
        var plan = store.Plan.init(alloc);
        defer plan.deinit();
        try plan.put(state, "published");
        if (item.value) |value| {
            try plan.put(item.key, value);
        } else {
            try txn.put(item.key, "");
            try replay.put(item.key, "");
            try plan.delete(item.key);
        }
        const command = try recorder.commandAlloc(&plan);
        try testing.expectEqual(marked, command.carries_statement_audience);
        try testing.expectEqual(marked, command.requiresExactReplay());
        if (marked) {
            var unmarked = command;
            unmarked.carries_statement_audience = false;
            try testing.expectError(error.InvalidContextDependencyCommand, applyTxn(alloc, &txn, unmarked));
            try testing.expect(memGet(&primary, state) == null);
            try testing.expectEqual(item.value == null, memGet(&primary, item.key) != null);
        }
        var effects: std.ArrayListUnmanaged(CommittedEffect) = .empty;
        try testing.expectEqual(Outcome.applied, try captureCommittedEffects(a, &txn, command, &effects));
        if (marked) {
            try testing.expectError(error.InvalidContextDependencyCommand, applyCommittedEffects(alloc, &replay, effects.items, .{}));
            try testing.expect(memGet(&standby, state) == null);
            try testing.expectEqual(item.value == null, memGet(&standby, item.key) != null);
        }
        try applyCommittedEffects(alloc, &replay, effects.items, .{ .statement_audience = marked });
        try testing.expectEqualStrings("published", memGet(&standby, state).?);
        try testing.expectEqualDeep(item.value, memGet(&standby, item.key));
        try testing.expect(try wasApplied(alloc, standby.reader(), command));
    }
}

test "statement audience replay rejects malformed history and cumulative identities even when marked" {
    const alloc = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const history = try store.historyKeyAlloc(a, "doc", "summary", 1);
    const prefix = store.publication_audience_prefix ++ "summary\x00\x00";
    const marker = try (store.StatementAudience{ .source_id = 10, .sql_table_id = 3 }).encode(a);
    const mixed = try std.json.Stringify.valueAlloc(a, .{
        .format = 2,
        .inherited_source_table_ids = &[_][]const u8{ "srv:10", marker },
        .inherited_rows = &.{.{ .table_id = "srv:10", .key = "row", .row_digest = "sha256:1212121212121212121212121212121212121212121212121212121212121212" }},
    }, .{});
    var memory = store.MemoryStore{ .alloc = alloc };
    defer memory.deinit();
    var txn = MemTxn{ .s = &memory };
    for ([_]DecodedEffect{
        .{ .key = history, .value = "{\"format\":2,\"inherited_source_table_ids\":[\"statement:v1:bad\"]}" },
        .{ .key = history, .value = mixed },
        .{ .key = prefix ++ "statement:v1:bad", .value = "" },
        .{ .key = prefix ++ "covered:v1:other", .value = "" },
        .{ .key = prefix ++ "covered:v1:srv:10", .value = "invalid" },
    }) |item| {
        const command: Command = .{
            .puts = &.{.{ .key = try hexAlloc(a, item.key), .value = try hexAlloc(a, item.value.?) }},
            .carries_statement_audience = true,
        };
        try testing.expectError(error.InvalidContextDependencyCommand, applyTxn(alloc, &txn, command));
        const effect: CommittedEffect = .{ .key = try base64Alloc(a, item.key), .value = try base64Alloc(a, item.value.?) };
        try testing.expectError(error.InvalidContextDependencyCommand, applyCommittedEffects(alloc, &txn, &.{effect}, .{ .statement_audience = true }));
        try testing.expect(memGet(&memory, item.key) == null);
    }
}

test "context dependency commands fence inherited publication intent bytes" {
    const alloc = testing.allocator;
    var source = store.MemoryStore{ .alloc = alloc };
    defer source.deinit();
    var replica = store.MemoryStore{ .alloc = alloc };
    defer replica.deinit();
    var recorder = Recorder.init(alloc, source.reader());
    defer recorder.deinit();
    var plan = store.Plan.init(alloc);
    defer plan.deinit();
    const key = try store.intentKeyAlloc(alloc, "doc", "summary");
    defer alloc.free(key);
    const inherited_intent =
        \\{"inherited_source_table_ids":["srv:10"],"inherited_rows":[{"table_id":"srv:10","key":"row","row_digest":"sha256:1212121212121212121212121212121212121212121212121212121212121212"}],"inputs":[{"row_digest":"abababababababababababababababababababababababababababababababab"}]}
    ;
    try plan.put(key, inherited_intent);
    const command = try recorder.commandAlloc(&plan);
    try testing.expect(command.carries_inherited_audience);
    try testing.expect(command.carries_row_digests);
    try testing.expect(command.carries_inherited_rows);

    var downgraded = command;
    downgraded.carries_inherited_audience = false;
    const legacy = try std.json.Stringify.valueAlloc(alloc, downgraded, .{});
    defer alloc.free(legacy);
    try testing.expect(std.mem.indexOf(u8, legacy, "carries_inherited_audience") == null);
    try testing.expect(!std.mem.eql(u8, &command.digest(), &downgraded.digest()));
    var txn: MemTxn = .{ .s = &replica };
    try testing.expectError(error.InvalidContextDependencyCommand, applyTxn(alloc, &txn, downgraded));
    downgraded = command;
    downgraded.carries_row_digests = false;
    try testing.expect(!std.mem.eql(u8, &command.digest(), &downgraded.digest()));
    try testing.expectError(error.InvalidContextDependencyCommand, applyTxn(alloc, &txn, downgraded));
    downgraded = command;
    downgraded.carries_inherited_rows = false;
    try testing.expect(!std.mem.eql(u8, &command.digest(), &downgraded.digest()));
    try testing.expectError(error.InvalidContextDependencyCommand, applyTxn(alloc, &txn, downgraded));
    try testing.expect(memGet(&replica, key) == null);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var effects: std.ArrayListUnmanaged(CommittedEffect) = .empty;
    try testing.expectEqual(Outcome.applied, try captureCommittedEffects(arena.allocator(), &txn, command, &effects));
    try testing.expectEqualStrings(inherited_intent, memGet(&replica, key).?);
    try testing.expect(try wasApplied(alloc, replica.reader(), command));

    var standby = store.MemoryStore{ .alloc = alloc };
    defer standby.deinit();
    var standby_txn: MemTxn = .{ .s = &standby };
    try testing.expectError(error.InvalidContextDependencyCommand, applyCommittedEffects(alloc, &standby_txn, effects.items, .{ .row_digests = true }));
    try testing.expect(memGet(&standby, key) == null);
    try applyCommittedEffects(alloc, &standby_txn, effects.items, .{ .row_digests = true, .inherited_rows = true });
    try testing.expectEqualStrings(inherited_intent, memGet(&standby, key).?);
}

test "stamped context effects confine plan writes to dependency keys without restricting read evidence" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const keys = @import("../../internal_keys.zig");
    const notices = @import("context_notices.zig");
    var doc: [264]u8 = @splat('x');
    doc[3] = 0;
    const notice = notices.outboxKey(7, 1);
    const index = notices.outboxIndexKey(@splat(1), &notice);
    const reserved = keys.globalReplayPrefix(.statement_timeline) ++ [_]u8{0};
    const foreign = try hexAlloc(a, &reserved);
    for ([_][]const u8{
        try store.stateKeyAlloc(a, &doc, "brief"),
        try store.historyKeyAlloc(a, &doc, "brief", 1),
        try notices.shadowKeyAlloc(a, &doc),
        try store.subscriptionKeyAlloc(a, @splat(2), @splat(3), "brief", &doc),
        &notice,
        &index,
        try inboxKeyAlloc(a, "notice"),
        "\x00\x00__metadata__:context_dependency:host",
        "\x00\x00__metadata__:context_dependency:reconcile_generation",
        "\x00\x00__metadata__:context_dependency:generated_pending:follower",
    }) |key| {
        const encoded = try hexAlloc(a, key);
        var plan: Command = .{ .reads = &.{.{ .key = foreign }}, .puts = &.{.{ .key = encoded, .value = "00" }} };
        try plan.validate();
        try plan.validateStampedEffects(testing.allocator);
        plan.puts = &.{};
        plan.deletes = &.{encoded};
        try plan.validateStampedEffects(testing.allocator);
    }
    for ([_][]const u8{
        &reserved,
        try keys.embeddingArtifactKeyForDocumentAlloc(a, &doc, "dense"),
        "\x00\x00__metadata__:context_dependency_other:host",
    }) |key| {
        const encoded = try hexAlloc(a, key);
        var plan: Command = .{ .puts = &.{.{ .key = encoded, .value = "00" }} };
        try plan.validate();
        try testing.expectError(error.InvalidContextDependencyCommand, plan.validateStampedEffects(testing.allocator));
        plan.puts = &.{};
        plan.deletes = &.{encoded};
        try testing.expectError(error.InvalidContextDependencyCommand, plan.validateStampedEffects(testing.allocator));
    }
}

test "standby context effects preserve the selected plan and its receipt without rechecking the source" {
    const alloc = testing.allocator;
    var primary = store.MemoryStore{ .alloc = alloc };
    defer primary.deinit();
    var standby = store.MemoryStore{ .alloc = alloc };
    defer standby.deinit();
    const key = try store.stateKeyAlloc(alloc, "doc", "summary");
    defer alloc.free(key);
    const stale = try store.stateKeyAlloc(alloc, "doc", "retired");
    defer alloc.free(stale);
    var primary_txn: MemTxn = .{ .s = &primary };
    var standby_txn: MemTxn = .{ .s = &standby };
    try primary_txn.put(key, "expected input");
    try standby_txn.put(key, "different local input");
    try standby_txn.put(stale, "previously mirrored value");
    var recorder = Recorder.init(alloc, primary.reader());
    defer recorder.deinit();
    const prior = (try recorder.reader().get(alloc, key)).?;
    defer alloc.free(prior);
    var plan = store.Plan.init(alloc);
    defer plan.deinit();
    try plan.put(key, "selected value");
    try plan.delete(stale);
    const command = try recorder.commandAlloc(&plan);

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var effects: std.ArrayListUnmanaged(CommittedEffect) = .empty;
    try testing.expectEqual(Outcome.applied, try captureCommittedEffects(arena.allocator(), &primary_txn, command, &effects));
    try testing.expectEqual(Outcome.conflict, try applyTxn(alloc, &standby_txn, command));
    try applyCommittedEffects(alloc, &standby_txn, effects.items, .{});
    try testing.expectEqualStrings("selected value", memGet(&standby, key).?);
    try testing.expect(memGet(&standby, stale) == null);
    try testing.expect(try wasApplied(alloc, standby.reader(), command));

    var rejected: std.ArrayListUnmanaged(CommittedEffect) = .empty;
    try testing.expectEqual(Outcome.conflict, try captureCommittedEffects(arena.allocator(), &primary_txn, command, &rejected));
    try testing.expectEqual(@as(usize, 0), rejected.items.len);
    const forged_key = try base64Alloc(arena.allocator(), "a normal document key");
    try testing.expectError(error.InvalidContextDependencyCommand, applyCommittedEffects(alloc, &standby_txn, &.{.{ .key = forged_key }}, .{}));
}

test "outbox acknowledgements use replicated identity, one occurrence each" {
    const alloc = testing.allocator;
    const notices_mod = @import("context_notices.zig");
    var leader = store.MemoryStore{ .alloc = alloc };
    defer leader.deinit();
    var follower = store.MemoryStore{ .alloc = alloc };
    defer follower.deinit();
    const notice: notices_mod.Notice = .{ .dependent_table_id = "srv:2", .artifact = "brief", .source_name = "peers", .source_table_id = "srv:1", .key = "org:acme", .spec = @splat(1), .tuple = @splat(2), .change = .member_changed, .refresh = .{}, .sequence = 0 };
    // Replicas stage the same two (identical) notices in the same order but
    // with different local sequences.
    var leader_values: [2][]u8 = undefined;
    for ([_]*store.MemoryStore{ &leader, &follower }, [_]u64{ 10, 9000 }) |s, base| {
        var plan = store.Plan.init(alloc);
        defer plan.deinit();
        for (0..2) |i| {
            var n = notice;
            n.sequence = base + i;
            const value = try notices_mod.encodeNoticeAlloc(alloc, n);
            try notices_mod.planPutOutbox(alloc, &plan, notices_mod.outboxKey(n.sequence, 0), value);
            if (s == &leader) leader_values[i] = value else alloc.free(value);
        }
        try s.apply(&plan);
    }
    defer for (leader_values) |v| alloc.free(v);
    const outbox = store.familyPrefix(notices_mod.outbox_family);
    const index = store.familyPrefix(notices_mod.outbox_index_family);
    // The leader delivered its first entry: one ack retires exactly one
    // occurrence on every replica, whatever its local sequence.
    const ack = try ackAlloc(alloc, leader_values[0], 2);
    defer alloc.free(ack);
    for ([_]*store.MemoryStore{ &leader, &follower }) |s| {
        var txn = MemTxn{ .s = s };
        try testing.expectEqual(Outcome.applied, try applyTxn(alloc, &txn, .{ .acks = &.{ack} }));
        try testing.expectEqual(@as(usize, 1), s.countPrefix(&outbox));
        try testing.expectEqual(@as(usize, 1), s.countPrefix(&index));
    }
    // The earliest occurrence went first: the leader keeps its second entry.
    try testing.expect(memGet(&leader, &notices_mod.outboxKey(11, 0)) != null);
    try testing.expect(memGet(&follower, &notices_mod.outboxKey(9001, 0)) != null);
    // A duplicate of the same acknowledgement (a retried proposal) retires
    // nothing: the undelivered second entry survives on every replica.
    for ([_]*store.MemoryStore{ &leader, &follower }) |s| {
        var txn = MemTxn{ .s = s };
        _ = try applyTxn(alloc, &txn, .{ .acks = &.{ack} });
        try testing.expectEqual(@as(usize, 1), s.countPrefix(&outbox));
        try testing.expectEqual(@as(usize, 1), s.countPrefix(&index));
    }
    // The second entry's own acknowledgement drains both.
    const second = try ackAlloc(alloc, leader_values[1], 1);
    defer alloc.free(second);
    for ([_]*store.MemoryStore{ &leader, &follower }) |s| {
        var txn = MemTxn{ .s = s };
        _ = try applyTxn(alloc, &txn, .{ .acks = &.{second} });
        try testing.expectEqual(@as(usize, 0), s.countPrefix(&outbox));
        try testing.expectEqual(@as(usize, 0), s.countPrefix(&index));
    }
    // Acknowledgements must carry their observed pending count.
    try testing.expectError(error.InvalidContextDependencyCommand, parseAck("ab"));
    try testing.expectError(error.InvalidContextDependencyCommand, (Command{ .acks = &.{"0000000000000000000000000000000000000000000000000000000000000000"} }).validate());
}

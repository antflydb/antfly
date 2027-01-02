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

//! Durable replay receipts shared by local storage and replication adapters.
//! The caller owns apply admission and commits these KV writes atomically with
//! mutations. Raft entry identity and HA LSN remain separate progress domains.
const std = @import("std");
const Allocator = std.mem.Allocator;
const docstore_mod = @import("../docstore.zig");
const internal_keys = @import("../internal_keys.zig");
pub const OrderedApplyReceipt = @import("types.zig").OrderedApplyReceipt;

const policy = @import("mutation_admission.zig");
const outbox = @import("durable_outbox.zig");
pub const ClientKey = [internal_keys.client_receipt_prefix.len + @sizeOf(policy.Digest)]u8;

pub fn clientKey(client: policy.ClientReceipt) ClientKey {
    return internal_keys.client_receipt_prefix ++ client.key;
}

/// Client retries are independent of replaying an ordered position. Never
/// rotate this entry when a different client or a new leader makes progress.
pub fn clientHistory(alloc: Allocator, store: *docstore_mod.DocStore, client: policy.ClientReceipt) !policy.History {
    const bytes = store.get(alloc, &clientKey(client)) catch |err| switch (err) {
        error.NotFound => return .absent,
        else => return err,
    };
    defer alloc.free(bytes);
    return (try decodeClientMarker(bytes)).history;
}

/// Read the marker through the same transaction that supplied the observed
/// timeline. A second store lookup would race replacement and ordered apply.
pub fn clientHistoryTxn(txn: anytype, key: policy.Digest) !policy.History {
    return (try clientRecordTxn(txn, key)).history;
}

fn clientRecordTxn(txn: anytype, key: policy.Digest) !ClientRecord {
    const physical: ClientKey = internal_keys.client_receipt_prefix ++ key;
    const bytes = txn.get(&physical) catch |err| switch (err) {
        error.NotFound => return .{ .history = .absent },
        else => return err,
    };
    return decodeClientMarker(bytes);
}

const history_len = @sizeOf(policy.History.Bytes);
const OutboxId = outbox.Id;
const Link = enum(u8) { batch = 1, batch_and_replay = 2 };
const batch_end = history_len + 1 + @sizeOf(OutboxId);
const replay_end = batch_end + @sizeOf(OutboxId);
const checksum_len = @sizeOf(u32);
const Checksum = @import("antfly_hash").Crc32;

const ClientRecord = struct {
    history: policy.History,
    batch: ?OutboxId = null,
    replay: ?OutboxId = null,
};

fn decodeClientMarker(bytes: []const u8) !ClientRecord {
    if (bytes.len != history_len and bytes.len != batch_end + checksum_len and bytes.len != replay_end + checksum_len)
        return error.CorruptOutcomeMarker;
    const history = try policy.History.decode(bytes[0..history_len].*);
    if (history != .committed and history != .rejected) return error.CorruptOutcomeMarker;
    if (bytes.len == history_len) return .{ .history = history };
    const end = bytes.len - checksum_len;
    const expected: Link = if (end == replay_end) .batch_and_replay else .batch;
    if (history != .committed or bytes[history_len] != @backingInt(expected) or
        std.mem.readInt(u32, bytes[end..][0..checksum_len], .little) != Checksum.hash(bytes[0..end]))
        return error.CorruptOutcomeMarker;
    return .{
        .history = history,
        .batch = bytes[history_len + 1 .. batch_end].*,
        .replay = if (end == replay_end) bytes[batch_end..replay_end].* else null,
    };
}

pub const ClientObservation = struct {
    history: policy.History,
    durability: enum { unlinked, pending, confirmed } = .unlinked,
};

fn pendingOutbox(txn: anytype, kind: outbox.Kind, id: OutboxId) !bool {
    _ = txn.get(&outbox.keyFor(kind, id)) catch |err| switch (err) {
        error.NotFound => return false,
        else => return err,
    };
    return true;
}

/// Only the original publisher stores these links. Both outbox keys are
/// installed with the marker and retired after their own remote gate.
/// Observe all three at one cut, including after a crash during retirement.
pub fn observeClient(store: *docstore_mod.DocStore, client: policy.ClientReceipt) !ClientObservation {
    var txn = try store.beginReadTxn();
    defer txn.abort();
    const record = try clientRecordTxn(&txn, client.key);
    const batch = record.batch orelse return .{ .history = record.history };
    const pending = try pendingOutbox(&txn, .batch, batch) or
        (record.replay != null and try pendingOutbox(&txn, .replay, record.replay.?));
    return .{ .history = record.history, .durability = if (pending) .pending else .confirmed };
}

pub const ClientMarker = struct {
    key: ClientKey = undefined,
    value: [replay_end + checksum_len]u8 = undefined,

    pub fn bind(self: *ClientMarker, client: policy.ClientReceipt, rejection: ?policy.Rejection) docstore_mod.KVPair {
        const result: policy.History = if (rejection) |reason|
            .{ .rejected = .{ .fingerprint = client.digest, .reason = reason } }
        else
            .{ .committed = client.digest };
        self.key = clientKey(client);
        self.value[0..history_len].* = result.encode();
        return .{ .key = &self.key, .value = self.value[0..history_len] };
    }

    pub fn bindCommit(self: *ClientMarker, client: policy.ClientReceipt, batch_key: ?[]const u8, replay_key: ?[]const u8) !docstore_mod.KVPair {
        const plain = self.bind(client, null);
        const batch = batch_key orelse return plain;
        self.value[history_len] = @backingInt(if (replay_key == null) Link.batch else Link.batch_and_replay);
        self.value[history_len + 1 .. batch_end].* = try outbox.idFor(batch, .batch);
        const end: usize = if (replay_key) |replay| blk: {
            self.value[batch_end..replay_end].* = try outbox.idFor(replay, .replay);
            break :blk replay_end;
        } else batch_end;
        std.mem.writeInt(u32, self.value[end..][0..checksum_len], Checksum.hash(self.value[0..end]), .little);
        return .{ .key = &self.key, .value = self.value[0 .. end + checksum_len] };
    }
};

pub const ordered_apply_receipt_value_len = 2 * @sizeOf(u64);

pub fn orderedApplyReceiptWrite(
    identity: OrderedApplyReceipt,
    value_buf: *[ordered_apply_receipt_value_len]u8,
) docstore_mod.KVPair {
    std.mem.writeInt(u64, value_buf[0..8], identity.term, .little);
    std.mem.writeInt(u64, value_buf[8..16], identity.index, .little);
    return .{
        .key = internal_keys.ordered_document_applied_entry_key[0..],
        .value = value_buf[0..],
    };
}

pub fn readOrderedApplyReceipt(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
) !?OrderedApplyReceipt {
    const raw = store.get(alloc, internal_keys.ordered_document_applied_entry_key[0..]) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    defer alloc.free(raw);
    return try decodeOrderedReceipt(raw);
}

/// Borrow only until decoding finishes; another transaction read may reuse it.
pub fn readOrderedApplyReceiptTxn(txn: anytype) !?OrderedApplyReceipt {
    const raw = txn.get(&internal_keys.ordered_document_applied_entry_key) catch |err| {
        if (err == error.NotFound) return null;
        return err;
    };
    return try decodeOrderedReceipt(raw);
}

fn decodeOrderedReceipt(raw: []const u8) !OrderedApplyReceipt {
    if (raw.len != ordered_apply_receipt_value_len) return error.CorruptOrderedApplyReceipt;
    const identity: OrderedApplyReceipt = .{
        .term = std.mem.readInt(u64, raw[0..8], .little),
        .index = std.mem.readInt(u64, raw[8..16], .little),
    };
    if (identity.term == 0 or identity.index == 0) return error.CorruptOrderedApplyReceipt;
    return identity;
}

pub const visibility = @import("../statement_range.zig");

/// Call before staging user effects in the same primary transaction. A
/// duplicate has no effects. Once activated, every ordered operation must
/// participate, so a skipped legacy receipt cannot extend the timeline.
pub fn stageVisibility(txn: anytype, entry: visibility.Entry, command: visibility.Command) !OrderedApplyDisposition {
    return stageCommand(txn, entry, command, null);
}

fn stageCommand(txn: anytype, entry: visibility.Entry, command: visibility.Command, successor: ?*const visibility.SuccessorRecord) !OrderedApplyDisposition {
    const marker = OrderedApplyReceipt{ .term = entry.term, .index = entry.index };
    const prior = try readOrderedApplyReceiptTxn(txn);
    if (try orderedApplyDisposition(prior, marker) == .already_applied) {
        try visibility.verifyHead(txn, entry.owner, prior.?);
        if (command == .baseline) try visibility.verifyInstall(txn, entry, command.baseline, successor);
        return .already_applied;
    }
    if (prior) |last| {
        if (entry.term < last.term or last.index != entry.predecessor)
            return error.InvalidTimelinePosition;
    } else if (command != .baseline or entry.predecessor != 0) return error.MissingTimelineBaseline;
    try visibility.stage(txn, entry, command, successor);
    return writeMarker(txn, marker);
}

pub fn stageSeal(txn: anytype, entry: visibility.Entry, prior_term: u64, action: visibility.SealAction, seal: visibility.SourceSeal) !OrderedApplyDisposition {
    const marker = OrderedApplyReceipt{ .term = entry.term, .index = entry.index };
    const prior = (try readOrderedApplyReceiptTxn(txn)) orelse return error.MissingTimelineBaseline;
    const disposition = try orderedApplyDisposition(prior, marker);
    // The Raft delegate verified the exact persisted command identity
    // before dispatch. A crash can leave the native head several commands
    // ahead of its watermark, even past a release and a new prepare. Do
    // not require the later head to be drained or hold this old seal.
    if (prior.index > marker.index) {
        if (prior.term < marker.term) return error.InvalidTimelinePosition;
        try visibility.verifyHead(txn, entry.owner, prior);
        return .already_applied;
    }
    try visibility.stageSeal(txn, entry, prior_term, action, seal, disposition == .already_applied);
    if (disposition == .already_applied) return disposition;
    return writeMarker(txn, marker);
}

/// Only called during a fenced cutover after validating the complete
/// source cover. A retained receiver must name its own parent explicitly.
/// Never adopt a remote receipt as the local ordered cursor.
pub fn stageSuccessor(txn: anytype, entry: visibility.Entry, bounds: [32]u8, parents: []const visibility.Progress, receiver: visibility.Receiver) !OrderedApplyDisposition {
    const floor = try visibility.successorFloor(entry.owner, parents);
    const record = try visibility.successorRecord(entry, bounds, parents, receiver);
    const slot = switch (receiver) {
        .split_destination => return stageCommand(txn, entry, .{ .baseline = floor }, &record),
        .split_source, .merge_producer => @as(usize, 0),
        .retained => |ordinal| ordinal,
    };
    const parent = parents[slot];
    if (entry.predecessor != parent.position.index) return error.InvalidTimelinePosition;
    const marker = OrderedApplyReceipt{ .term = entry.term, .index = entry.index };
    const prior = (try readOrderedApplyReceiptTxn(txn)) orelse return error.MissingTimelineBaseline;
    if (try orderedApplyDisposition(prior, marker) == .already_applied) {
        try visibility.verifyHead(txn, entry.owner, prior);
        try visibility.verifyInstall(txn, entry, floor, &record);
        return .already_applied;
    }
    try visibility.rebindParent(txn, entry, parent, floor, &record);
    return writeMarker(txn, marker);
}

fn writeMarker(txn: anytype, marker: OrderedApplyReceipt) !OrderedApplyDisposition {
    var buf: [ordered_apply_receipt_value_len]u8 = undefined;
    const write = orderedApplyReceiptWrite(marker, &buf);
    try txn.put(write.key, write.value);
    return .apply;
}

pub const OrderedApplyDisposition = enum { apply, already_applied };

pub fn orderedApplyDisposition(
    persisted: ?OrderedApplyReceipt,
    incoming: OrderedApplyReceipt,
) !OrderedApplyDisposition {
    if (incoming.term == 0 or incoming.index == 0) return error.InvalidOrderedApplyReceipt;
    const current = persisted orelse return .apply;
    if (current.index > incoming.index) return .already_applied;
    if (current.index < incoming.index) return .apply;
    if (current.term != incoming.term) return error.ConflictingOrderedApplyReceipt;
    return .already_applied;
}

/// Outcome receipts for exported writes (autocommit SQL and batch exports).
///
/// Each writer (one per public handle, rotated after an unknown outcome)
/// overwrites one marker with the sequence of its latest call, atomically with
/// that call's primary write. A call that ends with an unknown outcome hands the
/// caller `(writer, sequence)`, and the writer is retired so its marker never
/// moves again. Once the store has reconciled the uncertain commit, the marker
/// answers exactly: equal to the sequence means applied, lower or absent means
/// not applied.
pub const OutcomeMarker = struct {
    writer: [outcome_writer_len]u8,
    sequence: u64,
};

pub const outcome_writer_len = 16;
pub const outcome_marker_key_len = internal_keys.outcome_receipt_prefix.len + outcome_writer_len;
pub const outcome_marker_value_len = @sizeOf(u64);

pub fn outcomeMarkerKey(writer: [outcome_writer_len]u8) [outcome_marker_key_len]u8 {
    var key: [outcome_marker_key_len]u8 = undefined;
    @memcpy(key[0..internal_keys.outcome_receipt_prefix.len], &internal_keys.outcome_receipt_prefix);
    @memcpy(key[internal_keys.outcome_receipt_prefix.len..], &writer);
    return key;
}

pub fn outcomeMarkerWrite(
    marker: OutcomeMarker,
    key_buf: *[outcome_marker_key_len]u8,
    value_buf: *[outcome_marker_value_len]u8,
) docstore_mod.KVPair {
    key_buf.* = outcomeMarkerKey(marker.writer);
    std.mem.writeInt(u64, value_buf, marker.sequence, .little);
    return .{ .key = key_buf[0..], .value = value_buf[0..] };
}

/// The writer's last applied sequence, or null if none of its calls applied.
pub fn readOutcomeMarker(alloc: Allocator, store: *docstore_mod.DocStore, writer: [outcome_writer_len]u8) !?u64 {
    const key = outcomeMarkerKey(writer);
    const raw = store.get(alloc, &key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    defer alloc.free(raw);
    if (raw.len != outcome_marker_value_len) return error.CorruptOutcomeMarker;
    return std.mem.readInt(u64, raw[0..outcome_marker_value_len], .little);
}

pub const OutcomeDisposition = enum { applied, not_applied };

pub fn outcomeDisposition(persisted: ?u64, sequence: u64) !OutcomeDisposition {
    if (sequence == 0) return error.InvalidOutcomeReceipt;
    const last = persisted orelse return .not_applied;
    if (last == sequence) return .applied;
    if (last < sequence) return .not_applied;
    // A retired writer never writes again, so a later sequence means the
    // receipt does not belong to this marker.
    return error.InvalidOutcomeReceipt;
}

pub const replication_applied_lsn_value_len: usize = @sizeOf(u64);

pub fn replicationAppliedSequenceWrite(lsn: u64, value_buf: *[replication_applied_lsn_value_len]u8) docstore_mod.KVPair {
    std.mem.writeInt(u64, value_buf, lsn, .little);
    return .{
        .key = internal_keys.replication_applied_lsn_key[0..],
        .value = value_buf[0..],
    };
}

pub fn readReplicationAppliedSequence(alloc: Allocator, store: *docstore_mod.DocStore) !u64 {
    const raw = store.get(alloc, internal_keys.replication_applied_lsn_key[0..]) catch |err| switch (err) {
        error.NotFound => return 0,
        else => return err,
    };
    defer alloc.free(raw);
    if (raw.len != replication_applied_lsn_value_len) return error.CorruptReplicationAppliedSequence;
    return std.mem.readInt(u64, raw[0..replication_applied_lsn_value_len], .little);
}

/// Read within the caller's write transaction so duplicate admission and the
/// mutation/receipt commit share one serialized view. Consume borrowed bytes
/// immediately: a subsequent transaction read may reuse its scratch buffer.
pub fn readReplicationAppliedSequenceTxn(txn: anytype) !u64 {
    const raw = txn.get(internal_keys.replication_applied_lsn_key[0..]) catch |err| switch (err) {
        error.NotFound => return 0,
        else => return err,
    };
    if (raw.len != replication_applied_lsn_value_len) return error.CorruptReplicationAppliedSequence;
    return std.mem.readInt(u64, raw[0..replication_applied_lsn_value_len], .little);
}

test "storage.hot_standby client marker binds both outbox identities and rejects damaged links" {
    const t = std.testing;
    const client = try policy.ClientReceipt.init("docs", 3, 7, @splat(4));
    var marker: ClientMarker = .{};
    const plain = marker.bind(client, null);
    try t.expectEqual(history_len, plain.value.len);
    try t.expect((try decodeClientMarker(plain.value)).batch == null);
    const batch = try outbox.durableReplicationOutboxKeyAlloc(t.allocator, .batch, 8, 1, "batch");
    defer t.allocator.free(batch);
    const replay = try outbox.durableReplicationOutboxKeyAlloc(t.allocator, .replay, 8, 1, "replay");
    defer t.allocator.free(replay);
    const linked = try marker.bindCommit(client, batch, replay);
    const decoded = try decodeClientMarker(linked.value);
    try t.expectEqualSlices(u8, batch, &outbox.keyFor(.batch, decoded.batch.?));
    try t.expectEqualSlices(u8, replay, &outbox.keyFor(.replay, decoded.replay.?));
    try t.expectError(error.CorruptOutcomeMarker, decodeClientMarker(linked.value[0 .. linked.value.len - 1]));
    marker.value[batch_end] ^= 1;
    try t.expectError(error.CorruptOutcomeMarker, decodeClientMarker(linked.value));
}

test "storage.hot_standby apply receipts preserve independent Raft and HA encodings" {
    var ordered_buf: [ordered_apply_receipt_value_len]u8 = undefined;
    var replication_buf: [replication_applied_lsn_value_len]u8 = undefined;
    const ordered = orderedApplyReceiptWrite(.{ .term = 0x0102030405060708, .index = 9 }, &ordered_buf);
    const replication = replicationAppliedSequenceWrite(11, &replication_buf);
    // These released keys are independent of the implementation names. A
    // rename must not strand persisted progress or replay a committed write.
    try std.testing.expectEqualSlices(u8, &.{ 0x02, 0xff, 0x05 }, ordered.key);
    try std.testing.expectEqualSlices(u8, &.{ 0x02, 0xff, 0x04 }, replication.key);
    try std.testing.expectEqualSlices(u8, &.{ 8, 7, 6, 5, 4, 3, 2, 1, 9, 0, 0, 0, 0, 0, 0, 0 }, ordered.value);
    try std.testing.expectEqualSlices(u8, &.{ 11, 0, 0, 0, 0, 0, 0, 0 }, replication.value);
    try std.testing.expect(!std.mem.eql(u8, ordered.key, replication.key));
}

test "outcome receipt markers use a released key family and answer exactly" {
    var key_buf: [outcome_marker_key_len]u8 = undefined;
    var value_buf: [outcome_marker_value_len]u8 = undefined;
    const writer: [outcome_writer_len]u8 = @splat(0xab);
    const write = outcomeMarkerWrite(.{ .writer = writer, .sequence = 7 }, &key_buf, &value_buf);
    // The key family is persisted: a rename must not strand receipts.
    try std.testing.expectEqualSlices(u8, &.{ 0x02, 0xff, 0x55 }, write.key[0..3]);
    try std.testing.expectEqualSlices(u8, &writer, write.key[3..]);
    try std.testing.expectEqualSlices(u8, &.{ 7, 0, 0, 0, 0, 0, 0, 0 }, write.value);
    try std.testing.expectEqual(OutcomeDisposition.applied, try outcomeDisposition(7, 7));
    try std.testing.expectEqual(OutcomeDisposition.not_applied, try outcomeDisposition(6, 7));
    try std.testing.expectEqual(OutcomeDisposition.not_applied, try outcomeDisposition(null, 7));
    try std.testing.expectError(error.InvalidOutcomeReceipt, outcomeDisposition(8, 7));
    try std.testing.expectError(error.InvalidOutcomeReceipt, outcomeDisposition(null, 0));
}

test "storage.hot_standby apply receipts reject conflicting identities without advancing progress" {
    const current: OrderedApplyReceipt = .{ .term = 3, .index = 11 };
    try std.testing.expectEqual(OrderedApplyDisposition.apply, try orderedApplyDisposition(null, current));
    try std.testing.expectEqual(OrderedApplyDisposition.already_applied, try orderedApplyDisposition(current, current));
    try std.testing.expectEqual(OrderedApplyDisposition.already_applied, try orderedApplyDisposition(current, .{ .term = 2, .index = 10 }));
    try std.testing.expectEqual(OrderedApplyDisposition.apply, try orderedApplyDisposition(current, .{ .term = 4, .index = 12 }));
    try std.testing.expectError(error.ConflictingOrderedApplyReceipt, orderedApplyDisposition(current, .{ .term = 4, .index = 11 }));
    try std.testing.expectError(error.InvalidOrderedApplyReceipt, orderedApplyDisposition(current, .{ .term = 0, .index = 12 }));
    try std.testing.expectError(error.InvalidOrderedApplyReceipt, orderedApplyDisposition(null, .{ .term = 3, .index = 0 }));
}
